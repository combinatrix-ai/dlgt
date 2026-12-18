use std::cell::{Cell, RefCell};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::{
    BucketSource, Cut, FETCH_DEFAULT_MAX_BYTES, FETCH_EVENT_PAGE, FETCH_HARD_MAX_BYTES,
    FETCH_MESSAGE_PAGE, FetchOptions, fetch, take_session_cut,
};
use crate::fetch::render::{cli_wrapper_overhead, retention_gap, validate_continuation};
use crate::messages::MessageBody;
use crate::ops::public_session;
use crate::protocol::{ApprovalsMode, SessionState};
use crate::server::rpc::{SESSION_METADATA_LIMITS, classify_error, validate_session_metadata};
use crate::state::{ExecLease, FrozenResult, Hub, NewSession, SessionKey, State};

type OnRender = Box<dyn FnMut(usize)>;

thread_local! {
    /// Renders the fetch on this thread started.
    static RENDERS: Cell<usize> = const { Cell::new(0) };
    /// Runs as each of them starts, with the count so far.
    static ON_RENDER: RefCell<Option<OnRender>> = const { RefCell::new(None) };
}

/// Note that the fetch on this thread starts a render.
pub(super) fn rendering() {
    let renders = RENDERS.get() + 1;
    RENDERS.set(renders);
    ON_RENDER.with_borrow_mut(|on_render| {
        if let Some(on_render) = on_render {
            on_render(renders);
        }
    });
}

/// A Session key for fixtures the renderer never looks up.
fn fixture_key() -> SessionKey {
    State::default()
        .insert_session(&NewSession {
            id: "claude:x",
            alias: "@x",
            title: "x",
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert fixture Session: {error}"))
        .key()
}

fn fetch_options(max_bytes: usize, cursor: Option<crate::cursor::Cursor>) -> FetchOptions {
    FetchOptions {
        scope: fixture_key(),
        position: 1,
        incoming: None,
        cursor,
        wait: Duration::from_millis(0),
        message_limit: FETCH_MESSAGE_PAGE,
        max_bytes,
        instance_id: "boot".to_owned(),
    }
}

fn test_turn(execution_seq: i64, text: &str) -> Arc<FrozenResult> {
    Arc::new(FrozenResult::completed(execution_seq, text))
}

fn lifecycle_events(range: std::ops::RangeInclusive<i64>) -> Vec<Value> {
    range
        .map(|seq| {
            json!({
                "schema_version": 2,
                "seq": seq,
                "type": "session.busy",
                "session_id": "claude:x",
                "execution_seq": seq,
            })
        })
        .collect()
}

fn text_message(seq: u64, text: &str) -> Value {
    json!({"seq": seq, "execution_seq": 1, "kind": "assistant", "text": text})
}

fn message_seqs(value: &Value) -> Vec<u64> {
    value["sessions"][0]["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|message| message["seq"].as_u64())
        .collect()
}

struct SourceSpec {
    session: Value,
    requests: Vec<Value>,
    events: Vec<Value>,
    results: Vec<Arc<FrozenResult>>,
    messages: Vec<Value>,
    incoming: crate::cursor::SessionCursor,
}

impl SourceSpec {
    fn new(_uid: &str) -> Self {
        Self {
            session: json!({"id": "claude:x", "state": "idle"}),
            requests: Vec::new(),
            events: Vec::new(),
            results: Vec::new(),
            messages: Vec::new(),
            incoming: crate::cursor::SessionCursor::default(),
        }
    }

    fn build(self) -> BucketSource {
        BucketSource {
            session: self.session,
            requests: self.requests,
            requests_more: false,
            gaps: Vec::new(),
            events: self.events,
            results: self.results,
            results_more: false,
            messages: self.messages,
            messages_more: false,
            include_messages: true,
            incoming: self.incoming,
        }
    }
}

fn test_cut(sources: Vec<BucketSource>) -> Cut {
    let full_event_watermark = sources
        .iter()
        .flat_map(|source| source.events.iter())
        .filter_map(|event| event.get("seq").and_then(Value::as_i64))
        .max()
        .unwrap_or(0);
    Cut {
        baseline: false,
        state: Some(SessionState::Idle),
        bound_seq: None,
        bound_terminal: false,
        full_event_watermark,
        events_more: false,
        dropped_event_seq: None,
        scope_gaps: Vec::new(),
        sources,
    }
}

/// The published position, which a real daemon would have bound to the
/// returned vector.
fn position(value: &Value) -> u64 {
    value["cursor"]
        .as_str()
        .and_then(|position| position.parse().ok())
        .unwrap_or_else(|| panic!("no cursor position"))
}

/// Length of the complete compact response line a client would print.
fn line_length(value: &Value) -> usize {
    serde_json::to_string(value)
        .map(|text| text.len())
        .unwrap_or_default()
        + cli_wrapper_overhead()
}

fn event_seqs(value: &Value) -> Vec<i64> {
    value["sessions"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|bucket| bucket["events"].as_array().into_iter().flatten())
        .filter_map(|event| event.get("seq").and_then(Value::as_i64))
        .collect()
}

#[test]
fn a_response_publishes_its_position_as_a_plain_number() {
    let mut options = fetch_options(FETCH_HARD_MAX_BYTES, None);
    options.position = 42;
    let rendered = test_cut(vec![SourceSpec::new("su_test").build()])
        .render(&options)
        .unwrap_or_else(|error| panic!("failed to render: {error}"));

    // A caller carries this across turns, so it stays short and typed as
    // a string for field stability.
    assert_eq!(rendered.value["cursor"], json!("42"));
    assert_eq!(position(&rendered.value), 42);
}

#[test]
fn the_event_watermark_never_passes_an_event_the_response_dropped() {
    let cut = test_cut(vec![
        SourceSpec {
            events: lifecycle_events(1..=8),
            ..SourceSpec::new("su_test")
        }
        .build(),
    ]);
    let rendered = cut
        .render(&fetch_options(900, None))
        .unwrap_or_else(|error| panic!("failed to render: {error}"));

    let delivered = event_seqs(&rendered.value);
    assert!(delivered.len() < 8, "budget did not drop any event");
    assert_eq!(rendered.value["has_more"], true);
    assert_eq!(
        rendered.cursor.e,
        delivered.last().copied().unwrap_or(0),
        "watermark passed an undelivered event"
    );
}

#[test]
fn shedding_a_bucket_never_advances_the_event_watermark_past_it() {
    let first = SourceSpec {
        events: lifecycle_events(1..=2),
        ..SourceSpec::new("su_first")
    }
    .build();
    let mut second = SourceSpec {
        events: lifecycle_events(3..=4),
        ..SourceSpec::new("su_second")
    };
    // The second bucket cannot fit any plausible budget on its own.
    second.session = json!({"id": "claude:y", "title": "t".repeat(8_000)});
    let cut = test_cut(vec![first, second.build()]);
    let rendered = cut
        .render(&fetch_options(4_096, None))
        .unwrap_or_else(|error| panic!("failed to render: {error}"));

    let buckets = rendered.value["sessions"]
        .as_array()
        .unwrap_or_else(|| panic!("no sessions"))
        .len();
    assert_eq!(buckets, 1, "budget did not drop the second bucket");
    assert_eq!(rendered.value["has_more"], true);
    assert_eq!(
        rendered.cursor.e, 2,
        "watermark passed the dropped bucket's events"
    );
}

#[test]
fn a_chunked_baseline_result_resumes_on_the_same_execution() {
    let text = "x".repeat(4_000);
    let incoming = crate::cursor::SessionCursor {
        x: 6,
        ..crate::cursor::SessionCursor::default()
    };
    let mut cut = test_cut(vec![
        SourceSpec {
            results: vec![test_turn(7, &text)],
            incoming,
            ..SourceSpec::new("su_test")
        }
        .build(),
    ]);
    cut.baseline = true;
    let first = cut
        .render(&fetch_options(1_500, None))
        .unwrap_or_else(|error| panic!("failed to render: {error}"));

    let result = &first.value["sessions"][0]["results"][0];
    assert_eq!(result["final_text_complete"], false);
    assert_eq!(result["final_text_offset"], 0);
    let cursor = first.cursor.clone();
    let position = cursor.session();
    assert_eq!(position.px, Some(7));
    assert_eq!(position.x, 6, "an incomplete result must not advance x");
    assert!(position.po > 0);

    let second = test_cut(vec![
        SourceSpec {
            results: vec![test_turn(7, &text)],
            incoming: position,
            ..SourceSpec::new("su_test")
        }
        .build(),
    ])
    .render(&fetch_options(FETCH_HARD_MAX_BYTES, Some(cursor)))
    .unwrap_or_else(|error| panic!("failed to render: {error}"));
    let result = &second.value["sessions"][0]["results"][0];
    assert_eq!(result["final_text_complete"], true);
    assert_eq!(result["final_text_offset"], json!(position.po));
    let position = second.cursor.session();
    assert_eq!(position.x, 7);
    assert_eq!(position.px, None);
}

#[test]
fn wait_reports_a_result_only_once_it_is_fully_delivered() {
    let text = "y".repeat(4_000);
    let source = || {
        SourceSpec {
            results: vec![test_turn(7, &text)],
            ..SourceSpec::new("su_test")
        }
        .build()
    };
    let mut cut = test_cut(vec![source()]);
    cut.bound_seq = Some(7);
    cut.bound_terminal = true;
    let mut options = fetch_options(1_500, None);
    options.wait = Duration::from_secs(1);
    let partial = cut
        .render(&options)
        .unwrap_or_else(|error| panic!("failed to render: {error}"));
    assert_eq!(partial.value["reason"], "page_full");
    assert!(partial.settled, "a page-full response must return at once");

    let mut cut = test_cut(vec![source()]);
    cut.bound_seq = Some(7);
    cut.bound_terminal = true;
    let mut options = fetch_options(FETCH_HARD_MAX_BYTES, None);
    options.wait = Duration::from_secs(1);
    assert_eq!(
        cut.render(&options)
            .unwrap_or_else(|error| panic!("failed to render: {error}"))
            .value["reason"],
        "result"
    );
}

#[test]
fn a_scope_gap_survives_a_response_with_no_session_buckets() {
    let mut cut = test_cut(Vec::new());
    cut.state = None;
    cut.scope_gaps.push(retention_gap("events"));

    let rendered = cut
        .render(&fetch_options(FETCH_DEFAULT_MAX_BYTES, None))
        .unwrap_or_else(|error| panic!("failed to render: {error}"));
    assert_eq!(rendered.value["reason"], "gap");
    assert_eq!(rendered.value["gaps"][0]["component"], "events");
    assert!(rendered.settled);
}

#[test]
fn a_budget_too_small_for_any_progress_is_rejected() {
    let cut = test_cut(vec![
        SourceSpec {
            results: vec![test_turn(1, "answer")],
            ..SourceSpec::new("su_test")
        }
        .build(),
    ]);
    let error = cut
        .render(&fetch_options(64, None))
        .err()
        .unwrap_or_else(|| panic!("an unsatisfiable budget was accepted"));
    assert_eq!(classify_error(&error), "INVALID_ARGUMENT");
    assert!(
        error
            .to_string()
            .contains("is verified to work for the current state"),
        "the error must name a workable budget: {error}"
    );
}

/// Drive one synthetic history to quiescence and return what was
/// delivered, asserting the byte bound on every response.
fn drain_history(
    events: &[Value],
    result: &Arc<FrozenResult>,
    messages: &[Value],
    max_bytes: usize,
) -> (Vec<i64>, String, Vec<u64>) {
    let mut cursor: Option<crate::cursor::Cursor> = None;
    let mut seen_events = Vec::new();
    let mut body = String::new();
    let mut seen_messages = Vec::new();
    for _ in 0..10_000 {
        let options = fetch_options(max_bytes, cursor.clone());
        let position = options.position();
        let after = options.event_position();
        let pending_events = events
            .iter()
            .filter(|event| event["seq"].as_i64().unwrap_or(0) > after)
            .cloned()
            .collect::<Vec<_>>();
        let events_more = pending_events.len() > FETCH_EVENT_PAGE;
        let pending_messages = messages
            .iter()
            .filter(|message| message["seq"].as_u64().unwrap_or(0) > position.m)
            .cloned()
            .collect::<Vec<_>>();
        let mut cut = test_cut(vec![
            SourceSpec {
                events: pending_events.into_iter().take(FETCH_EVENT_PAGE).collect(),
                results: if position.x >= result.execution_seq() {
                    Vec::new()
                } else {
                    vec![Arc::clone(result)]
                },
                messages: pending_messages
                    .iter()
                    .take(FETCH_MESSAGE_PAGE)
                    .cloned()
                    .collect(),
                incoming: position,
                ..SourceSpec::new("su_test")
            }
            .build(),
        ]);
        cut.sources[0].messages_more = pending_messages.len() > FETCH_MESSAGE_PAGE;
        cut.events_more = events_more;
        cut.full_event_watermark = events
            .iter()
            .filter_map(|event| event["seq"].as_i64())
            .filter(|seq| *seq > after)
            .take(FETCH_EVENT_PAGE)
            .last()
            .unwrap_or(after);
        let rendered = cut
            .render(&options)
            .unwrap_or_else(|error| panic!("failed to render at {max_bytes}: {error}"));
        let encoded = serde_json::to_string(&rendered.value)
            .unwrap_or_else(|error| panic!("failed to serialize: {error}"));
        assert!(
            encoded.len() <= max_bytes,
            "response of {} bytes exceeded the {max_bytes} byte budget",
            encoded.len()
        );
        seen_events.extend(event_seqs(&rendered.value));
        for chunk in rendered.value["sessions"][0]["results"]
            .as_array()
            .into_iter()
            .flatten()
        {
            body.push_str(chunk["final_text"].as_str().unwrap_or_default());
        }
        for message in rendered.value["sessions"][0]["messages"]
            .as_array()
            .into_iter()
            .flatten()
        {
            assert!(
                messages.contains(message),
                "a message was altered or split: {message}"
            );
            seen_messages.push(message["seq"].as_u64().unwrap_or(0));
        }
        cursor = Some(rendered.cursor.clone());
        if rendered.value["has_more"] != json!(true) {
            return (seen_events, body, seen_messages);
        }
    }
    panic!("history never reached quiescence at {max_bytes} bytes");
}

#[test]
fn a_squeezed_response_drops_messages_first_and_never_splits_one() {
    let messages = (1..=3)
        .map(|seq| text_message(seq, &"m".repeat(1_500)))
        .collect::<Vec<_>>();
    let cut = || {
        test_cut(vec![
            SourceSpec {
                events: lifecycle_events(1..=2),
                results: vec![test_turn(1, "the answer")],
                messages: messages.clone(),
                ..SourceSpec::new("su_test")
            }
            .build(),
        ])
    };
    let roomy = cut()
        .render(&fetch_options(FETCH_HARD_MAX_BYTES, None))
        .unwrap_or_else(|error| panic!("failed to render: {error}"));
    assert_eq!(message_seqs(&roomy.value), [1, 2, 3]);
    assert_eq!(roomy.cursor.p.m, 3);

    let tight = cut()
        .render(&fetch_options(2_600, None))
        .unwrap_or_else(|error| panic!("failed to render: {error}"));
    let bucket = &tight.value["sessions"][0];
    assert_eq!(bucket["results"][0]["final_text"], "the answer");
    assert_eq!(event_seqs(&tight.value), [1, 2]);
    assert_eq!(message_seqs(&tight.value), [1], "only whole messages ship");
    assert_eq!(bucket["messages"][0], messages[0]);
    assert_eq!(tight.cursor.p.m, 1, "the watermark stops at what shipped");
    assert_eq!(tight.value["reason"], "page_full");
    assert_eq!(tight.value["has_more"], true);
}

#[test]
fn new_messages_alone_never_complete_a_long_poll() {
    let cut = |bound_terminal: bool| {
        let mut cut = test_cut(vec![
            SourceSpec {
                messages: vec![text_message(1, "still working")],
                ..SourceSpec::new("su_test")
            }
            .build(),
        ]);
        cut.state = Some(SessionState::Busy);
        cut.bound_seq = Some(1);
        cut.bound_terminal = bound_terminal;
        cut
    };
    let mut waiting = fetch_options(FETCH_HARD_MAX_BYTES, None);
    waiting.wait = Duration::from_mins(1);
    let rendered = cut(false)
        .render(&waiting)
        .unwrap_or_else(|error| panic!("failed to render: {error}"));
    assert!(!rendered.settled, "a message woke a waiting fetch");
    assert_eq!(
        message_seqs(&rendered.value),
        [1],
        "the message still rides along when the deadline fires"
    );

    let immediate = cut(false)
        .render(&fetch_options(FETCH_HARD_MAX_BYTES, None))
        .unwrap_or_else(|error| panic!("failed to render: {error}"));
    assert!(immediate.settled);
    assert_eq!(immediate.value["reason"], "change");
}

#[test]
fn pending_requests_ship_with_state_and_are_flagged_when_they_do_not_fit() {
    let request = |id: &str| json!({"id": id, "kind": "approval", "tool": "Bash", "summary": "s".repeat(900)});
    let cut = || {
        let mut cut = test_cut(vec![
            SourceSpec {
                requests: vec![request("r1"), request("r2")],
                messages: vec![text_message(1, "asking")],
                ..SourceSpec::new("su_test")
            }
            .build(),
        ]);
        cut.state = Some(SessionState::Blocked);
        cut
    };
    let mut waiting = fetch_options(FETCH_HARD_MAX_BYTES, None);
    waiting.wait = Duration::from_mins(1);
    let rendered = cut()
        .render(&waiting)
        .unwrap_or_else(|error| panic!("failed to render: {error}"));
    assert!(rendered.settled, "a pending Request returns early");
    assert_eq!(rendered.value["reason"], "blocked");
    let bucket = &rendered.value["sessions"][0];
    assert_eq!(bucket["requests"].as_array().map(Vec::len), Some(2));
    assert!(bucket.get("requests_truncated").is_none());

    let tight = cut()
        .render(&fetch_options(1_400, None))
        .unwrap_or_else(|error| panic!("failed to render: {error}"));
    let bucket = &tight.value["sessions"][0];
    assert_eq!(bucket["requests"].as_array().map(Vec::len), Some(1));
    assert_eq!(bucket["requests"][0]["id"], "r1");
    assert_eq!(bucket["requests_truncated"], true);
    assert_eq!(tight.value["reason"], "blocked");
}

#[test]
fn blocked_fetch_never_reports_an_empty_complete_request_set() {
    let cut = || {
        let mut cut = test_cut(vec![
            SourceSpec {
                requests: vec![json!({
                    "id": "r1", "kind": "question", "tool": "elicitation",
                    "summary": "Complete the profile", "fields": [
                        {"name": "name", "type": "string", "required": true}
                    ]
                })],
                ..SourceSpec::new("su_test")
            }
            .build(),
        ]);
        cut.state = Some(SessionState::Blocked);
        cut
    };
    let rendered = cut()
        .render(&fetch_options(700, None))
        .unwrap_or_else(|error| panic!("700-byte answerable Request should fit: {error}"));
    assert_eq!(rendered.value["sessions"][0]["requests"][0]["id"], "r1");

    let error = cut()
        .render(&fetch_options(200, None))
        .err()
        .unwrap_or_else(|| panic!("blocked fetch accepted a budget too small for its Request"));
    let message = error.to_string();
    let minimum = message
        .rsplit("--max-bytes ")
        .next()
        .and_then(|tail| tail.split_whitespace().next())
        .and_then(|number| number.parse::<usize>().ok())
        .unwrap_or_else(|| panic!("missing verified budget in {message}"));
    let rendered = cut()
        .render(&fetch_options(minimum, None))
        .unwrap_or_else(|error| panic!("reported budget {minimum} failed: {error}"));
    assert_eq!(rendered.value["sessions"][0]["requests"][0]["id"], "r1");
    assert_eq!(rendered.value["reason"], "blocked");
}

#[test]
fn a_blocked_fetch_with_300kb_tool_and_cwd_fits_the_hard_request_budget() {
    let mut requests = crate::requests::RequestTable::default();
    let request = requests
        .open(
            crate::requests::RequestDraft {
                kind: crate::requests::RequestKind::Approval,
                provider_key: "provider-1".to_owned(),
                provider: crate::requests::ProviderRequest::CodexCommand,
                tool: "T".repeat(300_000),
                summary: "A short command".to_owned(),
                input: json!({"command": "echo hello"}),
                cwd: Some(format!("/{}", "c".repeat(300_000))),
                reason: None,
                text: None,
                choices: Vec::new(),
            },
            Some(crate::server::tests::running_execution()),
            1,
        )
        .public();
    let mut cut = test_cut(vec![
        SourceSpec {
            requests: vec![request],
            ..SourceSpec::new("su_test")
        }
        .build(),
    ]);
    cut.state = Some(SessionState::Blocked);

    let rendered = cut
        .render(&fetch_options(FETCH_HARD_MAX_BYTES, None))
        .unwrap_or_else(|error| panic!("hard-limit Request failed: {error}"));
    let bucket = &rendered.value["sessions"][0];
    assert_eq!(bucket["requests"][0]["id"], "r1");
    assert!(line_length(&rendered.value) <= FETCH_HARD_MAX_BYTES);
}

#[test]
fn a_maximal_session_and_request_fit_one_hard_limit_fetch() {
    let worst = |limit: usize| "\u{1}".repeat(limit);
    let [title, alias, model, effort, cwd] = SESSION_METADATA_LIMITS.map(|(_, limit)| worst(limit));
    assert!(
        validate_session_metadata(&json!({
            "title": title, "alias": alias, "model": model, "effort": effort, "cwd": cwd
        }))
        .is_ok()
    );
    assert!(validate_session_metadata(&json!({"title": "t".repeat(300_000)})).is_err());
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "claude:thread-1",
            alias: &alias,
            title: &title,
            agent: "claude",
            cwd: &cwd,
            model: Some(&model),
            effort: Some(&effort),
            harness_options: &[],
            approvals: ApprovalsMode::Ask,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    let session = store
        .get_session("claude:thread-1")
        .unwrap_or_else(|| panic!("session missing"));
    let request = crate::requests::RequestTable::default()
        .open(
            crate::requests::RequestDraft {
                kind: crate::requests::RequestKind::Approval,
                provider_key: "provider-1".to_owned(),
                provider: crate::requests::ProviderRequest::CodexCommand,
                tool: worst(300_000),
                summary: worst(300_000),
                input: json!({"command": worst(300_000)}),
                cwd: Some(worst(300_000)),
                reason: Some(worst(300_000)),
                text: None,
                choices: Vec::new(),
            },
            Some(crate::server::tests::running_execution()),
            1,
        )
        .public();
    let mut cut = test_cut(vec![
        SourceSpec {
            session: public_session(&session),
            requests: vec![request],
            ..SourceSpec::new("su_test")
        }
        .build(),
    ]);
    cut.state = Some(SessionState::Blocked);

    let rendered = cut
        .render(&fetch_options(FETCH_HARD_MAX_BYTES, None))
        .unwrap_or_else(|error| panic!("maximal Session and Request did not fit: {error}"));
    assert_eq!(rendered.value["sessions"][0]["requests"][0]["id"], "r1");
    assert!(line_length(&rendered.value) <= FETCH_HARD_MAX_BYTES);
}

#[test]
fn a_request_at_the_reported_minimum_budget_succeeds() {
    let cut = || {
        test_cut(vec![
            SourceSpec {
                results: vec![test_turn(1, &"answer ".repeat(400))],
                ..SourceSpec::new("su_test")
            }
            .build(),
        ])
    };
    let error = cut()
        .render(&fetch_options(64, None))
        .err()
        .unwrap_or_else(|| panic!("an unsatisfiable budget was accepted"));
    let message = error.to_string();
    let minimum = message
        .rsplit("--max-bytes ")
        .next()
        .and_then(|tail| tail.split(' ').next())
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or_else(|| panic!("no minimum in {message}"));

    let rendered = cut()
        .render(&fetch_options(minimum, None))
        .unwrap_or_else(|error| panic!("the reported minimum {minimum} failed: {error}"));
    let length = serde_json::to_string(&rendered.value)
        .map(|text| text.len())
        .unwrap_or_default();
    assert!(
        length <= minimum,
        "{length} exceeded the reported {minimum}"
    );
}

#[test]
#[allow(clippy::too_many_lines)]
fn every_reason_variant_respects_an_exact_budget() {
    type Variant = (&'static str, Box<dyn Fn() -> Cut>);
    let variants: Vec<Variant> = vec![
        (
            "snapshot",
            Box::new(|| {
                let mut cut = test_cut(vec![SourceSpec::new("su_test").build()]);
                cut.baseline = true;
                cut
            }),
        ),
        (
            "page_full",
            Box::new(|| {
                let mut cut = test_cut(vec![
                    SourceSpec {
                        events: lifecycle_events(1..=8),
                        ..SourceSpec::new("su_test")
                    }
                    .build(),
                ]);
                cut.events_more = true;
                cut
            }),
        ),
        (
            "blocked",
            Box::new(|| {
                let mut cut = test_cut(vec![SourceSpec::new("su_test").build()]);
                cut.state = Some(SessionState::Blocked);
                cut
            }),
        ),
        (
            "gap",
            Box::new(|| {
                let mut cut = test_cut(vec![SourceSpec::new("su_test").build()]);
                cut.scope_gaps.push(retention_gap("events"));
                cut
            }),
        ),
        (
            "timeout",
            Box::new(|| test_cut(vec![SourceSpec::new("su_test").build()])),
        ),
        (
            "change",
            Box::new(|| {
                test_cut(vec![
                    SourceSpec {
                        events: lifecycle_events(1..=3),
                        ..SourceSpec::new("su_test")
                    }
                    .build(),
                ])
            }),
        ),
        (
            "result",
            Box::new(|| {
                let mut cut = test_cut(vec![
                    SourceSpec {
                        results: vec![test_turn(7, "the answer")],
                        ..SourceSpec::new("su_test")
                    }
                    .build(),
                ]);
                cut.bound_seq = Some(7);
                cut.bound_terminal = true;
                cut
            }),
        ),
    ];
    for (name, build) in variants {
        let mut options = fetch_options(FETCH_HARD_MAX_BYTES, None);
        options.wait = if name == "result" {
            Duration::from_secs(1)
        } else {
            Duration::default()
        };
        let relaxed = build()
            .render(&options)
            .unwrap_or_else(|error| panic!("{name} failed to render: {error}"));
        assert_eq!(relaxed.value["reason"], json!(name));
        // The budget covers the complete response line, wrapper included.
        let exact = line_length(&relaxed.value);

        // At exactly that budget the response must render unchanged.
        for budget in [exact, exact + 64] {
            let mut options = fetch_options(budget, None);
            options.wait = if name == "result" {
                Duration::from_secs(1)
            } else {
                Duration::default()
            };
            let rendered = build()
                .render(&options)
                .unwrap_or_else(|error| panic!("{name} failed at {budget}: {error}"));
            assert_eq!(
                rendered.value["reason"],
                json!(name),
                "{name} changed reason at {budget}"
            );
            assert!(
                line_length(&rendered.value) <= budget,
                "{name} exceeded a {budget} byte budget"
            );
        }

        // One byte short may legitimately fail or shed content, but must
        // never overflow.
        let mut options = fetch_options(exact.saturating_sub(1), None);
        options.wait = if name == "result" {
            Duration::from_secs(1)
        } else {
            Duration::default()
        };
        if let Ok(rendered) = build().render(&options) {
            assert!(
                line_length(&rendered.value) < exact,
                "{name} exceeded a {} byte budget",
                exact - 1
            );
        }
    }
}

#[test]
fn the_reported_minimum_holds_for_a_messages_only_response() {
    let cut = || {
        test_cut(vec![
            SourceSpec {
                messages: vec![text_message(1, &"q".repeat(4_000))],
                ..SourceSpec::new("su_test")
            }
            .build(),
        ])
    };
    let options = fetch_options(32, None);
    let error = cut()
        .render(&options)
        .err()
        .unwrap_or_else(|| panic!("an unusable budget was accepted"));
    let message = error.to_string();
    let minimum = message
        .rsplit("--max-bytes ")
        .next()
        .and_then(|tail| tail.split(' ').next())
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or_else(|| panic!("no minimum in {message}"));
    let at_minimum = FetchOptions {
        max_bytes: minimum,
        ..options
    };
    let rendered = cut()
        .render(&at_minimum)
        .unwrap_or_else(|error| panic!("minimum {minimum} failed: {error}"));
    assert!(
        line_length(&rendered.value) <= minimum,
        "the response exceeded the reported minimum {minimum}"
    );
    assert_eq!(message_seqs(&rendered.value), [1]);
}

#[test]
#[allow(clippy::too_many_lines, clippy::items_after_statements)]
fn a_reported_minimum_budget_always_renders() {
    // Each of these fails at a tiny budget for a different reason: an
    // oversized Session record, an oversized result body, a wide message.
    type Case = (&'static str, Box<dyn Fn() -> Cut>, FetchOptions);
    let cases: Vec<Case> = vec![
        (
            "wide session record",
            Box::new(|| {
                let mut source = SourceSpec {
                    events: lifecycle_events(1..=4),
                    ..SourceSpec::new("su_test")
                };
                source.session = json!({"id": "claude:x", "title": "t".repeat(6_000)});
                test_cut(vec![source.build()])
            }),
            fetch_options(16, None),
        ),
        (
            "oversized result body",
            Box::new(|| {
                test_cut(vec![
                    SourceSpec {
                        results: vec![test_turn(1, &"body ".repeat(20_000))],
                        ..SourceSpec::new("su_test")
                    }
                    .build(),
                ])
            }),
            fetch_options(16, None),
        ),
        (
            "wide message",
            Box::new(|| {
                test_cut(vec![
                    SourceSpec {
                        messages: vec![text_message(1, &"w".repeat(4_096))],
                        ..SourceSpec::new("su_test")
                    }
                    .build(),
                ])
            }),
            fetch_options(16, None),
        ),
    ];

    for (name, cut, options) in cases {
        let error = cut()
            .render(&options)
            .err()
            .unwrap_or_else(|| panic!("{name}: a 16 byte budget was accepted"));
        let message = error.to_string();
        let minimum = message
            .rsplit("--max-bytes ")
            .next()
            .and_then(|tail| tail.split(' ').next())
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or_else(|| panic!("{name}: no recommendation in {message}"));
        assert!(
            minimum > options.max_bytes,
            "{name}: recommended {minimum}, which is not above the budget that failed"
        );

        // The recommendation is only useful if it actually renders.
        let retry = FetchOptions {
            max_bytes: minimum,
            ..options.clone()
        };
        let rendered = cut()
            .render(&retry)
            .unwrap_or_else(|error| panic!("{name}: minimum {minimum} failed: {error}"));
        assert!(
            line_length(&rendered.value) <= minimum,
            "{name}: the response exceeded its own recommendation"
        );
    }
}

#[test]
fn every_delivered_window_covers_the_full_history_exactly() {
    let events = lifecycle_events(1..=40);
    let result = test_turn(1, &"body ".repeat(3_000));
    let messages = (1..=300_u64)
        .map(|seq| text_message(seq, &"w".repeat(usize::try_from(seq % 97).unwrap_or(0))))
        .collect::<Vec<_>>();
    // A deterministic spread of tight budgets.
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    for _ in 0..12 {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let max_bytes = 1_400 + usize::try_from(seed >> 33).unwrap_or(0) % 6_000;
        let (delivered, body, read) = drain_history(&events, &result, &messages, max_bytes);

        assert!(
            delivered.windows(2).all(|pair| pair[0] < pair[1]),
            "events were duplicated or reordered at {max_bytes}: {delivered:?}"
        );
        assert_eq!(
            delivered,
            (1..=40).collect::<Vec<_>>(),
            "event loss at {max_bytes}"
        );
        assert_eq!(
            body,
            result.final_message().unwrap_or_default(),
            "result body loss at {max_bytes}"
        );
        assert_eq!(
            read,
            (1..=300).collect::<Vec<_>>(),
            "messages were lost, duplicated, or reordered at {max_bytes}"
        );
    }
}

#[test]
fn a_continuation_offset_off_a_character_boundary_is_rejected() {
    let turn = test_turn(7, "héllo");
    let inside = crate::cursor::SessionCursor {
        px: Some(7),
        po: 2,
        ..crate::cursor::SessionCursor::default()
    };
    let error = validate_continuation(&inside, std::slice::from_ref(&turn))
        .err()
        .unwrap_or_else(|| panic!("a split character was accepted"));
    assert_eq!(classify_error(&error), "CURSOR_INVALID");

    let past_end = crate::cursor::SessionCursor {
        px: Some(7),
        po: 9_999,
        ..crate::cursor::SessionCursor::default()
    };
    assert!(validate_continuation(&past_end, std::slice::from_ref(&turn)).is_err());

    let valid = crate::cursor::SessionCursor {
        px: Some(7),
        po: 1,
        ..crate::cursor::SessionCursor::default()
    };
    assert!(validate_continuation(&valid, std::slice::from_ref(&turn)).is_ok());
    // A marker that no longer names the next retained result is stale, not
    // hostile: it is dropped rather than rejected.
    let stale = crate::cursor::SessionCursor {
        px: Some(99),
        po: 5,
        ..crate::cursor::SessionCursor::default()
    };
    assert!(validate_continuation(&stale, std::slice::from_ref(&turn)).is_ok());
}

#[test]
fn a_cut_shares_retained_results_with_the_session() {
    let mut state = State::default();
    let key = state
        .insert_session(&NewSession {
            id: "claude:x",
            alias: "@x",
            title: "x",
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert Session: {error}"))
        .key();
    assert!(state.set_session_running(key));
    assert!(state.set_session_state(key, SessionState::Idle));
    let execution = state
        .insert_turn("turn_1", key)
        .unwrap_or_else(|error| panic!("failed to submit: {error}"));
    assert!(
        state
            .complete_turn_if_matching(execution, None, Some("answer".to_owned()), false)
            .unwrap_or_else(|error| panic!("failed to complete: {error}"))
    );
    let stored = state
        .latest_result(key)
        .unwrap_or_else(|| panic!("no retained result"));

    // A baseline reads the latest result; a position reads forward from it.
    for cursor in [None, Some(crate::cursor::Cursor::new())] {
        let options = FetchOptions {
            scope: key,
            cursor,
            ..fetch_options(FETCH_DEFAULT_MAX_BYTES, None)
        };
        let (cut, _) = take_session_cut(&state, &options, &mut None)
            .unwrap_or_else(|error| panic!("failed to take a cut: {error}"));
        let shared = cut
            .sources
            .first()
            .and_then(|source| source.results.first())
            .unwrap_or_else(|| panic!("the cut has no result"));
        assert!(Arc::ptr_eq(&stored, shared));
    }
}

fn add_session(state: &mut State, id: &str, alias: &str) -> SessionKey {
    state
        .insert_session(&NewSession {
            id,
            alias,
            title: alias,
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert {id}: {error}"))
        .key()
}

/// Idle Sessions `claude:a`, which the long polls below watch, and
/// `claude:b`.
fn two_sessions() -> (State, SessionKey, SessionKey) {
    let mut state = State::default();
    let a = add_session(&mut state, "claude:a", "@a");
    let b = add_session(&mut state, "claude:b", "@b");
    for key in [a, b] {
        assert!(state.set_session_running(key));
        assert!(state.set_session_state(key, SessionState::Idle));
    }
    (state, a, b)
}

fn submit(state: &mut State, key: SessionKey, turn_id: &str) -> ExecLease {
    state
        .insert_turn(turn_id, key)
        .unwrap_or_else(|error| panic!("failed to submit {turn_id}: {error}"))
}

fn complete(hub: &Hub, execution: ExecLease) {
    let completed = hub.with(|state| {
        state.complete_turn_if_matching(execution, None, Some("done".to_owned()), false)
    });
    assert!(completed.unwrap_or_else(|error| panic!("failed to complete: {error}")));
}

/// The position a fetch of `claude:a` leaves its caller at now.
fn position_of_a(hub: &Hub) -> Value {
    let baseline = fetch(hub, &json!({"session": "claude:a"}))
        .unwrap_or_else(|error| panic!("failed to fetch: {error}"));
    baseline["cursor"].clone()
}

/// Long-poll `claude:a` from `cursor` on a thread of its own, calling
/// `on_render` with the count so far as each render starts. The response
/// arrives with the number of renders it took.
fn wait_on_a(
    hub: &Arc<Hub>,
    cursor: &Value,
    wait: Duration,
    on_render: impl FnMut(usize) + Send + 'static,
) -> mpsc::Receiver<(Value, usize)> {
    let params = json!({
        "session": "claude:a",
        "cursor": cursor,
        "wait_ms": u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
    });
    let (sent, response) = mpsc::channel();
    let hub = Arc::clone(hub);
    std::thread::spawn(move || {
        ON_RENDER.set(Some(Box::new(on_render)));
        let value = fetch(&hub, &params).unwrap_or_else(|error| panic!("failed to fetch: {error}"));
        let _ = sent.send((value, RENDERS.get()));
    });
    response
}

/// The response a long poll sends within `within`, which is far shorter
/// than its wait whenever a change must end it.
fn response(waiting: &mpsc::Receiver<(Value, usize)>, within: Duration) -> (Value, usize) {
    waiting
        .recv_timeout(within)
        .unwrap_or_else(|error| panic!("the long poll did not respond: {error}"))
}

const LONG_WAIT: Duration = Duration::from_mins(1);
const PROMPTLY: Duration = Duration::from_secs(5);

#[test]
fn a_long_poll_wakes_as_soon_as_its_result_commits() {
    let (mut state, a, _) = two_sessions();
    let execution = submit(&mut state, a, "turn_1");
    let hub = Arc::new(Hub::new(state));
    let waiting = wait_on_a(&hub, &position_of_a(&hub), LONG_WAIT, |_| {});
    // A poll on a timer never sleeps on the Hub, and fails here.
    hub.await_sleeper();
    complete(&hub, execution);

    let (value, renders) = response(&waiting, PROMPTLY);
    assert_eq!(value["reason"], "result");
    assert_eq!(
        renders, 2,
        "one render before the wait, one after the result"
    );
}

#[test]
fn an_idle_long_poll_renders_once_whatever_other_sessions_do() {
    let (state, _, b) = two_sessions();
    let hub = Arc::new(Hub::new(state));
    let wait = Duration::from_secs(1);
    let began = Instant::now();
    let waiting = wait_on_a(&hub, &position_of_a(&hub), wait, |_| {});
    hub.await_sleeper();
    // Session B runs a whole turn while A's long poll waits.
    let execution = hub.with(|state| submit(state, b, "turn_b"));
    hub.with(|state| state.append_message(b, MessageBody::assistant("working on it")));
    complete(&hub, execution);
    assert!(began.elapsed() < wait, "B's turn ended after A's wait did");

    let (value, renders) = response(&waiting, wait + PROMPTLY);
    assert_eq!(value["reason"], "timeout");
    assert_eq!(renders, 1, "only changes to A may render A again");
}

#[test]
fn a_change_during_the_first_render_wakes_the_long_poll_at_once() {
    let (mut state, a, _) = two_sessions();
    let execution = submit(&mut state, a, "turn_1");
    let hub = Arc::new(Hub::new(state));
    let racing = Arc::clone(&hub);
    let waiting = wait_on_a(&hub, &position_of_a(&hub), LONG_WAIT, move |renders| {
        if renders == 1 {
            assert!(racing.is_free(), "the fetch renders under the lock");
            complete(&racing, execution);
        }
    });

    let (value, renders) = response(&waiting, PROMPTLY);
    assert_eq!(value["reason"], "result");
    assert_eq!(renders, 2);
}

#[test]
fn eviction_of_another_sessions_events_wakes_a_long_poll_with_a_gap() {
    let mut state = State::default();
    // Neither Session has an event of its own for retention to evict.
    add_session(&mut state, "claude:a", "@a");
    let b = add_session(&mut state, "claude:b", "@b");
    let hub = Arc::new(Hub::new(state));
    let cursor = position_of_a(&hub);
    let published = hub.with(|state| state.latest_event_seq());
    let waiting = wait_on_a(&hub, &cursor, LONG_WAIT, |_| {});
    hub.await_sleeper();
    hub.with(|state| {
        while state.evicted_event_seq() <= published {
            state.record_event(Some(b), None, "provider.stderr");
        }
    });

    let (value, _) = response(&waiting, PROMPTLY);
    assert_eq!(value["reason"], "gap");
    assert_eq!(value["gaps"][0]["component"], "events");
}

#[test]
fn a_baseline_long_poll_sleeps_through_eviction_that_came_before_it() {
    let (mut state, _, b) = two_sessions();
    while state.evicted_event_seq() == 0 {
        state.record_event(Some(b), None, "provider.stderr");
    }
    let hub = Arc::new(Hub::new(state));
    let wait = Duration::from_millis(300);
    let waiting = wait_on_a(&hub, &Value::Null, wait, |_| {});

    let (value, renders) = response(&waiting, wait + PROMPTLY);
    assert_eq!(value["reason"], "snapshot");
    assert_eq!(renders, 1, "eviction the baseline already saw woke it");
}

#[test]
fn a_long_poll_on_a_busy_session_reports_its_ages_as_of_the_response() {
    let (mut state, a, _) = two_sessions();
    submit(&mut state, a, "turn_1");
    let hub = Arc::new(Hub::new(state));
    let wait = Duration::from_millis(300);
    let waiting = wait_on_a(&hub, &position_of_a(&hub), wait, |_| {});

    let (value, renders) = response(&waiting, wait + PROMPTLY);
    assert_eq!(value["reason"], "timeout");
    let busy_for_ms = value["sessions"][0]["session"]["busy_for_ms"]
        .as_u64()
        .unwrap_or_else(|| panic!("no busy_for_ms in {value}"));
    assert!(
        busy_for_ms >= 250,
        "busy_for_ms {busy_for_ms} is the age the wait began with"
    );
    assert_eq!(
        renders, 2,
        "one render before the wait, one at its deadline"
    );
}

#[test]
fn a_long_poll_returns_once_the_daemon_shuts_down() {
    let (state, _, _) = two_sessions();
    let hub = Arc::new(Hub::new(state));
    let waiting = wait_on_a(&hub, &position_of_a(&hub), LONG_WAIT, |_| {});
    hub.await_sleeper();
    hub.with(State::begin_shutdown);

    response(&waiting, PROMPTLY);
}

#[test]
fn a_diagnostic_event_after_a_full_event_page_never_marks_has_more() {
    let (state, a, _) = two_sessions();
    let hub = Arc::new(Hub::new(state));
    let cursor = position_of_a(&hub);
    hub.with(|state| {
        for attempt in 1..=64 {
            state.record_provider_retry_event(Some(a), None, attempt);
        }
        state.record_event(Some(a), None, "provider.stderr");
    });
    let value = super::fetch(&hub, &json!({"session": "@a", "cursor": cursor}))
        .unwrap_or_else(|error| panic!("fetch failed: {error}"));
    assert_eq!(value["reason"], "change");
    assert_eq!(value["has_more"], false);
    assert_eq!(
        value["sessions"][0]["events"].as_array().map(Vec::len),
        Some(64)
    );

    // A 65th public event does mark has_more and delivers on the next page.
    hub.with(|state| {
        state.record_provider_retry_event(Some(a), None, 65);
    });
    let full = super::fetch(&hub, &json!({"session": "@a", "cursor": cursor}))
        .unwrap_or_else(|error| panic!("fetch failed: {error}"));
    assert_eq!(full["reason"], "page_full");
    assert_eq!(full["has_more"], true);
    assert_eq!(
        full["sessions"][0]["events"].as_array().map(Vec::len),
        Some(64)
    );

    let next = super::fetch(&hub, &json!({"session": "@a", "cursor": full["cursor"]}))
        .unwrap_or_else(|error| panic!("next fetch failed: {error}"));
    assert_eq!(
        next["sessions"][0]["events"].as_array().map(Vec::len),
        Some(1)
    );
}

#[test]
fn a_busy_long_poll_wakes_when_clock_digit_growth_fills_a_tight_budget() {
    let (mut state, a, _) = two_sessions();
    submit(&mut state, a, "turn_1");
    let hub = Arc::new(Hub::new(state));
    let cursor = position_of_a(&hub);
    hub.with(|state| {
        state.record_provider_retry_event(Some(a), None, 1);
        state.record_provider_retry_event(Some(a), None, 2);
    });
    // Wait until busy_for_ms is comfortably 2-digit (10..99ms) or 3-digit (100..999ms)
    // and measure exact bytes so gaining 1 digit overflows max_bytes.
    std::thread::sleep(Duration::from_millis(15));
    let initial = super::fetch(&hub, &json!({"session": "@a", "cursor": cursor}))
        .unwrap_or_else(|error| panic!("initial fetch failed: {error}"));
    let exact_bytes = serde_json::to_vec(&initial)
        .unwrap_or_else(|error| panic!("serialize failed: {error}"))
        .len();
    // Budget matches the current document plus the compact CLI wrapper overhead.
    let tight_budget = exact_bytes + 11;
    let started = Instant::now();
    let waited = super::fetch(
        &hub,
        &json!({
            "session": "@a",
            "cursor": cursor,
            "max_bytes": tight_budget,
            "wait_ms": 3000,
        }),
    )
    .unwrap_or_else(|error| panic!("waited fetch failed: {error}"));
    let elapsed = started.elapsed();
    assert_eq!(waited["reason"], "page_full");
    assert_eq!(waited["has_more"], true);
    assert_eq!(
        waited["sessions"][0]["events"].as_array().map(Vec::len),
        Some(1)
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "waited {elapsed:?} instead of waking on busy_for_ms digit rollover"
    );
}

#[test]
fn an_idle_deadline_advances_event_watermarks_without_rerendering() {
    let (state, a, b) = two_sessions();
    let hub = Arc::new(Hub::new(state));
    let wait = Duration::from_millis(150);

    // 1. Baseline idle poll: B emits events during A's wait; A does not re-render
    //    yet stores the up-to-date event watermark at deadline.
    let waiting = wait_on_a(&hub, &Value::Null, wait, |_| {});
    hub.await_sleeper();
    let latest_b = hub.with(|state| {
        for _ in 0..50 {
            state.record_event(Some(b), None, "provider.stderr");
        }
        state.latest_event_seq()
    });
    let (baseline, baseline_renders) = response(&waiting, wait + PROMPTLY);
    assert_eq!(baseline["reason"], "snapshot");
    assert_eq!(baseline_renders, 1);
    let stored = hub
        .with(|state| state.resolve_cursor(a, baseline["cursor"].as_str().unwrap_or("")))
        .unwrap_or_else(|error| panic!("resolve baseline cursor: {error}"));
    assert_eq!(stored.e, latest_b);

    // 2. Positioned idle poll: A receives a hidden diagnostic during wait; A does
    //    not re-render yet mints a cursor past the diagnostic so replay echoes it.
    let start_cursor = baseline["cursor"].clone();
    let waiting = wait_on_a(&hub, &start_cursor, wait, |_| {});
    hub.await_sleeper();
    hub.with(|state| {
        state.record_event(Some(a), None, "provider.stderr");
    });
    let (waited, positioned_renders) = response(&waiting, wait + PROMPTLY);
    assert_eq!(waited["reason"], "timeout");
    assert_eq!(positioned_renders, 1);
    assert_ne!(waited["cursor"], start_cursor);
    let replay = super::fetch(&hub, &json!({"session": "@a", "cursor": waited["cursor"]}))
        .unwrap_or_else(|error| panic!("replay fetch failed: {error}"));
    assert_eq!(replay["cursor"], waited["cursor"]);
}

#[test]
fn provider_activity_resetting_quiet_for_ms_never_causes_extra_renders_on_tight_budget() {
    let (mut state, a, _) = two_sessions();
    submit(&mut state, a, "turn_1");
    let hub = Arc::new(Hub::new(state));
    let cursor = position_of_a(&hub);
    // Keep busy_for_ms comfortably in 3-digit range (120..450ms) across both
    // iterations so busy_for_ms itself never crosses 1000ms during the 150ms wait.
    std::thread::sleep(Duration::from_millis(120));
    for extra_headroom in [30_usize, 0] {
        hub.with(|state| state.touch_provider(a));
        let fresh = super::fetch(&hub, &json!({"session": "@a", "cursor": cursor}))
            .unwrap_or_else(|error| panic!("fresh fetch failed: {error}"));
        let budget = serde_json::to_vec(&fresh)
            .unwrap_or_else(|error| panic!("serialize failed: {error}"))
            .len()
            + 11
            + extra_headroom;
        let wait = Duration::from_millis(150);
        let hub_bg = Arc::clone(&hub);
        let (done_tx, done_rx) = mpsc::channel();
        let params = json!({
            "session": "@a",
            "cursor": cursor,
            "max_bytes": budget,
            "wait_ms": u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
        });
        let waiting = std::thread::spawn(move || {
            let value = super::fetch(&hub_bg, &params);
            let _ = done_tx.send((value, RENDERS.get()));
        });
        hub.await_sleeper();
        let stop_at = Instant::now() + wait;
        while Instant::now() < stop_at {
            hub.with(|state| state.touch_provider(a));
            std::thread::sleep(Duration::from_millis(4));
        }
        let (result, renders) = done_rx
            .recv_timeout(wait + PROMPTLY)
            .unwrap_or_else(|error| panic!("fetch did not return: {error}"));
        assert!(waiting.join().is_ok());
        let value = result.unwrap_or_else(|error| panic!("fetch failed: {error}"));
        assert_eq!(value["reason"], "timeout");
        assert_eq!(
            renders, 2,
            "extra_headroom={extra_headroom}: expected only initial + deadline render, got {renders}"
        );
    }
}
