mod render;

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::{Value, json};

use crate::cursor;
use crate::error::{Code, WithCode, coded, fail};
use crate::fetch::render::{Rendered, SCHEMA_VERSION, retention_gap, validate_continuation};
use crate::ops::public_session_locked;
use crate::protocol::SessionState;
use crate::requests::PUBLISHED_REQUEST_LIMIT;
use crate::server::Daemon;
use crate::state::{FrozenResult, Hub, SessionKey, State};

/// Composite read bounds. Response size is part of the protocol: an LLM caller
/// pays for every byte, so pagination is not optional implementation tuning.
const FETCH_DEFAULT_MAX_BYTES: usize = 32 * 1024;
const FETCH_HARD_MAX_BYTES: usize = 256 * 1024;
const FETCH_EVENT_PAGE: usize = 64;
const FETCH_RESULT_PAGE: usize = 4;
const FETCH_MESSAGE_PAGE: usize = 64;
const FETCH_MESSAGE_MAX: usize = 512;
/// A long poll is bounded only to catch typos and leaked waiters.
const FETCH_MAX_WAIT_MS: u64 = 24 * 60 * 60 * 1000;

impl Daemon {
    pub(crate) fn fetch(&self, params: &Value) -> Result<Value> {
        fetch(&self.hub, params)
    }
}

/// One composite forward-delta read: current state, pending Requests, newly
/// terminalized results, lifecycle events, and the forward message delta,
/// from a cursor position. Every observation is a success; only malformed
/// requests, unknown Sessions, and unusable cursors are errors.
fn fetch(hub: &Hub, params: &Value) -> Result<Value> {
    let options = fetch_options(hub, params)?;
    let deadline = Instant::now() + options.wait;
    let mut bound: Option<i64> = None;
    loop {
        let (cut, basis) = fetch_session_cut(hub, &options, &mut bound)?;
        let mut clock_checked_at = Instant::now();
        #[cfg(test)]
        tests::rendering();
        let rendered = cut.render(&options)?;
        if rendered.settled || basis.shutting_down || Instant::now() >= deadline {
            return publish(hub, &options, rendered);
        }
        let mut current_ages = basis.clocked_ages;
        let outdated = loop {
            if Instant::now() >= deadline {
                break false;
            }
            let wake_at = current_ages
                .and_then(|(busy_ms, quiet_ms)| {
                    let remaining = deadline.saturating_duration_since(clock_checked_at);
                    let remaining_ms = u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX);
                    let delta_ms = basis.ms_until_clock_overflow(
                        busy_ms,
                        quiet_ms,
                        remaining_ms,
                        rendered.headroom,
                    )?;
                    clock_checked_at.checked_add(Duration::from_millis(delta_ms.saturating_add(1)))
                })
                .map_or(deadline, |rollover| rollover.min(deadline));
            if hub
                .wait_until(wake_at, |state| basis.outdated(state).then_some(()))
                .is_some()
            {
                break true;
            }
            if Instant::now() >= deadline {
                break false;
            }
            // Only the tight-budget clock rollover timer fired before deadline.
            // Re-check the live ages in O(1) without re-rendering: if
            // touch_provider reset quiet_for_ms, digits did not grow past
            // headroom and we keep waiting without wasting a render.
            let recheck = hub.with(|state| {
                if basis.outdated(state) {
                    return None;
                }
                Some(crate::ops::busy_ages_locked(state, basis.scope))
            });
            clock_checked_at = Instant::now();
            let Some(Some((cur_busy, cur_quiet))) = recheck else {
                break true;
            };
            if basis.clock_overflowed(cur_busy, cur_quiet, rendered.headroom) {
                break true;
            }
            current_ages = Some((cur_busy, cur_quiet));
        };
        // Nothing the cut read changed, so the response already rendered is
        // still current, unless it reports ages the clock alone advances.
        if !outdated && !basis.is_clocked() {
            return publish_idle(hub, &options, &basis, rendered);
        }
    }
}

/// Publish a response rendered before an idle wait that timed out with no
/// observable change. Advance only the internal event watermark when the
/// Session still matches `basis` and retention has not passed `event_floor`,
/// so a baseline does not lag behind other Sessions' events and a positioned
/// read does not re-scan hidden diagnostics—without re-rendering.
fn publish_idle(
    hub: &Hub,
    options: &FetchOptions,
    basis: &Basis,
    mut rendered: Rendered,
) -> Result<Value> {
    let mut value = rendered.value;
    let reused = hub.with(|state| {
        if !basis.outdated(state) {
            let current_event_seq = if options.baseline() {
                state.latest_event_seq()
            } else {
                state.latest_session_event_seq(options.scope)
            };
            rendered.cursor.e = rendered.cursor.e.max(current_event_seq);
        }
        if let Some(previous) = options.cursor.as_ref()
            && *previous == rendered.cursor
            && let Some(incoming) = options.incoming.as_ref()
        {
            return Ok::<_, anyhow::Error>(Some(incoming.clone()));
        }
        state.store_cursor(options.scope, options.position, rendered.cursor)?;
        Ok(None)
    })?;
    if let Some(incoming) = reused {
        value["cursor"] = json!(incoming);
    }
    Ok(value)
}

/// Attach the response to a position.
///
/// A poll whose watermark vector did not move keeps the caller's own
/// position rather than minting a new one: there is nothing new to name,
/// the caller has nothing to update, and an idle long poll cannot churn
/// the bounded set of retained positions. Internal bookkeeping can still
/// advance the vector beneath an empty public delta, which mints.
fn publish(hub: &Hub, options: &FetchOptions, rendered: Rendered) -> Result<Value> {
    let mut value = rendered.value;
    if let Some(previous) = options.cursor.as_ref()
        && *previous == rendered.cursor
        && let Some(incoming) = options.incoming.as_ref()
    {
        // Never longer than the reserved number, so the measured document
        // can only shrink.
        value["cursor"] = json!(incoming);
        return Ok(value);
    }
    hub.with(|state| state.store_cursor(options.scope, options.position, rendered.cursor))?;
    Ok(value)
}

fn fetch_options(hub: &Hub, params: &Value) -> Result<FetchOptions> {
    let selector = params.get("session").and_then(Value::as_str);
    let selector = selector
        .context("fetch requires a Session selector")
        .code(Code::InvalidArgument)?;
    let wait_ms = params.get("wait_ms").and_then(Value::as_u64).unwrap_or(0);
    if wait_ms > FETCH_MAX_WAIT_MS {
        fail!(
            InvalidArgument,
            "invalid wait duration; the maximum long poll is 24h"
        );
    }
    let max_bytes = usize::try_from(
        params
            .get("max_bytes")
            .and_then(Value::as_u64)
            .unwrap_or(FETCH_DEFAULT_MAX_BYTES as u64),
    )
    .unwrap_or(FETCH_DEFAULT_MAX_BYTES)
    .min(FETCH_HARD_MAX_BYTES);
    if max_bytes == 0 {
        fail!(
            InvalidArgument,
            "invalid max_bytes; the response budget must be positive"
        );
    }
    let message_limit = match params.get("messages").unwrap_or(&Value::Null) {
        Value::Bool(false) => 0,
        // Absent means the documented default: the message delta is on.
        Value::Null | Value::Bool(true) => FETCH_MESSAGE_PAGE,
        Value::Number(count) => usize::try_from(
            count
                .as_u64()
                .filter(|count| *count > 0)
                .context("invalid message budget; use a positive count")
                .code(Code::InvalidArgument)?
                .min(FETCH_MESSAGE_MAX as u64),
        )
        .unwrap_or(FETCH_MESSAGE_PAGE),
        _ => fail!(
            InvalidArgument,
            "invalid messages selection; use a boolean or a count"
        ),
    };
    let from_start = params
        .get("from_start")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    // Resolve through the ID index so a pre-rekey public ID, which a
    // key-bound cursor implies is still valid, keeps addressing the same
    // logical Session. The scope, the caller's position in it, and this
    // response's position are taken in one critical section, so a resume
    // cannot forward the scope between them.
    let (scope, incoming, cursor, position, instance_id) = hub.with(|state| -> Result<_> {
        let scope = state
            .resolve(selector)
            .with_context(|| format!("session not found: {selector}"))
            .code(Code::NotFound)?;
        let incoming = incoming_position(params)?;
        let cursor = match incoming.as_deref() {
            Some(position) => Some(state.resolve_cursor(scope, position)?),
            // The start of everything this daemon retains for the Session.
            None if from_start => Some(cursor::Cursor::new()),
            None => None,
        };
        // A response that advances the observation takes the scope's
        // next position. It is reserved before rendering so the
        // document can carry its own number while it is being measured.
        let position = state.reserve_cursor(scope);
        Ok((
            scope,
            incoming,
            cursor,
            position,
            state.instance_id().to_owned(),
        ))
    })?;
    Ok(FetchOptions {
        scope,
        position,
        incoming,
        cursor,
        wait: Duration::from_millis(wait_ms),
        message_limit,
        max_bytes,
        instance_id,
    })
}

fn fetch_session_cut(
    hub: &Hub,
    options: &FetchOptions,
    bound: &mut Option<i64>,
) -> Result<(Cut, Basis)> {
    let (mut cut, messages, basis) = hub.with(|state| -> Result<_> {
        let (cut, messages) = take_session_cut(state, options, bound)?;
        let basis = Basis::of(state, options, &cut);
        Ok((cut, messages, basis))
    })?;
    // Message bodies serialize outside the critical section.
    if let Some(source) = cut.sources.first_mut() {
        source.messages = messages
            .messages
            .iter()
            .map(|message| serde_json::to_value(message).unwrap_or(Value::Null))
            .collect();
    }
    Ok((cut, basis))
}

/// Everything one fetch observes, taken in one critical section. Message
/// bodies come back unserialized beside the cut.
fn take_session_cut(
    state: &State,
    options: &FetchOptions,
    bound: &mut Option<i64>,
) -> Result<(Cut, crate::messages::MessagePage)> {
    let key = options.scope;
    let session = state
        .session(key)
        // Once a resume forwards the scope the position was reserved in,
        // this cut would read the retained Session instead.
        .filter(|_| state.current_key(key) == key)
        .context("session not found: cursor no longer addresses a live Session")
        .code(Code::NotFound)?;
    let baseline = options.baseline();
    let mut position = options.position();
    let mut scope_gaps = Vec::new();
    let mut gaps = Vec::new();

    let (events, events_more, event_watermark) = if baseline {
        (Vec::new(), false, state.latest_event_seq())
    } else {
        let after = options.event_position();
        if after < state.evicted_event_seq() {
            scope_gaps.push(retention_gap("events"));
        }
        normalized_page(state, key, after, FETCH_EVENT_PAGE)
    };

    let (results, results_more) = if baseline {
        let latest = state.latest_result(key);
        // A baseline delivers only the latest retained result. Anchor the
        // watermark immediately below it so a chunked body resumes on the
        // same result instead of restarting from the oldest retained one.
        if let Some(result) = latest.as_ref() {
            position.x = result.execution_seq() - 1;
            position.px = None;
            position.po = 0;
        }
        (latest.into_iter().collect::<Vec<_>>(), false)
    } else {
        if position.x < state.evicted_result_seq(key) {
            gaps.push(retention_gap("results"));
        }
        state.results_after(key, position.x, FETCH_RESULT_PAGE)
    };
    validate_continuation(&position, &results)?;

    let messages = if options.message_limit == 0 {
        crate::messages::MessagePage {
            start: state.message_head(key),
            ..crate::messages::MessagePage::default()
        }
    } else if baseline {
        state.messages_tail(key, options.message_limit)
    } else {
        state.messages_after(key, position.m, options.message_limit)
    };
    if messages.gap {
        gaps.push(retention_gap("messages"));
    }
    position.m = messages.start;

    if bound.is_none() {
        *bound = state
            .lifecycle(key)
            .and_then(|lifecycle| lifecycle.active())
            .map(|execution| execution.seq)
            .or_else(|| state.latest_execution_seq(key));
    }
    let bound_terminal = bound.is_some_and(|seq| {
        seq <= position.x
            || state
                .execution(key, seq)
                .is_some_and(|execution| execution.state().is_terminal())
    });
    let requests = state.open_requests(key);
    let public = public_session_locked(state, key, &session);

    let cut = Cut {
        baseline,
        state: Some(session.state),
        bound_seq: *bound,
        bound_terminal,
        full_event_watermark: event_watermark,
        events_more,
        dropped_event_seq: None,
        scope_gaps,
        sources: vec![BucketSource {
            session: public,
            requests: requests
                .iter()
                .take(PUBLISHED_REQUEST_LIMIT)
                .map(crate::requests::RequestRecord::public)
                .collect(),
            requests_more: requests.len() > PUBLISHED_REQUEST_LIMIT,
            gaps,
            events,
            results,
            results_more,
            messages: Vec::new(),
            messages_more: messages.has_more,
            include_messages: options.message_limit > 0,
            incoming: position,
        }],
    };
    Ok((cut, messages))
}

#[derive(Clone)]
struct FetchOptions {
    /// The Session, whatever public ID addressed it.
    scope: SessionKey,
    /// Observation position this response publishes when it advances.
    position: u64,
    /// The position the caller supplied, kept when nothing advanced.
    incoming: Option<String>,
    cursor: Option<cursor::Cursor>,
    wait: Duration,
    /// Zero omits messages entirely.
    message_limit: usize,
    max_bytes: usize,
    instance_id: String,
}

impl FetchOptions {
    /// A cursorless request is the bounded baseline snapshot.
    fn baseline(&self) -> bool {
        self.cursor.is_none()
    }

    fn position(&self) -> cursor::SessionCursor {
        self.cursor
            .as_ref()
            .map(cursor::Cursor::session)
            .unwrap_or_default()
    }

    fn event_position(&self) -> i64 {
        self.cursor.as_ref().map_or(0, |cursor| cursor.e)
    }
}

/// An immutable observation cut taken in one critical section. Serialization
/// happens after the lock is released, so anything arriving during
/// serialization belongs to the next cursor.
struct Cut {
    baseline: bool,
    state: Option<SessionState>,
    /// Execution bound by a waiting fetch, and whether it has terminalized.
    bound_seq: Option<i64>,
    bound_terminal: bool,
    /// Watermark the event scan reached. Publishable only when every
    /// candidate event is committed and the cut hid none.
    full_event_watermark: i64,
    /// The scan stopped at its page limit; more events already exist.
    events_more: bool,
    /// Lowest event sequence this cut refused to include at all, because the
    /// Session it belongs to did not fit the page.
    dropped_event_seq: Option<i64>,
    /// Scope-wide gaps. Per-Session gaps live on the bucket.
    scope_gaps: Vec<Value>,
    sources: Vec<BucketSource>,
}

/// What a cut read that can change after it, noted in the critical section
/// that took the cut, so a long poll sleeps until the cut is out of date.
struct Basis {
    scope: SessionKey,
    /// The Session's latest change the cut saw. A resume that forwards the
    /// scope moves it too.
    changed_at: Option<u64>,
    /// Event retention evicting past this, for any Session, outdates the
    /// cut: a positioned cut then has a gap to report, and a baseline would
    /// publish a position retention already passed.
    event_floor: i64,
    shutting_down: bool,
    /// Busy Session ages (`busy_for_ms`, `quiet_for_ms`) as captured in the
    /// cut, which grow with the clock alone.
    clocked_ages: Option<(u64, u64)>,
}

impl Basis {
    fn of(state: &State, options: &FetchOptions, cut: &Cut) -> Self {
        let clocked_ages = (cut.state == Some(SessionState::Busy)).then(|| {
            let session = cut.sources.first().map(|source| &source.session);
            let busy_ms = session
                .and_then(|value| value.get("busy_for_ms"))
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let quiet_ms = session
                .and_then(|value| value.get("quiet_for_ms"))
                .and_then(Value::as_u64)
                .unwrap_or(0);
            (busy_ms, quiet_ms)
        });
        Self {
            scope: options.scope,
            changed_at: state.changed_at(options.scope),
            event_floor: if cut.baseline {
                cut.full_event_watermark
            } else {
                options.event_position()
            },
            shutting_down: state.shutting_down(),
            clocked_ages,
        }
    }

    const fn is_clocked(&self) -> bool {
        self.clocked_ages.is_some()
    }

    /// Minimum combined decimal digits of `(busy_for_ms, quiet_for_ms)` that
    /// would strictly exceed the rendered document's remaining byte headroom.
    fn clock_overflow_threshold(&self, headroom: usize) -> Option<usize> {
        let (rendered_busy, rendered_quiet) = self.clocked_ages?;
        let base_digits = decimal_digits(rendered_busy) + decimal_digits(rendered_quiet);
        base_digits.checked_add(headroom)?.checked_add(1)
    }

    fn clock_overflowed(&self, cur_busy_ms: u64, cur_quiet_ms: u64, headroom: usize) -> bool {
        let Some(threshold) = self.clock_overflow_threshold(headroom) else {
            return false;
        };
        decimal_digits(cur_busy_ms) + decimal_digits(cur_quiet_ms) >= threshold
    }

    /// Earliest milliseconds within `remaining_ms` at which decimal-digit
    /// growth of `(cur_busy_ms, cur_quiet_ms)` could strictly exceed the
    /// rendered document's `headroom`. Returns `None` when even reaching
    /// `remaining_ms` cannot overflow `headroom`.
    fn ms_until_clock_overflow(
        &self,
        cur_busy_ms: u64,
        cur_quiet_ms: u64,
        remaining_ms: u64,
        headroom: usize,
    ) -> Option<u64> {
        let threshold = self.clock_overflow_threshold(headroom)?;
        let max_busy = cur_busy_ms.saturating_add(remaining_ms);
        let max_quiet = cur_quiet_ms.saturating_add(remaining_ms);
        if decimal_digits(max_busy) + decimal_digits(max_quiet) < threshold {
            return None;
        }
        let mut delta = 0_u64;
        while decimal_digits(cur_busy_ms.saturating_add(delta))
            + decimal_digits(cur_quiet_ms.saturating_add(delta))
            < threshold
        {
            let step = [
                ms_to_next_digit(cur_busy_ms.saturating_add(delta)),
                ms_to_next_digit(cur_quiet_ms.saturating_add(delta)),
            ]
            .into_iter()
            .flatten()
            .min()?;
            delta = delta.checked_add(step)?;
            if delta > remaining_ms {
                return None;
            }
        }
        Some(delta)
    }

    fn outdated(&self, state: &State) -> bool {
        state.shutting_down()
            || state.changed_at(self.scope) != self.changed_at
            || state.evicted_event_seq() > self.event_floor
    }
}

const fn decimal_digits(mut value: u64) -> usize {
    let mut digits = 1;
    while value >= 10 {
        value /= 10;
        digits += 1;
    }
    digits
}

fn ms_to_next_digit(age_ms: u64) -> Option<u64> {
    let mut boundary = 10_u64;
    while boundary <= age_ms {
        boundary = boundary.checked_mul(10)?;
    }
    Some(boundary - age_ms)
}

/// Everything one Session could contribute. The builder decides what actually
/// ships; nothing here is a promise.
#[allow(clippy::struct_excessive_bools)]
struct BucketSource {
    session: Value,
    /// Pending Requests. Always current, never positioned by the cursor.
    requests: Vec<Value>,
    /// More Requests are pending than one response publishes.
    requests_more: bool,
    gaps: Vec<Value>,
    events: Vec<Value>,
    /// Shared with the Session, so taking the cut copies no result body.
    results: Vec<Arc<FrozenResult>>,
    results_more: bool,
    /// Messages after `incoming.m`, ascending, each carrying its `seq`.
    messages: Vec<Value>,
    messages_more: bool,
    include_messages: bool,
    incoming: cursor::SessionCursor,
}

/// The position the caller supplied. A position is a number, so accept it
/// spelled either way. Anything that is not a position at all is a malformed
/// request rather than a silent baseline.
fn incoming_position(params: &Value) -> Result<Option<String>> {
    match params.get("cursor") {
        None | Some(Value::Null) => None,
        Some(Value::String(position)) => Some(position.clone()),
        Some(Value::Number(position)) => Some(position.to_string()),
        Some(_) => fail!(CursorInvalid, "cursor must be a position number"),
    }
    // Canonicalize the spelling: "0001" names position 1 and must be
    // published back as "1", or the no-mint echo would replace the measured
    // document's short reserved number with an arbitrarily long caller-chosen
    // spelling and break the byte bound.
    .map(|position| {
        position
            .parse::<u64>()
            .map(|number| number.to_string())
            .map_err(|_| {
                coded(
                    Code::CursorInvalid,
                    format!("{position:?} is not a cursor position"),
                )
            })
    })
    .transpose()
}

type EventPage = (Vec<Value>, bool, i64);

fn normalized_page(state: &State, key: SessionKey, after: i64, limit: usize) -> EventPage {
    let mut page = Vec::new();
    let mut watermark = after;
    let mut has_more = false;
    for event in state.read_events(Some(key), after) {
        let Some(value) = normalize_event(&event) else {
            watermark = event.seq;
            continue;
        };
        if page.len() >= limit {
            has_more = true;
            break;
        }
        watermark = event.seq;
        page.push(value);
    }
    (page, has_more, watermark)
}

fn normalize_event(event: &crate::protocol::EventRecord) -> Option<Value> {
    let event_type = crate::lifecycle::public_event(&event.kind)?;
    // Pre-bind events belong to a launch that had no public identity. They are
    // plumbing, and publishing them would expose an internal launch ID that
    // the contract says is never a Session ID.
    if event.session.is_some() && event.session_id.is_none() {
        return None;
    }
    let mut value = json!({
        "schema_version": SCHEMA_VERSION,
        "seq": event.seq,
        "type": event_type,
        "session_id": event.session_id,
    });
    if let Some(execution_seq) = event.execution_seq {
        value["execution_seq"] = json!(execution_seq);
    }
    if event_type == "provider.retrying" {
        value["attempt"] = json!(event.retry_attempt.unwrap_or(1));
    }
    if event_type == "session.idle" {
        value["result_status"] = event
            .result_status
            .map_or(Value::Null, |status| json!(status));
    }
    if event_type == "session.blocked" {
        value["reason"] = json!("user_input");
    }
    Some(value)
}

#[cfg(test)]
mod tests;
