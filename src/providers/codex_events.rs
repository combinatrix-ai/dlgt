//! Codex lifecycle: how app-server notifications and server requests become
//! Session state, messages, and Requests.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::messages::{Decider, Decision, MessageBody};
use crate::protocol::{SessionRecord, SessionState, TurnState};
use crate::providers::ProviderProjection;
use crate::providers::claude::{brief, input_summary};
use crate::providers::codex::wire_len;
use crate::requests::{ProviderRequest, RequestDraft, RequestKind};
use crate::state::{ExecLease, GenLease, Hub, SessionKey, State};

/// At most this many notifications are held while an execution waits for
/// its `turn/start` response.
const HELD_REPORT_LIMIT: usize = 1024;
/// Held notifications together take at most this many bytes as JSON lines.
const HELD_REPORT_BYTES: usize = 4 * 1024 * 1024;

/// A Codex notification made ready for the Hub before its lock is taken: a
/// report that ends a turn keeps only what applying it reads, an item
/// notification comes with what it adds to its execution, and `bytes` is
/// what the report takes as one JSON line, escapes included.
#[derive(Debug)]
pub struct Report {
    message: Value,
    item: Option<ItemReport>,
    bytes: usize,
}

impl Report {
    /// `line_len` is the size of the JSON line `message` came as.
    pub fn new(mut message: Value, line_len: usize) -> Self {
        let bytes = if compact_turn_end(&mut message) {
            wire_len(&message)
        } else {
            line_len
        };
        let item = item_report(&mut message);
        Self {
            message,
            item,
            bytes,
        }
    }

    /// The report `message` is when Codex sends it as one compact JSON line.
    #[cfg(test)]
    pub fn as_sent(message: Value) -> Self {
        let line_len = wire_len(&message);
        Self::new(message, line_len)
    }

    fn ends_turn(&self) -> bool {
        self.message.get("method").and_then(Value::as_str) == Some("turn/completed")
    }
}

/// Reduce the items of a report that ends a turn to its final agent message,
/// all that applying it reads, moving that text rather than copying it.
/// Returns whether the report was one to reduce.
fn compact_turn_end(message: &mut Value) -> bool {
    if message.get("method").and_then(Value::as_str) != Some("turn/completed") {
        return false;
    }
    let Some(turn) = message.pointer_mut("/params/turn") else {
        return false;
    };
    if !turn.is_object() {
        return false;
    }
    let items = take_final_message(turn).map(|text| {
        Value::Object(Map::from_iter([
            ("type".to_owned(), Value::from("agentMessage")),
            ("text".to_owned(), Value::String(text)),
        ]))
    });
    if let Some(turn) = turn.as_object_mut() {
        turn.insert(
            "items".to_owned(),
            Value::Array(items.into_iter().collect()),
        );
    }
    true
}

/// What an item notification adds to its execution.
#[derive(Debug)]
enum ItemReport {
    /// A tool item started. `summary` says what it does, for an approval
    /// request about it to name.
    Started {
        id: String,
        summary: Arc<String>,
        message: MessageBody,
    },
    /// A tool item completed.
    Completed { id: String, message: MessageBody },
    /// The agent said something.
    Said(MessageBody),
}

/// Work out what an item notification adds to its execution, if anything.
/// Text a tool item's summary keeps, such as a command of any size, is moved
/// out of `message` rather than copied, and the Hub only shares it.
fn item_report(message: &mut Value) -> Option<ItemReport> {
    let completed = match message.get("method").and_then(Value::as_str)? {
        "item/started" => false,
        "item/completed" => true,
        _ => return None,
    };
    let item = message.pointer_mut("/params/item")?;
    let id = text_of(item, "id")?.to_owned();
    let kind = text_of(item, "type")?;
    if kind == "agentMessage" {
        return completed
            .then(|| text_of(item, "text"))
            .flatten()
            .filter(|text| !text.trim().is_empty())
            .map(|text| ItemReport::Said(MessageBody::assistant(text)));
    }
    let (tool, summary) = match kind {
        "commandExecution" => ("exec".to_owned(), take_text(item, "command")?),
        "fileChange" => (
            "apply_patch".to_owned(),
            item.get("changes")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|change| text_of(change, "path"))
                .collect::<Vec<_>>()
                .join(" "),
        ),
        "mcpToolCall" => (
            format!(
                "{}.{}",
                text_of(item, "server").unwrap_or("mcp"),
                text_of(item, "tool").unwrap_or("tool")
            ),
            item.get("arguments").map(input_summary).unwrap_or_default(),
        ),
        "dynamicToolCall" => (
            text_of(item, "tool").unwrap_or("tool").to_owned(),
            item.get("arguments").map(input_summary).unwrap_or_default(),
        ),
        "webSearch" => (
            "web_search".to_owned(),
            take_text(item, "query").unwrap_or_default(),
        ),
        "collabAgentToolCall" => (
            text_of(item, "tool").unwrap_or("agent").to_owned(),
            take_text(item, "prompt").unwrap_or_default(),
        ),
        _ => return None,
    };
    if !completed {
        let message = MessageBody::tool_call(&tool, &summary);
        return Some(ItemReport::Started {
            id,
            summary: Arc::new(summary),
            message,
        });
    }
    let status = text_of(item, "status").unwrap_or("completed");
    let exit_code = item.get("exitCode").and_then(Value::as_i64);
    let ok = !matches!(status, "failed" | "declined")
        && exit_code.is_none_or(|code| code == 0)
        && item.get("error").is_none_or(Value::is_null)
        && item.get("success").and_then(Value::as_bool) != Some(false);
    let output = brief(text_of(item, "aggregatedOutput").unwrap_or_default());
    let outcome = if !output.is_empty() {
        output
    } else if let Some(code) = exit_code {
        format!("exit {code}")
    } else {
        status.to_owned()
    };
    Some(ItemReport::Completed {
        id,
        message: MessageBody::tool_result(&tool, ok, &outcome),
    })
}

fn text_of<'a>(value: &'a Value, name: &str) -> Option<&'a str> {
    value.get(name).and_then(Value::as_str)
}

/// Move the text `value` has as `name` out of it, leaving it empty.
fn take_text(value: &mut Value, name: &str) -> Option<String> {
    match value.get_mut(name)? {
        Value::String(text) => Some(std::mem::take(text)),
        _ => None,
    }
}

/// What dlgt carries from one notification of a Codex generation to the
/// next.
///
/// Codex names turns per process: the new process of a resumed thread counts
/// its turns from the start again, so a turn ID names an execution only
/// within the generation whose process handed it out.
#[derive(Debug, Default)]
pub struct CodexTurns {
    /// Each provider turn this generation bound, and its execution.
    bound: HashMap<String, ExecLease>,
    /// Notifications that name a turn not bound yet, held while the active
    /// execution waits for the `turn/start` response naming its own turn.
    held: HeldReports,
    /// What each started tool item does, by execution and item ID, so a
    /// later approval request can say what it approves.
    items: HashMap<i64, HashMap<String, Arc<String>>>,
}

/// Notifications held while an execution waits for its `turn/start`
/// response, within [`HELD_REPORT_LIMIT`] and [`HELD_REPORT_BYTES`]. Past
/// either bound the oldest reports that do not end a turn make room for a
/// newer one. A held turn's end is never dropped, since the transport counts
/// a turn ended once dlgt keeps its end; one there is no room for is refused
/// instead, and the transport lets a later copy of it through.
#[derive(Debug, Default)]
struct HeldReports {
    reports: VecDeque<Report>,
    /// The size of `reports` as JSON lines.
    bytes: usize,
    /// A report was dropped since the reports were last taken.
    dropped: bool,
}

/// What holding one report did.
struct Holding {
    /// The report is held.
    kept: bool,
    /// The first report since the reports were last taken was dropped: this
    /// one, or an older one to make room for it.
    first_drop: bool,
}

impl HeldReports {
    /// Hold `report` if the bounds leave room for it once every older report
    /// that does not end a turn is dropped, and drop what they then require.
    fn hold(&mut self, report: Report) -> Holding {
        let dropped_before = self.dropped;
        let (ends, ends_bytes) = self
            .reports
            .iter()
            .filter(|held| held.ends_turn())
            .fold((0, 0), |(count, bytes), held| {
                (count + 1, bytes + held.bytes)
            });
        let kept = ends < HELD_REPORT_LIMIT && ends_bytes + report.bytes <= HELD_REPORT_BYTES;
        if kept {
            self.bytes += report.bytes;
            self.reports.push_back(report);
        } else {
            self.dropped = true;
        }
        // The check above leaves room for the new report once every older
        // report that does not end a turn is gone.
        while self.reports.len() > HELD_REPORT_LIMIT || self.bytes > HELD_REPORT_BYTES {
            let Some(oldest) = self.reports.iter().position(|held| !held.ends_turn()) else {
                break;
            };
            if let Some(dropped) = self.reports.remove(oldest) {
                self.bytes -= dropped.bytes;
                self.dropped = true;
            }
        }
        Holding {
            kept,
            first_drop: self.dropped && !dropped_before,
        }
    }

    /// The held reports, oldest first, leaving none held.
    fn take(&mut self) -> impl Iterator<Item = Report> + use<> {
        std::mem::take(self).reports.into_iter()
    }
}

impl CodexTurns {
    /// Bind `provider_turn_id` to `execution`. Executions whose results
    /// retention dropped no longer need their bindings, and items of earlier
    /// executions no longer get approval requests.
    fn bind(&mut self, state: &State, provider_turn_id: &str, execution: ExecLease) {
        self.bound
            .retain(|_, bound| state.execution_of(*bound).is_some());
        self.items.retain(|&seq, _| seq >= execution.seq());
        self.bound.insert(provider_turn_id.to_owned(), execution);
    }

    /// Keep what an item notification of the execution `seq` says about its
    /// item, and return the message it stands for.
    fn note(&mut self, seq: Option<i64>, item: ItemReport) -> MessageBody {
        match item {
            ItemReport::Started {
                id,
                summary,
                message,
            } => {
                if let Some(seq) = seq {
                    self.items.entry(seq).or_default().insert(id, summary);
                }
                message
            }
            ItemReport::Completed { id, message } => {
                if let Some(items) = seq.and_then(|seq| self.items.get_mut(&seq)) {
                    items.remove(&id);
                }
                message
            }
            ItemReport::Said(message) => message,
        }
    }

    /// What dlgt remembers about the item of `execution` a server request is
    /// about.
    fn item_of(&self, execution: ExecLease, request: &Value) -> Option<Arc<String>> {
        let id = request.pointer("/params/itemId").and_then(Value::as_str)?;
        self.items.get(&execution.seq())?.get(id).cloned()
    }

    /// The Request one server request stands for. `item` is the summary
    /// dlgt kept of the thread item it is about: drafting reads nothing else
    /// of the projection, so it can run outside the Hub.
    #[allow(clippy::too_many_lines)]
    fn request(session_cwd: &str, item: Option<&str>, request: &Value) -> Option<RequestDraft> {
        let method = request.get("method").and_then(Value::as_str)?;
        let provider_key = request.get("id")?.to_string();
        let params = request.get("params").unwrap_or(&Value::Null);
        let text = |name: &str| params.get(name).and_then(Value::as_str);
        let approval = |provider, tool: &str, summary: String, input: Value| RequestDraft {
            kind: RequestKind::Approval,
            provider_key: provider_key.clone(),
            provider,
            tool: tool.to_owned(),
            summary,
            input,
            cwd: Some(text("cwd").unwrap_or(session_cwd).to_owned()),
            reason: text("reason").map(str::to_owned),
            text: None,
            choices: Vec::new(),
        };
        let question = |provider, tool: &str, asked: String, choices: Vec<String>| RequestDraft {
            kind: RequestKind::Question,
            provider_key: provider_key.clone(),
            provider,
            tool: tool.to_owned(),
            summary: String::new(),
            input: Value::Null,
            cwd: None,
            reason: None,
            text: Some(asked),
            choices,
        };
        Some(match method {
            "item/commandExecution/requestApproval" => {
                let command = text("command")
                    .or(item)
                    .map(str::to_owned)
                    .unwrap_or_default();
                approval(
                    ProviderRequest::CodexCommand,
                    "exec",
                    command.clone(),
                    json!({"command": command}),
                )
            }
            "item/fileChange/requestApproval" => {
                let files = item.map(str::to_owned).unwrap_or_default();
                approval(
                    ProviderRequest::CodexFileChange,
                    "apply_patch",
                    files.clone(),
                    json!({"files": files, "grant_root": params.get("grantRoot")}),
                )
            }
            "item/permissions/requestApproval" => {
                let permissions = params.get("permissions").cloned().unwrap_or(Value::Null);
                approval(
                    ProviderRequest::CodexPermissions {
                        permissions: permissions.clone(),
                    },
                    "permissions",
                    permissions.to_string(),
                    permissions,
                )
            }
            "item/tool/requestUserInput" => {
                let questions = params
                    .get("questions")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let field = |question: &Value, name: &str| {
                    question
                        .get(name)
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned()
                };
                let choices = if let [question] = questions.as_slice() {
                    question
                        .get("options")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .map(|option| field(option, "label"))
                        .collect()
                } else {
                    Vec::new()
                };
                question(
                    ProviderRequest::CodexUserInput {
                        question_ids: questions.iter().map(|q| field(q, "id")).collect(),
                    },
                    "request_user_input",
                    questions
                        .iter()
                        .map(|q| field(q, "question"))
                        .collect::<Vec<_>>()
                        .join("\n"),
                    choices,
                )
            }
            "mcpServer/elicitation/request" => {
                let form = text("mode") != Some("url");
                let mut asked = text("message").unwrap_or_default().to_owned();
                if let Some(url) = text("url") {
                    asked = format!("{asked}\n{url}");
                }
                question(
                    ProviderRequest::CodexElicitation {
                        schema: params
                            .get("requestedSchema")
                            .cloned()
                            .unwrap_or(Value::Null),
                        form,
                    },
                    text("serverName").unwrap_or("mcp"),
                    asked,
                    Vec::new(),
                )
            }
            _ => return None,
        })
    }
}

fn review_action(action: &Value) -> (&'static str, String) {
    let text = |name: &str| action.get(name).and_then(Value::as_str).unwrap_or_default();
    let joined = |name: &str| {
        action
            .get(name)
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(" ")
    };
    match action.get("type").and_then(Value::as_str) {
        Some("command") => ("exec", text("command").to_owned()),
        Some("execve") => ("exec", joined("argv")),
        Some("writeStdin") => ("exec", text("stdin").to_owned()),
        Some("applyPatch") => ("apply_patch", joined("files")),
        _ => ("tool", action.to_string()),
    }
}

/// Append `text` as a notice of the execution numbered `execution`, or of
/// the active one when it names none.
fn notice(state: &mut State, key: SessionKey, execution: Option<i64>, text: Option<&Value>) {
    if let Some(text) = text.and_then(Value::as_str).filter(|text| !text.is_empty()) {
        state.append_execution_message(key, execution, MessageBody::notice(text));
    }
}

/// Apply one Codex app-server notification to the Session. One that names a
/// turn this generation has not bound waits while the active execution waits
/// for its `turn/start` response: it may be that execution's own turn.
/// Returns whether dlgt kept the notification, which it does unless there
/// was no room to hold it.
pub fn apply_notification(
    state: &mut State,
    lease: GenLease,
    turns: &mut CodexTurns,
    report: Report,
) -> Result<bool> {
    let session = state
        .session(lease.key())
        .context("session disappeared while handling Codex notification")?;
    state.touch_provider(lease.key());
    if names_unbound_turn(&session, turns, &report.message)? && awaits_turn_start(state, lease) {
        let holding = turns.held.hold(report);
        if holding.first_drop
            && let Some(execution) = state.active_execution(lease)
        {
            state.record_execution_event(execution, "provider.held_reports_dropped");
        }
        return Ok(holding.kept);
    }
    apply_to_bound(state, lease, turns, &session, report)?;
    Ok(true)
}

/// Bind the turn Codex named in its `turn/start` response to `execution`,
/// which submitted it, then apply the notifications held while it waited
/// for its own turn. A held notification naming any other turn never
/// reaches an execution, this one or one it would start: it is an unmatched
/// diagnostic.
pub fn bind_turn(
    state: &mut State,
    turns: &mut CodexTurns,
    execution: ExecLease,
    provider_turn_id: &str,
) -> Result<()> {
    let bound = state.mark_turn_started(execution, Some(provider_turn_id));
    if bound {
        turns.bind(state, provider_turn_id, execution);
    }
    let lease = execution.gen_lease();
    let mut applied = Ok(());
    for report in turns.held.take() {
        if bound && turn_named(&report.message) == Some(provider_turn_id) {
            applied = applied.and(apply_notification(state, lease, turns, report).map(|_| ()));
        } else {
            record_unmatched(state, lease.key(), &report.message);
        }
    }
    applied
}

/// The provider turn a notification names, if it names one.
fn turn_named(message: &Value) -> Option<&str> {
    let params = message.get("params")?;
    let turn = match message.get("method").and_then(Value::as_str)? {
        "turn/started" | "turn/completed" => params.pointer("/turn/id"),
        "item/started" | "item/completed" | "item/autoApprovalReview/completed" | "error" => {
            params.get("turnId")
        }
        _ => None,
    };
    turn?.as_str()
}

/// Record a notification naming a turn no execution of this generation
/// runs as the diagnostic it is. Items of such a turn are ignored.
fn record_unmatched(state: &mut State, key: SessionKey, message: &Value) {
    let kind = match message.get("method").and_then(Value::as_str) {
        Some("turn/started") => "provider.turn_started_unmatched",
        Some("turn/completed") => "provider.completion_unmatched",
        Some("error") => "provider.error_unmatched",
        _ => return,
    };
    state.record_event(Some(key), None, kind);
}

/// Whether a notification of this Session's thread names a turn this
/// generation has not bound.
fn names_unbound_turn(
    session: &SessionRecord,
    turns: &CodexTurns,
    message: &Value,
) -> Result<bool> {
    match turn_named(message) {
        Some(turn) if !turns.bound.contains_key(turn) => {
            codex_thread_matches(session, message.get("params").unwrap_or(&Value::Null))
        }
        _ => Ok(false),
    }
}

/// Whether the active execution of the generation `lease` names is waiting
/// for the `turn/start` response that names its turn.
fn awaits_turn_start(state: &State, lease: GenLease) -> bool {
    state
        .active_execution(lease)
        .and_then(|execution| state.execution_of(execution))
        .is_some_and(|execution| execution.provider_turn_id().is_none())
}

#[allow(clippy::too_many_lines)]
fn apply_to_bound(
    state: &mut State,
    lease: GenLease,
    turns: &mut CodexTurns,
    session: &SessionRecord,
    report: Report,
) -> Result<()> {
    let Report {
        mut message, item, ..
    } = report;
    let key = lease.key();
    let method = message
        .get("method")
        .and_then(Value::as_str)
        .context("Codex notification has no method")?;
    let params = message.get("params").unwrap_or(&Value::Null);
    match method {
        "thread/started" => {
            let _thread_id = params
                .pointer("/thread/id")
                .and_then(Value::as_str)
                .context("Codex thread/started had no thread id")?;
            state.record_event(Some(key), None, "provider.thread_started");
        }
        "turn/started" => {
            if !codex_thread_matches(session, params)? {
                return Ok(());
            }
            let provider_turn_id = params
                .pointer("/turn/id")
                .and_then(Value::as_str)
                .context("Codex turn/started had no turn id")?;
            if let Some(&execution) = turns.bound.get(provider_turn_id) {
                state.mark_turn_started(execution, None);
            } else if let Some(execution) = state.active_execution(lease) {
                // Another turn started while this execution runs its own.
                state.record_execution_event(execution, "provider.turn_started_unmatched");
            } else {
                // Codex started a turn dlgt did not submit: it becomes a new
                // execution, bound to that turn, so its result stays
                // observable and a cancel can interrupt it.
                let turn_id = format!("turn_{}", Uuid::new_v4().simple());
                let execution = state.submit_turn(lease, &turn_id, Some(provider_turn_id))?;
                turns.bind(state, provider_turn_id, execution);
            }
        }
        "error" => {
            if !codex_thread_matches(session, params)? {
                return Ok(());
            }
            // An error belongs to the execution its turn is bound to; one
            // naming a turn no execution of this generation runs reaches
            // none of them.
            let execution = match owner(turns, params) {
                Owner::Session => state.active_execution(lease),
                Owner::Execution(execution) => Some(execution),
                Owner::Unbound => {
                    record_unmatched(state, key, &message);
                    return Ok(());
                }
            };
            let turn_id = execution
                .and_then(|execution| state.execution_of(execution))
                .map(|execution| execution.turn_id().to_owned());
            let will_retry = params
                .get("willRetry")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if will_retry {
                let attempt = params.get("attempt").and_then(Value::as_u64).unwrap_or(1);
                state.record_provider_retry_event(Some(key), turn_id.as_deref(), attempt);
            } else {
                state.record_event(Some(key), turn_id.as_deref(), "provider.error");
                notice(
                    state,
                    key,
                    execution.map(ExecLease::seq),
                    params.pointer("/error/message"),
                );
            }
        }
        "turn/completed" => {
            if !codex_thread_matches(session, params)? {
                return Ok(());
            }
            let provider_turn_id = params
                .pointer("/turn/id")
                .and_then(Value::as_str)
                .context("Codex turn/completed had no turn id")?;
            let status = params
                .pointer("/turn/status")
                .and_then(Value::as_str)
                .context("Codex turn/completed had no status")?;
            let turn_state = match status {
                "completed" => TurnState::Completed,
                "failed" => TurnState::Failed,
                "interrupted" => TurnState::Interrupted,
                _ => bail!("invalid Codex terminal turn status {status:?}"),
            };
            let Some(&execution) = turns.bound.get(provider_turn_id) else {
                state.record_event(Some(key), None, "provider.completion_unmatched");
                return Ok(());
            };
            let provider_turn_id = provider_turn_id.to_owned();
            let error = (turn_state != TurnState::Completed)
                .then(|| sanitize_codex_error(params.pointer("/turn/error")));
            let final_message = message
                .pointer_mut("/params/turn")
                .and_then(take_final_message);
            let completed = state.finish_turn_if_matching(
                execution,
                Some(&provider_turn_id),
                turn_state,
                final_message,
                error,
            )?;
            // Codex ended a canceled execution's turn: the interrupt, that
            // cancel's one control, has nothing left to stop. The cancel
            // settles before the next report is read, so a turn Codex starts
            // next becomes an execution of its own.
            if state.cancel_provider_finished(execution) {
                state.finish_cancel_control(execution);
            }
            // The lifecycle records the result event; a report that matched
            // no execution is recorded here, as a diagnostic.
            let settled = completed
                || state.settle_canceled_turn(execution, Some(&provider_turn_id))
                || state
                    .execution_of(execution)
                    .is_some_and(|execution| execution.state() == TurnState::Canceled);
            if !settled {
                state.record_execution_event(execution, "provider.completion_unmatched");
            }
        }
        "item/started" | "item/completed" => {
            if !codex_thread_matches(session, params)? {
                return Ok(());
            }
            let Some(item) = item else {
                return Ok(());
            };
            // The item's execution is settled before anything is recorded
            // about the item, so an item of one execution never stands in
            // for another's.
            let seq = match owner(turns, params) {
                Owner::Session => state.active_execution(lease).map(ExecLease::seq),
                Owner::Execution(execution) => Some(execution.seq()),
                Owner::Unbound => return Ok(()),
            };
            let body = turns.note(seq, item);
            state.append_execution_message(key, seq, body);
        }
        "item/autoApprovalReview/completed" => {
            if !codex_thread_matches(session, params)? {
                return Ok(());
            }
            let decision = match params.pointer("/review/status").and_then(Value::as_str) {
                Some("approved") => Decision::Approved,
                Some("denied") => Decision::Denied,
                Some("timedOut") => Decision::TimedOut,
                Some("aborted") => Decision::Aborted,
                _ => return Ok(()),
            };
            let execution = match owner(turns, params) {
                Owner::Session => None,
                Owner::Execution(execution) => Some(execution.seq()),
                Owner::Unbound => return Ok(()),
            };
            let action = params.get("action").unwrap_or(&Value::Null);
            let (tool, summary) = review_action(action);
            state.append_execution_message(
                key,
                execution,
                MessageBody::approval(
                    decision,
                    Decider::ProviderReviewer,
                    params.pointer("/review/riskLevel").and_then(Value::as_str),
                    None,
                    tool,
                    &summary,
                ),
            );
        }
        "serverRequest/resolved" => {
            if let Some(id) = params.get("requestId") {
                state.cancel_requests(lease, &id.to_string());
            }
        }
        "dlgt/server/unsupported" => {
            let method = params.get("method").and_then(Value::as_str).unwrap_or("?");
            state.append_message(
                key,
                MessageBody::notice(&format!(
                    "Codex sent a server request dlgt cannot answer ({method}); it was refused"
                )),
            );
        }
        "warning" | "guardianWarning" | "configWarning" => {
            notice(
                state,
                key,
                None,
                params.get("message").or_else(|| params.get("summary")),
            );
        }
        "dlgt/protocol/error" => {
            state.record_event(
                Some(key),
                session.active_turn_id.as_deref(),
                "provider.protocol_error",
            );
        }
        _ => {}
    }
    Ok(())
}

/// Open the Request a Codex server request stands for, and say whether dlgt
/// took it; Codex gets an error reply for one it refused.
pub fn open_server_request(hub: &Hub, lease: GenLease, message: &Value) -> bool {
    open_measured_server_request(
        hub,
        lease,
        message,
        RequestDraft::fits_minimum_request_budget,
    )
}

/// Drafting a Request copies provider JSON and measuring it renders the
/// draft, so both happen between two critical sections: the first finds the
/// execution the server request names, the second opens the Request only
/// while that generation still owns the Session and that execution still
/// runs the provider turn.
fn open_measured_server_request(
    hub: &Hub,
    lease: GenLease,
    message: &Value,
    fits: impl FnOnce(&RequestDraft) -> bool,
) -> bool {
    let key = lease.key();
    let params = message.get("params").unwrap_or(&Value::Null);
    let found = hub.with(|state| {
        state
            .with_projection(lease, ProviderProjection::as_codex_mut, |state, turns| {
                state.touch_provider(key);
                let session = state.session(key)?;
                let execution = server_request_execution(state, lease, &session, params)?;
                Some((
                    session.cwd.clone(),
                    turns.item_of(execution, params),
                    execution,
                ))
            })
            .flatten()
    });
    let Some((cwd, item, execution)) = found else {
        return false;
    };
    let Some(draft) = CodexTurns::request(&cwd, item.as_deref().map(String::as_str), params) else {
        return false;
    };
    let fits = fits(&draft);
    hub.with(|state| {
        let waiting = state.is_current(lease)
            && state.session(key).is_some_and(|session| {
                server_request_execution(state, lease, &session, params) == Some(execution)
            });
        if !waiting {
            return false;
        }
        if !fits {
            state.append_message(
                key,
                MessageBody::notice(
                    "Codex form was declined because its exact schema exceeds dlgt's Request size limit",
                ),
            );
            return false;
        }
        state.open_request(execution, draft).is_some()
    })
}

/// The execution a server request may block: the active one of the
/// generation `lease` names, while it still runs the provider turn the
/// request names.
fn server_request_execution(
    state: &State,
    lease: GenLease,
    session: &SessionRecord,
    params: &Value,
) -> Option<ExecLease> {
    let inner = params.get("params")?;
    let provider_turn_id = inner.get("turnId").and_then(Value::as_str)?;
    if !codex_thread_matches(session, inner).is_ok_and(|matches| matches)
        || !matches!(session.state, SessionState::Busy | SessionState::Blocked)
    {
        return None;
    }
    let execution = state.active_execution(lease)?;
    state
        .execution_of(execution)
        .is_some_and(|running| {
            running.state() == TurnState::Running
                && running.provider_turn_id() == Some(provider_turn_id)
        })
        .then_some(execution)
}

fn codex_thread_matches(session: &SessionRecord, params: &Value) -> Result<bool> {
    let thread_id = params
        .get("threadId")
        .and_then(Value::as_str)
        .context("Codex notification had no threadId")?;
    Ok(session
        .id
        .strip_prefix("codex:")
        .is_some_and(|provider_id| provider_id == thread_id))
}

/// Who a notification belongs to, by the turn it names.
enum Owner {
    /// It names no turn: the Session, and whichever execution runs now.
    Session,
    /// It names a turn this generation bound to an execution.
    Execution(ExecLease),
    /// It names a turn no execution of this generation runs.
    Unbound,
}

fn owner(turns: &CodexTurns, params: &Value) -> Owner {
    match params.get("turnId").and_then(Value::as_str) {
        None => Owner::Session,
        Some(turn) => turns
            .bound
            .get(turn)
            .map_or(Owner::Unbound, |&execution| Owner::Execution(execution)),
    }
}

/// Take the text of the turn's last agent message out of the notification.
fn take_final_message(turn: &mut Value) -> Option<String> {
    let item = turn
        .get_mut("items")?
        .as_array_mut()?
        .iter_mut()
        .rev()
        .find(|item| item.get("type").and_then(Value::as_str) == Some("agentMessage"))?;
    match item.get_mut("text")?.take() {
        Value::String(text) => Some(text),
        _ => None,
    }
}

fn sanitize_codex_error(error: Option<&Value>) -> Value {
    let Some(error) = error.filter(|value| !value.is_null()) else {
        return Value::Null;
    };
    json!({
        "code": error.get("codexErrorInfo").and_then(Value::as_str).unwrap_or("provider_error"),
        "message": sanitize_message(error.get("message").and_then(Value::as_str).unwrap_or("Codex turn failed")),
    })
}

fn sanitize_message(message: &str) -> String {
    message.chars().take(4_096).collect()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        CodexTurns, HELD_REPORT_BYTES, HELD_REPORT_LIMIT, Report, apply_notification, bind_turn,
        open_measured_server_request, open_server_request,
    };
    use crate::protocol::{ApprovalsMode, SessionState, TurnState};
    use crate::providers::ProviderProjection;
    use crate::state::{ExecView, FrozenResult, GenLease, Hub, NewSession, SessionKey, State};

    fn ready_store(_agent: &str) -> State {
        let mut store = State::default();
        store
            .insert_session(&NewSession {
                id: "codex:thread-1",
                alias: "@worker",
                title: "worker",
                agent: "codex",
                cwd: "/tmp",
                model: None,
                effort: None,
                harness_options: &[],
                approvals: ApprovalsMode::Ask,
            })
            .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
        assert!(store.set_session_running(store.key("codex:thread-1")));
        assert!(store.set_session_state(store.key("codex:thread-1"), SessionState::Idle));
        store
    }

    fn apply_codex_notification(
        store: &mut State,
        selector: &str,
        message: &serde_json::Value,
    ) -> anyhow::Result<bool> {
        let lease = store.lease(store.key(selector));
        apply_notification(
            store,
            lease,
            &mut CodexTurns::default(),
            Report::as_sent(message.clone()),
        )
    }

    fn apply(
        store: &mut State,
        turns: &mut CodexTurns,
        message: &serde_json::Value,
    ) -> anyhow::Result<bool> {
        let lease = store.lease(store.key("codex:thread-1"));
        apply_notification(store, lease, turns, Report::as_sent(message.clone()))
    }

    /// The store behind a Hub, its Session holding `turns` as the projection
    /// a Codex runtime attaches, so a server request takes the runtime's
    /// path.
    fn serve((mut store, turns): (State, CodexTurns)) -> Hub {
        let key = store.key("codex:thread-1");
        let generation = store.lease(key);
        store.attach_projection(generation, ProviderProjection::Codex(turns));
        Hub::new(store)
    }

    fn runtime(hub: &Hub) -> (SessionKey, GenLease) {
        hub.with(|store| {
            let key = store.key("codex:thread-1");
            (key, store.lease(key))
        })
    }

    /// Hand Codex's server request to the Session, as its runtime does.
    fn server_request(hub: &Hub, request: &serde_json::Value) -> bool {
        let (_, generation) = runtime(hub);
        open_server_request(hub, generation, request)
    }

    fn approval_request() -> serde_json::Value {
        json!({
            "method": "dlgt/server/request",
            "params": {"method": "item/commandExecution/requestApproval", "id": 1,
                "params": {"threadId": "thread-1", "turnId": "provider-turn", "command": "echo x"}}
        })
    }

    fn busy_store() -> (State, CodexTurns) {
        let mut store = ready_store("codex");
        let execution = store
            .insert_turn("turn_1", store.key("codex:thread-1"))
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        // The turn/start response binds the provider turn, as CodexStart does.
        let mut turns = CodexTurns::default();
        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind provider-turn: {error}"));
        (store, turns)
    }

    fn started(turn: &str) -> serde_json::Value {
        json!({"method": "turn/started",
               "params": {"threadId": "thread-1", "turn": {"id": turn, "items": []}}})
    }

    fn answered(turn: &str, text: &str) -> serde_json::Value {
        json!({"method": "item/completed", "params": {"threadId": "thread-1", "turnId": turn,
               "item": {"type": "agentMessage", "id": "msg-1", "text": text}}})
    }

    fn completed(turn: &str, text: &str) -> serde_json::Value {
        json!({"method": "turn/completed", "params": {"threadId": "thread-1", "turn": {
               "id": turn, "status": "completed",
               "items": [{"type": "agentMessage", "id": "msg-1", "text": text}]}}})
    }

    fn error(turn: &str, will_retry: bool, text: &str) -> serde_json::Value {
        json!({"method": "error", "params": {"threadId": "thread-1", "turnId": turn,
               "willRetry": will_retry, "error": {"message": text}}})
    }

    /// The kinds of the events recorded for the Session.
    fn event_kinds(store: &State) -> Vec<String> {
        store
            .read_events(Some(store.key("codex:thread-1")), 0)
            .into_iter()
            .map(|event| event.kind)
            .collect()
    }

    fn denied(turn: &str) -> serde_json::Value {
        json!({"method": "item/autoApprovalReview/completed", "params": {
               "threadId": "thread-1", "turnId": turn, "reviewId": "rv",
               "review": {"status": "denied", "riskLevel": "high", "rationale": "x"},
               "action": {"type": "command", "command": "rm -rf /"}}})
    }

    fn file_change(turn: &str, item: &str, path: &str) -> serde_json::Value {
        json!({"method": "item/started", "params": {"threadId": "thread-1", "turnId": turn,
               "item": {"type": "fileChange", "id": item, "changes": [{"path": path}]}}})
    }

    /// Apply each of `notifications`, in order.
    fn apply_all(store: &mut State, turns: &mut CodexTurns, notifications: &[serde_json::Value]) {
        for message in notifications {
            apply(store, turns, message)
                .unwrap_or_else(|error| panic!("failed to apply {message}: {error}"));
        }
    }

    /// The kind and execution of each message, oldest first.
    fn owners(store: &State) -> Vec<(String, Option<i64>)> {
        messages(store)
            .iter()
            .map(|message| {
                (
                    message["kind"].as_str().unwrap_or_default().to_owned(),
                    message["execution_seq"].as_i64(),
                )
            })
            .collect()
    }

    fn result_of(store: &State, turn_id: &str) -> std::sync::Arc<FrozenResult> {
        store
            .get_turn(turn_id)
            .and_then(ExecView::result)
            .cloned()
            .unwrap_or_else(|| panic!("{turn_id} has no result"))
    }

    fn messages(store: &State) -> Vec<serde_json::Value> {
        let uid = store.key("codex:thread-1");
        store
            .messages_after(uid, 0, 64)
            .messages
            .iter()
            .map(|message| serde_json::to_value(message).unwrap_or_default())
            .collect()
    }

    fn state(store: &State) -> Option<SessionState> {
        store
            .get_session("codex:thread-1")
            .map(|session| session.state)
    }

    #[test]
    fn item_notifications_become_ordered_messages() {
        let (mut store, mut items) = busy_store();
        for (method, item) in [
            (
                "item/started",
                json!({"type": "commandExecution", "id": "i1", "command": "cargo test"}),
            ),
            (
                "item/completed",
                json!({"type": "commandExecution", "id": "i1", "command": "cargo test",
                       "status": "completed", "exitCode": 0, "aggregatedOutput": "42 passed\n"}),
            ),
            (
                "item/completed",
                json!({"type": "reasoning", "id": "i2", "summary": []}),
            ),
            (
                "item/completed",
                json!({"type": "agentMessage", "id": "i3", "text": "Found one race."}),
            ),
        ] {
            apply(
                &mut store,
                &mut items,
                &json!({"method": method, "params": {"threadId": "thread-1", "item": item}}),
            )
            .unwrap_or_else(|error| panic!("failed to apply item: {error}"));
        }
        let messages = messages(&store);
        assert_eq!(messages.len(), 3, "reasoning is not a message");
        assert_eq!(messages[0]["kind"], "tool_call");
        assert_eq!(messages[0]["tool"], "exec");
        assert_eq!(messages[0]["summary"], "cargo test");
        assert_eq!(messages[1]["kind"], "tool_result");
        assert_eq!(messages[1]["ok"], true);
        assert_eq!(messages[1]["summary"], "42 passed");
        assert_eq!(messages[2]["kind"], "assistant");
        assert_eq!(messages[2]["execution_seq"], 1);
    }

    #[test]
    fn an_approval_request_blocks_the_session_until_the_provider_resolves_it() {
        let (store, mut items) = busy_store();
        let hub = serve((store, CodexTurns::default()));
        assert!(server_request(
            &hub,
            &json!({
                "method": "dlgt/server/request",
                "params": {
                    "method": "item/commandExecution/requestApproval",
                    "id": 7,
                    "params": {"threadId": "thread-1", "turnId": "provider-turn", "itemId": "i1",
                               "command": "touch outside/probe.txt", "cwd": "/work",
                               "reason": "writes outside the workspace"},
                },
            }),
        ));
        let (uid, _) = runtime(&hub);
        let pending = hub.with(|store| store.open_requests(uid));
        assert_eq!(pending.len(), 1);
        let public = pending[0].public();
        assert_eq!(public["id"], "r1");
        assert_eq!(public["kind"], "approval");
        assert_eq!(public["tool"], "exec");
        assert_eq!(public["summary"], "touch outside/probe.txt");
        assert_eq!(public["cwd"], "/work");
        assert_eq!(public["reason"], "writes outside the workspace");
        assert_eq!(hub.with(|store| state(store)), Some(SessionState::Blocked));

        hub.with(|store| {
            apply(
                store,
                &mut items,
                &json!({"method": "serverRequest/resolved",
                        "params": {"threadId": "thread-1", "requestId": 7}}),
            )
        })
        .unwrap_or_else(|error| panic!("failed to apply resolution: {error}"));
        assert!(hub.with(|store| store.open_requests(uid)).is_empty());
        assert_eq!(
            hub.with(|store| state(store)),
            Some(SessionState::Busy),
            "a withdrawn Request unblocks the Session without an answer"
        );
    }

    #[test]
    fn idle_canceling_and_stale_codex_requests_are_refused() {
        let request = approval_request();
        assert!(!server_request(
            &serve((ready_store("codex"), CodexTurns::default())),
            &request
        ));

        let busy = serve(busy_store());
        let mut stale = request.clone();
        stale["params"]["params"]["turnId"] = json!("other-turn");
        assert!(!server_request(&busy, &stale));
        assert!(busy.with(|store| store.cancel_turn(store.exec("turn_1"))));
        assert!(!server_request(&busy, &request));
    }

    #[test]
    fn an_approval_names_the_files_its_item_started_with() {
        let hub = serve(busy_store());
        let (key, generation) = runtime(&hub);
        let started = json!({"method": "item/started", "params": {
            "threadId": "thread-1", "turnId": "provider-turn",
            "item": {"type": "fileChange", "id": "i4",
                     "changes": [{"path": "src/a.rs"}, {"path": "src/b.rs"}]}}});
        hub.with(|store| {
            store.with_projection(
                generation,
                ProviderProjection::as_codex_mut,
                |store, turns| {
                    apply_notification(store, generation, turns, Report::as_sent(started))
                },
            )
        })
        .transpose()
        .unwrap_or_else(|error| panic!("failed to apply item: {error}"));

        assert!(server_request(
            &hub,
            &json!({"method": "dlgt/server/request", "params": {
                "method": "item/fileChange/requestApproval", "id": 9,
                "params": {"threadId": "thread-1", "turnId": "provider-turn", "itemId": "i4"}}}),
        ));
        let public = hub.with(|store| store.open_requests(key))[0].public();
        assert_eq!(public["tool"], "apply_patch");
        assert_eq!(public["summary"], "src/a.rs src/b.rs");
    }

    #[test]
    fn a_started_commands_text_is_kept_as_it_came_never_copied() {
        let (mut store, mut turns) = busy_store();
        let command = "x".repeat(2 * 1024 * 1024);
        let sent = command.as_ptr();
        let mut started = json!({"method": "item/started", "params": {
            "threadId": "thread-1", "turnId": "provider-turn",
            "item": {"type": "commandExecution", "id": "cmd-1"}}});
        started["params"]["item"]["command"] = serde_json::Value::String(command);
        let lease = store.lease(store.key("codex:thread-1"));
        apply_notification(&mut store, lease, &mut turns, Report::as_sent(started))
            .unwrap_or_else(|error| panic!("failed to apply the item: {error}"));

        let execution = store
            .active_execution(lease)
            .unwrap_or_else(|| panic!("turn_1 is not running"));
        let approval = json!({"params": {"itemId": "cmd-1"}});
        let kept = turns
            .item_of(execution, &approval)
            .map(|summary| summary.as_ptr());
        assert_eq!(kept, Some(sent), "the command was copied");
    }

    #[test]
    fn a_server_request_is_measured_outside_the_hub() {
        let hub = serve(busy_store());
        let (key, generation) = runtime(&hub);
        let mut measured_outside = None;
        let opened = open_measured_server_request(&hub, generation, &approval_request(), |draft| {
            measured_outside = Some(hub.is_free());
            draft.fits_minimum_request_budget()
        });
        assert!(opened);
        assert_eq!(
            measured_outside,
            Some(true),
            "the draft was measured inside the Hub"
        );
        assert_eq!(hub.with(|store| store.open_requests(key)).len(), 1);
    }

    #[test]
    fn a_request_whose_execution_ended_while_it_was_measured_is_refused() {
        let hub = serve(busy_store());
        let (key, generation) = runtime(&hub);
        let opened = open_measured_server_request(&hub, generation, &approval_request(), |draft| {
            let replaced = hub.with(|store| {
                store
                    .complete_turn_if_matching(
                        store.exec("turn_1"),
                        Some("provider-turn"),
                        None,
                        false,
                    )
                    .unwrap_or(false)
                    && store.insert_turn("turn_2", key).is_ok()
                    && store.mark_turn_started(store.exec("turn_2"), Some("provider-turn-2"))
            });
            assert!(replaced, "the next execution did not start");
            draft.fits_minimum_request_budget()
        });
        assert!(
            !opened,
            "dlgt took a Request for an execution that had ended"
        );
        assert!(hub.with(|store| store.open_requests(key)).is_empty());
        assert_eq!(hub.with(|store| state(store)), Some(SessionState::Busy));
    }

    #[test]
    fn a_request_whose_runtime_was_replaced_while_it_was_measured_is_refused() {
        let hub = serve(busy_store());
        let (key, generation) = runtime(&hub);
        let opened = open_measured_server_request(&hub, generation, &approval_request(), |draft| {
            let replaced = hub.with(|store| {
                let restarting = store
                    .complete_turn_if_matching(
                        store.exec("turn_1"),
                        Some("provider-turn"),
                        None,
                        false,
                    )
                    .unwrap_or(false)
                    && store
                        .begin_session_restart(generation, "codex:thread-1")
                        .unwrap_or(false);
                if !restarting {
                    return false;
                }
                store.exited(generation, "replaced");
                store.start_restarted_session(generation).is_some()
                    && store.set_session_running(key)
                    && store.set_session_state(key, SessionState::Idle)
                    && store.insert_turn("turn_2", key).is_ok()
                    && store.mark_turn_started(store.exec("turn_2"), Some("provider-turn"))
            });
            assert!(
                replaced,
                "the replacement runtime did not start an execution"
            );
            draft.fits_minimum_request_budget()
        });
        assert!(
            !opened,
            "dlgt took a Request for a runtime that was replaced"
        );
        assert!(hub.with(|store| store.open_requests(key)).is_empty());
    }

    #[test]
    fn a_user_input_request_is_a_question_with_choices() {
        let hub = serve(busy_store());
        assert!(server_request(
            &hub,
            &json!({
                "method": "dlgt/server/request",
                "params": {
                    "method": "item/tool/requestUserInput",
                    "id": "q-1",
                    "params": {"threadId": "thread-1", "turnId": "provider-turn", "itemId": "i9",
                               "isBlocking": true,
                               "questions": [{"id": "color", "header": "Color",
                                              "question": "Red or blue?",
                                              "options": [{"label": "Red", "description": ""},
                                                          {"label": "Blue", "description": ""}]}]},
                },
            }),
        ));
        let (uid, _) = runtime(&hub);
        let public = hub.with(|store| store.open_requests(uid))[0].public();
        assert_eq!(public["kind"], "question");
        assert_eq!(public["summary"], "Red or blue?");
        assert_eq!(public["tool"], "request_user_input");
        assert_eq!(
            public["choices"],
            json!([
                {"index": 1, "label": "Red"},
                {"index": 2, "label": "Blue"},
            ])
        );
    }

    #[test]
    fn mcp_elicitation_publishes_the_providers_schema_unchanged() {
        let hub = serve(busy_store());
        assert!(server_request(
            &hub,
            &json!({
                "method": "dlgt/server/request",
                "params": {
                    "method": "mcpServer/elicitation/request",
                    "id": "form-1",
                    "params": {
                        "threadId": "thread-1", "turnId": "provider-turn",
                        "mode": "form", "serverName": "profile", "message": "Create profile",
                        "requestedSchema": {
                            "type": "object", "required": ["name", "color"],
                            "properties": {
                                "name": {"type": "string", "maxLength": 40},
                                "color": {"type": "string", "enum": ["red", "blue"]}
                            }
                        }
                    }
                }
            }),
        ));
        let (uid, _) = runtime(&hub);
        let public = hub.with(|store| store.open_requests(uid))[0].public();
        assert_eq!(
            public["schema"],
            json!({
                "type": "object", "required": ["name", "color"],
                "properties": {
                    "name": {"type": "string", "maxLength": 40},
                    "color": {"type": "string", "enum": ["red", "blue"]}
                }
            })
        );
    }

    #[test]
    fn an_unpublishable_form_is_declined_with_a_notice_instead_of_changed_schema() {
        let hub = serve(busy_store());
        let field_name = "required_field_".to_owned() + &"x".repeat(300_000);
        let mut properties = serde_json::Map::new();
        properties.insert(field_name.clone(), json!({"type": "string"}));
        let notification = json!({
            "method": "dlgt/server/request",
            "params": {
                "method": "mcpServer/elicitation/request",
                "id": "too-large-form",
                "params": {
                    "threadId": "thread-1", "turnId": "provider-turn",
                    "mode": "form", "serverName": "profile", "message": "Create profile",
                    "requestedSchema": {
                        "type": "object", "required": [field_name], "properties": properties
                    }
                }
            }
        });

        let accepted = server_request(&hub, &notification);
        let (uid, _) = runtime(&hub);

        assert!(!accepted, "provider was told dlgt accepted a changed form");
        assert!(hub.with(|store| store.open_requests(uid)).is_empty());
        assert!(hub.with(|store| messages(store)).iter().any(|message| {
            message["kind"] == "notice" && message.to_string().contains("form")
        }));
    }

    #[test]
    fn an_auto_review_is_the_providers_decision_and_a_denial_is_counted() {
        let (mut store, mut items) = busy_store();
        for (status, risk) in [("approved", "low"), ("denied", "high")] {
            apply(
                &mut store,
                &mut items,
                &json!({
                    "method": "item/autoApprovalReview/completed",
                    "params": {
                        "threadId": "thread-1", "turnId": "provider-turn", "reviewId": "rv",
                        "review": {"status": status, "riskLevel": risk, "rationale": "because"},
                        "action": {"type": "command", "command": "sudo -n true",
                                   "cwd": "/work", "source": "shell"},
                    },
                }),
            )
            .unwrap_or_else(|error| panic!("failed to apply review: {error}"));
        }
        let messages = messages(&store);
        assert_eq!(messages[0]["kind"], "approval");
        assert_eq!(messages[0]["decision"], "approved");
        assert_eq!(messages[0]["by"], "provider_reviewer");
        assert_eq!(messages[0]["risk"], "low");
        assert_eq!(messages[0]["summary"], "sudo -n true");
        assert_eq!(messages[1]["decision"], "denied");
        assert_eq!(
            store.get_turn("turn_1").map(ExecView::denied_requests),
            Some(1)
        );
        assert_eq!(
            state(&store),
            Some(SessionState::Busy),
            "a provider review never blocks the Session"
        );
    }

    #[test]
    fn notifications_from_another_turn_never_bind_to_or_land_in_the_active_execution() {
        let (mut store, mut items) = busy_store();
        apply(
            &mut store,
            &mut items,
            &json!({
                "method": "turn/started",
                "params": {"threadId": "thread-1", "turn": {"id": "WRONG-TURN", "items": []}},
            }),
        )
        .unwrap_or_else(|error| panic!("failed to apply start: {error}"));
        assert_eq!(
            store
                .get_turn("turn_1")
                .and_then(ExecView::provider_turn_id),
            Some("provider-turn")
        );
        apply(
            &mut store,
            &mut items,
            &json!({
                "method": "item/autoApprovalReview/completed",
                "params": {
                    "threadId": "thread-1", "turnId": "WRONG-TURN", "reviewId": "rv",
                    "review": {"status": "denied", "riskLevel": "high", "rationale": "x"},
                    "action": {"type": "command", "command": "rm -rf /"},
                },
            }),
        )
        .unwrap_or_else(|error| panic!("failed to apply review: {error}"));
        assert_eq!(
            store.get_turn("turn_1").map(ExecView::denied_requests),
            Some(0)
        );
        assert!(messages(&store).is_empty(), "{:?}", messages(&store));
    }

    #[test]
    fn a_new_process_reusing_a_turn_id_reports_to_its_own_execution() {
        let (mut store, mut first) = busy_store();
        let key = store.key("codex:thread-1");
        apply_all(
            &mut store,
            &mut first,
            &[
                answered("provider-turn", "first answer"),
                completed("provider-turn", "first answer"),
            ],
        );
        // A restart or a resume starts a new process, which numbers its turns
        // from the start again.
        let replaced = store.lease(key);
        assert!(
            store
                .begin_session_restart(replaced, "codex:thread-1")
                .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
        );
        store.exited(replaced, "replaced");
        assert!(store.start_restarted_session(replaced).is_some());
        assert!(store.set_session_running(key));
        assert!(store.set_session_state(key, SessionState::Idle));
        let second = store
            .insert_turn("turn_2", key)
            .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
        let mut turns = CodexTurns::default();
        bind_turn(&mut store, &mut turns, second, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_2: {error}"));

        apply_all(
            &mut store,
            &mut turns,
            &[
                answered("provider-turn", "second answer"),
                denied("provider-turn"),
                completed("provider-turn", "second answer"),
            ],
        );

        assert_eq!(
            owners(&store),
            [
                ("assistant".to_owned(), Some(1)),
                ("assistant".to_owned(), Some(2)),
                ("approval".to_owned(), Some(2)),
            ]
        );
        assert_eq!(result_of(&store, "turn_1").denied_requests(), 0);
        let result = result_of(&store, "turn_2");
        assert_eq!(result.denied_requests(), 1);
        assert_eq!(result.final_message(), Some("second answer"));
    }

    #[test]
    fn a_completion_of_another_turn_before_the_start_response_never_ends_the_execution() {
        let (mut store, mut turns) = busy_store();
        let key = store.key("codex:thread-1");
        apply_all(
            &mut store,
            &mut turns,
            &[completed("provider-turn", "first answer")],
        );
        let second = store
            .insert_turn("turn_2", key)
            .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));

        apply_all(
            &mut store,
            &mut turns,
            &[completed("WRONG-TURN", "WRONG-RESULT")],
        );
        assert_eq!(
            store.get_turn("turn_2").map(ExecView::state),
            Some(TurnState::Submitted),
            "another turn's completion ended the execution waiting for its own"
        );
        bind_turn(&mut store, &mut turns, second, "provider-turn-2")
            .unwrap_or_else(|error| panic!("failed to bind turn_2: {error}"));
        apply_all(
            &mut store,
            &mut turns,
            &[completed("provider-turn-2", "second answer")],
        );

        let result = result_of(&store, "turn_2");
        assert_eq!(
            (result.status(), result.final_message()),
            (TurnState::Completed, Some("second answer"))
        );
        assert_eq!(store.latest_execution_seq(key), Some(2));
        assert_eq!(state(&store), Some(SessionState::Idle));
        assert!(
            store
                .read_events(Some(key), 0)
                .iter()
                .any(|event| event.kind == "provider.completion_unmatched")
        );
    }

    #[test]
    fn a_turn_reported_before_its_start_response_settles_once_the_response_binds_it() {
        let mut store = ready_store("codex");
        let key = store.key("codex:thread-1");
        let execution = store
            .insert_turn("turn_1", key)
            .unwrap_or_else(|error| panic!("failed to submit turn_1: {error}"));
        let mut turns = CodexTurns::default();
        apply_all(
            &mut store,
            &mut turns,
            &[
                started("provider-turn"),
                answered("provider-turn", "early answer"),
                completed("provider-turn", "early answer"),
            ],
        );
        assert_eq!(
            store.get_turn("turn_1").map(ExecView::state),
            Some(TurnState::Submitted)
        );

        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_1: {error}"));

        let result = result_of(&store, "turn_1");
        assert_eq!(
            (result.status(), result.final_message()),
            (TurnState::Completed, Some("early answer"))
        );
        assert_eq!(owners(&store), [("assistant".to_owned(), Some(1))]);
        assert_eq!(state(&store), Some(SessionState::Idle));
    }

    #[test]
    fn a_held_report_of_another_turn_never_reaches_or_becomes_an_execution() {
        let mut store = ready_store("codex");
        let key = store.key("codex:thread-1");
        let execution = store
            .insert_turn("turn_1", key)
            .unwrap_or_else(|error| panic!("failed to submit turn_1: {error}"));
        let mut turns = CodexTurns::default();
        apply_all(
            &mut store,
            &mut turns,
            &[
                started("provider-turn"),
                answered("provider-turn", "early answer"),
                completed("provider-turn", "early answer"),
                started("WRONG-TURN"),
                answered("WRONG-TURN", "WRONG"),
                error("WRONG-TURN", false, "WRONG"),
                error("WRONG-TURN", true, "WRONG"),
                completed("WRONG-TURN", "WRONG"),
            ],
        );

        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_1: {error}"));

        assert_eq!(
            store.latest_execution_seq(key),
            Some(1),
            "another turn's held report started an execution"
        );
        let result = result_of(&store, "turn_1");
        assert_eq!(
            (result.status(), result.final_message()),
            (TurnState::Completed, Some("early answer"))
        );
        assert_eq!(owners(&store), [("assistant".to_owned(), Some(1))]);
        assert!(
            !serde_json::to_string(&messages(&store))
                .unwrap_or_default()
                .contains("WRONG")
        );
        assert_eq!(state(&store), Some(SessionState::Idle));
        let kinds = event_kinds(&store);
        for kind in [
            "provider.turn_started_unmatched",
            "provider.error_unmatched",
            "provider.completion_unmatched",
        ] {
            assert!(kinds.iter().any(|seen| seen == kind), "{kind}: {kinds:?}");
        }
        assert!(!kinds.iter().any(|kind| kind == "provider.error.retrying"));
    }

    #[test]
    fn an_error_reaches_only_the_execution_its_turn_is_bound_to() {
        let (mut store, mut turns) = busy_store();
        let key = store.key("codex:thread-1");
        apply_all(
            &mut store,
            &mut turns,
            &[
                error("WRONG-TURN", false, "WRONG"),
                error("WRONG-TURN", true, "WRONG"),
                completed("provider-turn", "first answer"),
            ],
        );
        assert!(messages(&store).is_empty(), "{:?}", messages(&store));
        let kinds = event_kinds(&store);
        assert!(kinds.iter().any(|kind| kind == "provider.error_unmatched"));
        assert!(!kinds.iter().any(|kind| kind == "provider.error.retrying"));

        let second = store
            .insert_turn("turn_2", key)
            .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
        bind_turn(&mut store, &mut turns, second, "provider-turn-2")
            .unwrap_or_else(|error| panic!("failed to bind turn_2: {error}"));
        apply_all(
            &mut store,
            &mut turns,
            &[
                // The first execution's turn reports an error late.
                error("provider-turn", false, "late"),
                error("provider-turn-2", false, "current"),
            ],
        );
        let notices = messages(&store)
            .iter()
            .map(|message| {
                (
                    message["text"].as_str().unwrap_or_default().to_owned(),
                    message["execution_seq"].as_i64(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            notices,
            [
                ("late".to_owned(), Some(1)),
                ("current".to_owned(), Some(2))
            ]
        );
    }

    /// The text of every message, oldest first.
    fn said(store: &State) -> Vec<String> {
        store
            .messages_after(store.key("codex:thread-1"), 0, usize::MAX)
            .messages
            .iter()
            .map(|message| {
                serde_json::to_value(message).unwrap_or_default()["text"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
            })
            .collect()
    }

    fn dropped_reports(store: &State) -> usize {
        event_kinds(store)
            .iter()
            .filter(|kind| *kind == "provider.held_reports_dropped")
            .count()
    }

    /// A Session whose new execution waits for its `turn/start` response.
    fn awaiting_start() -> (State, CodexTurns, crate::state::ExecLease) {
        let mut store = ready_store("codex");
        let execution = store
            .insert_turn("turn_1", store.key("codex:thread-1"))
            .unwrap_or_else(|error| panic!("failed to submit turn_1: {error}"));
        (store, CodexTurns::default(), execution)
    }

    #[test]
    fn held_reports_past_the_count_bound_drop_the_oldest_but_never_the_turns_end() {
        let (mut store, mut turns, execution) = awaiting_start();
        let extra = 5;
        let mut reports = vec![started("provider-turn")];
        reports.extend(
            (0..HELD_REPORT_LIMIT + extra)
                .map(|index| answered("provider-turn", &format!("item {index}"))),
        );
        reports.push(completed("provider-turn", "final answer"));
        apply_all(&mut store, &mut turns, &reports);
        assert_eq!(turns.held.reports.len(), HELD_REPORT_LIMIT);
        assert_eq!(dropped_reports(&store), 1);

        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_1: {error}"));

        let result = result_of(&store, "turn_1");
        assert_eq!(
            (result.status(), result.final_message()),
            (TurnState::Completed, Some("final answer"))
        );
        // The start and the oldest items went first.
        let said = said(&store);
        assert_eq!(said.len(), HELD_REPORT_LIMIT - 1);
        assert_eq!(said.first(), Some(&format!("item {}", extra + 1)));
        assert_eq!(
            said.last(),
            Some(&format!("item {}", HELD_REPORT_LIMIT + extra - 1))
        );
    }

    #[test]
    fn held_reports_past_the_byte_bound_drop_the_oldest_but_never_the_turns_end() {
        let (mut store, mut turns, execution) = awaiting_start();
        // The items of the report that ends the turn alone pass the bound.
        let mut ended = completed("provider-turn", "final answer");
        if let Some(items) = ended
            .pointer_mut("/params/turn/items")
            .and_then(serde_json::Value::as_array_mut)
        {
            items.insert(
                0,
                json!({"type": "commandExecution", "id": "cmd-1",
                       "aggregatedOutput": "y".repeat(HELD_REPORT_BYTES)}),
            );
        }
        let large = "x".repeat(HELD_REPORT_BYTES / 4);
        let mut reports = vec![started("provider-turn"), ended];
        reports.extend((0..6).map(|_| answered("WRONG-TURN", &large)));
        apply_all(&mut store, &mut turns, &reports);
        assert!(
            turns.held.bytes <= HELD_REPORT_BYTES,
            "{}",
            turns.held.bytes
        );
        assert_eq!(
            turns.held.reports.len(),
            4,
            "the end and three newest items"
        );
        assert_eq!(dropped_reports(&store), 1);

        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_1: {error}"));

        let result = result_of(&store, "turn_1");
        assert_eq!(
            (result.status(), result.final_message()),
            (TurnState::Completed, Some("final answer"))
        );
        assert!(
            said(&store).is_empty(),
            "another turn's items stay unmatched"
        );
    }

    /// Apply `message` and say whether dlgt kept it.
    fn kept(store: &mut State, turns: &mut CodexTurns, message: &serde_json::Value) -> bool {
        apply(store, turns, message)
            .unwrap_or_else(|error| panic!("failed to apply {message}: {error}"))
    }

    #[test]
    fn a_held_turns_end_outlasts_the_ends_of_other_turns_past_the_count_bound() {
        let (mut store, mut turns, execution) = awaiting_start();
        let own = [
            started("provider-turn"),
            completed("provider-turn", "final answer"),
        ];
        apply_all(&mut store, &mut turns, &own);
        let others = (0..HELD_REPORT_LIMIT)
            .map(|index| {
                kept(
                    &mut store,
                    &mut turns,
                    &completed(&format!("other-{index}"), "b"),
                )
            })
            .collect::<Vec<_>>();
        assert!(others[..HELD_REPORT_LIMIT - 1].iter().all(|&kept| kept));
        assert!(
            !others[HELD_REPORT_LIMIT - 1],
            "no room is left for one more turn's end"
        );

        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_1: {error}"));

        let result = result_of(&store, "turn_1");
        assert_eq!(
            (result.status(), result.final_message()),
            (TurnState::Completed, Some("final answer"))
        );
    }

    #[test]
    fn a_held_turns_end_outlasts_the_ends_of_other_turns_past_the_byte_bound() {
        let (mut store, mut turns, execution) = awaiting_start();
        let own = [
            started("provider-turn"),
            completed("provider-turn", "final answer"),
        ];
        apply_all(&mut store, &mut turns, &own);
        let large = "y".repeat(900 * 1024);
        let others = (0..5)
            .map(|index| {
                kept(
                    &mut store,
                    &mut turns,
                    &completed(&format!("other-{index}"), &large),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(others, [true, true, true, true, false]);
        assert!(turns.held.bytes <= HELD_REPORT_BYTES);

        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_1: {error}"));

        let result = result_of(&store, "turn_1");
        assert_eq!(
            (result.status(), result.final_message()),
            (TurnState::Completed, Some("final answer"))
        );
    }

    #[test]
    fn a_turns_end_too_large_to_hold_is_refused_and_a_later_copy_ends_the_turn() {
        let (mut store, mut turns, execution) = awaiting_start();
        let text = "x".repeat(HELD_REPORT_BYTES);
        apply_all(&mut store, &mut turns, &[started("provider-turn")]);
        assert!(
            !kept(&mut store, &mut turns, &completed("provider-turn", &text)),
            "the end alone passes the bound"
        );
        assert_eq!(dropped_reports(&store), 1);

        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_1: {error}"));
        assert_eq!(
            store.execution_of(execution).map(ExecView::state),
            Some(TurnState::Running)
        );

        // The copy Codex sends again, or the one its thread's record yields.
        assert!(kept(
            &mut store,
            &mut turns,
            &completed("provider-turn", &text)
        ));
        let result = result_of(&store, "turn_1");
        assert_eq!(
            (result.status(), result.final_message().map(str::len)),
            (TurnState::Completed, Some(text.len()))
        );
    }

    #[test]
    fn a_report_is_budgeted_by_the_json_line_it_takes_escapes_included() {
        // Each newline takes two bytes as JSON.
        let text = "\n".repeat(HELD_REPORT_BYTES * 3 / 4);
        let item = answered("provider-turn", &text);
        let line_len = serde_json::to_vec(&item).map_or(0, |line| line.len());
        assert!(line_len > HELD_REPORT_BYTES);
        assert_eq!(Report::new(item.clone(), line_len).bytes, line_len);

        let ended = Report::new(completed("provider-turn", &text), usize::MAX);
        let compact_len = serde_json::to_vec(&ended.message).map_or(0, |line| line.len());
        assert_eq!(ended.bytes, compact_len, "a turn's end is measured as held");
        assert!(ended.bytes > 2 * text.len());

        let (mut store, mut turns, _) = awaiting_start();
        apply_all(&mut store, &mut turns, &[item]);
        assert!(turns.held.reports.is_empty(), "the report passes the bound");
        assert_eq!(turns.held.bytes, 0);
        assert_eq!(dropped_reports(&store), 1);
    }

    #[test]
    fn a_held_turns_final_message_reaches_its_result_without_a_copy() {
        let (mut store, mut turns, execution) = awaiting_start();
        let text = "final ".repeat(64 * 1024);
        let mut ended = completed("provider-turn", "");
        ended["params"]["turn"]["items"][0]["text"] = serde_json::Value::String(text);
        let written = ended
            .pointer("/params/turn/items/0/text")
            .and_then(serde_json::Value::as_str)
            .map(str::as_ptr);
        let lease = store.lease(store.key("codex:thread-1"));
        let line_len = serde_json::to_vec(&ended).map_or(0, |line| line.len());
        apply_notification(&mut store, lease, &mut turns, Report::new(ended, line_len))
            .unwrap_or_else(|error| panic!("failed to hold the turn's end: {error}"));
        assert_eq!(turns.held.reports.len(), 1);

        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_1: {error}"));

        let result = result_of(&store, "turn_1");
        assert_eq!(result.final_message().map(str::as_ptr), written);
    }

    #[test]
    fn a_held_report_that_ends_a_malformed_turn_is_held_as_it_came() {
        let (mut store, mut turns, execution) = awaiting_start();
        let malformed = json!({"method": "turn/completed",
                               "params": {"threadId": "thread-1", "turn": "provider-turn"}});
        turns.held.hold(Report::as_sent(malformed.clone()));
        assert_eq!(turns.held.reports[0].message, malformed);
        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_1: {error}"));
        assert!(turns.held.reports.is_empty());
    }

    #[test]
    fn held_reports_leave_with_the_response_that_binds_their_turn() {
        let (mut store, mut turns, first) = awaiting_start();
        let key = store.key("codex:thread-1");
        let overflow = |turn: &str| {
            (0..=HELD_REPORT_LIMIT)
                .map(|index| answered(turn, &format!("item {index}")))
                .collect::<Vec<_>>()
        };
        apply_all(&mut store, &mut turns, &overflow("provider-turn"));
        apply_all(
            &mut store,
            &mut turns,
            &[completed("provider-turn", "first answer")],
        );
        bind_turn(&mut store, &mut turns, first, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind turn_1: {error}"));
        assert!(turns.held.reports.is_empty());
        assert_eq!(turns.held.bytes, 0);

        // The next execution's dropped reports are reported again.
        let second = store
            .insert_turn("turn_2", key)
            .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
        apply_all(&mut store, &mut turns, &overflow("provider-turn-2"));
        assert_eq!(dropped_reports(&store), 2);
        bind_turn(&mut store, &mut turns, second, "provider-turn-2")
            .unwrap_or_else(|error| panic!("failed to bind turn_2: {error}"));
        assert!(turns.held.reports.is_empty());
    }

    #[test]
    fn held_reports_leave_with_the_process_that_sent_them() {
        let (store, turns, _) = awaiting_start();
        let hub = serve((store, turns));
        let (_, generation) = runtime(&hub);
        hub.with(|store| {
            store.with_projection(
                generation,
                crate::providers::ProviderProjection::as_codex_mut,
                |store, turns| {
                    apply(store, turns, &started("provider-turn"))
                        .unwrap_or_else(|error| panic!("failed to hold start: {error}"));
                    assert_eq!(turns.held.reports.len(), 1);
                },
            )
        });

        hub.with(|store| store.exited(generation, "exited"));

        // The runtime took its projection, held reports and all, with it.
        assert!(hub.with(|store| store.projection(generation).is_none()));
    }

    #[test]
    fn a_late_item_of_an_earlier_execution_never_changes_what_an_approval_is_about() {
        let (mut store, mut turns) = busy_store();
        let key = store.key("codex:thread-1");
        apply_all(
            &mut store,
            &mut turns,
            &[
                file_change("provider-turn", "item-1", "stale-old.txt"),
                completed("provider-turn", "first answer"),
            ],
        );
        let second = store
            .insert_turn("turn_2", key)
            .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
        bind_turn(&mut store, &mut turns, second, "provider-turn-2")
            .unwrap_or_else(|error| panic!("failed to bind turn_2: {error}"));
        apply_all(
            &mut store,
            &mut turns,
            &[
                file_change("provider-turn-2", "item-1", "correct-new.txt"),
                // The first execution's item arrives late, under the same ID.
                file_change("provider-turn", "item-1", "stale-old.txt"),
            ],
        );

        let hub = serve((store, turns));
        assert!(server_request(
            &hub,
            &json!({"method": "dlgt/server/request", "params": {
                "method": "item/fileChange/requestApproval", "id": 9,
                "params": {"threadId": "thread-1", "turnId": "provider-turn-2", "itemId": "item-1"}}}),
        ));
        let public = hub.with(|store| store.open_requests(key))[0].public();
        assert_eq!(public["summary"], "correct-new.txt");
        assert_eq!(public["execution_seq"], 2);
    }

    #[test]
    fn a_turn_codex_starts_on_its_own_is_bound_to_the_execution_it_becomes() {
        let mut store = ready_store("codex");
        let key = store.key("codex:thread-1");
        let mut turns = CodexTurns::default();

        apply_all(&mut store, &mut turns, &[started("unsolicited-turn")]);

        let seq = store
            .latest_execution_seq(key)
            .unwrap_or_else(|| panic!("the turn did not become an execution"));
        let execution = store
            .execution(key, seq)
            .unwrap_or_else(|| panic!("execution {seq} missing"));
        assert_eq!(
            (execution.state(), execution.provider_turn_id()),
            (TurnState::Running, Some("unsolicited-turn"))
        );
        apply_all(
            &mut store,
            &mut turns,
            &[completed("unsolicited-turn", "its own answer")],
        );
        let result = store
            .execution(key, seq)
            .and_then(ExecView::result)
            .cloned()
            .unwrap_or_else(|| panic!("execution {seq} has no result"));
        assert_eq!(result.final_message(), Some("its own answer"));
        assert_eq!(state(&store), Some(SessionState::Idle));
    }

    #[test]
    fn a_start_notification_never_binds_a_turn_awaiting_its_start_response() {
        let mut store = ready_store("codex");
        store
            .insert_turn("turn_1", store.key("codex:thread-1"))
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        apply_codex_notification(
            &mut store,
            "codex:thread-1",
            &json!({
                "method": "turn/started",
                "params": {"threadId": "thread-1", "turn": {"id": "WRONG-TURN", "items": []}},
            }),
        )
        .unwrap_or_else(|error| panic!("failed to apply start: {error}"));
        assert_eq!(
            store
                .get_turn("turn_1")
                .and_then(ExecView::provider_turn_id),
            None
        );
    }

    #[test]
    fn codex_retry_error_does_not_finish_before_authoritative_completion() {
        let (mut store, mut turns) = busy_store();
        apply(
            &mut store,
            &mut turns,
            &json!({
                "method": "error",
                "params": {
                    "threadId": "thread-1",
                    "turnId": "provider-turn",
                    "willRetry": true,
                    "error": {"message": "temporary", "codexErrorInfo": "serverOverloaded", "additionalDetails": "secret"},
                },
            }),
        )
        .unwrap_or_else(|error| panic!("failed to apply retry error: {error}"));
        assert_eq!(
            store
                .get_turn("turn_1")
                .unwrap_or_else(|| panic!("turn missing"))
                .state(),
            TurnState::Running
        );
        apply(
            &mut store,
            &mut turns,
            &json!({
                "method": "turn/completed",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "provider-turn",
                        "status": "failed",
                        "items": [],
                        "error": {"message": "bad request", "codexErrorInfo": "badRequest", "additionalDetails": "secret"},
                    },
                },
            }),
        )
        .unwrap_or_else(|error| panic!("failed to finish Codex turn: {error}"));
        let result = store
            .get_turn("turn_1")
            .and_then(ExecView::result)
            .unwrap_or_else(|| panic!("turn result missing"));
        assert_eq!(result.status(), TurnState::Failed);
        let error = result
            .error()
            .unwrap_or_else(|| panic!("turn error missing"));
        assert_eq!(error["code"], "badRequest");
        assert_eq!(error["message"], "bad request");
        assert!(!error.to_string().contains("secret"));
        let uid = store.key("codex:thread-1");
        let events = store.read_events(Some(uid), 0);
        assert!(
            events
                .iter()
                .any(|event| event.kind == "provider.error.retrying")
        );
        assert!(events.iter().any(|event| event.kind == "turn.failed"));
    }

    #[test]
    fn codex_terminal_event_quiesces_without_resurrecting_a_canceled_turn() {
        let (mut store, mut turns) = busy_store();
        assert!(store.cancel_turn(store.exec("turn_1")));

        apply(
            &mut store,
            &mut turns,
            &json!({
                "method": "turn/completed",
                "params": {
                    "threadId": "thread-1",
                    "turn": {
                        "id": "provider-turn",
                        "status": "interrupted",
                        "items": [],
                        "error": null,
                    },
                },
            }),
        )
        .unwrap_or_else(|error| panic!("failed to quiesce canceled turn: {error}"));

        let turn = store
            .get_turn("turn_1")
            .unwrap_or_else(|| panic!("turn missing"));
        assert_eq!(turn.state(), TurnState::Canceled);
        let session = store
            .get_session("codex:thread-1")
            .unwrap_or_else(|| panic!("session missing"));
        assert_eq!(session.state, SessionState::Idle);
        assert!(session.active_turn_id.is_none());
        let uid = store.key("codex:thread-1");
        assert!(
            store
                .read_events(Some(uid), 0)
                .iter()
                .any(|event| event.kind == "provider.quiesced")
        );
    }
}
