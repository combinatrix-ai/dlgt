//! Codex lifecycle: how app-server notifications and server requests become
//! Session state, messages, and Requests.

use std::collections::HashMap;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::messages::{Decider, Decision, MessageBody};
use crate::protocol::{SessionRecord, SessionState, TurnState};
use crate::providers::ProviderProjection;
use crate::providers::claude::{brief, input_summary};
use crate::providers::codex::final_agent_message_text;
use crate::requests::{ProviderRequest, RequestDraft, RequestKind};
use crate::state::{Hub, SessionKey, State};

/// What dlgt remembers about thread items, so a later approval request or
/// completion can say which tool it is about.
#[derive(Debug, Default)]
pub struct CodexItems {
    summaries: HashMap<String, (String, String)>,
}

impl CodexItems {
    /// The message one item notification stands for, if any.
    fn message(&mut self, completed: bool, item: &Value) -> Option<MessageBody> {
        let text = |name: &str| item.get(name).and_then(Value::as_str);
        let id = text("id")?;
        let kind = text("type")?;
        if kind == "agentMessage" {
            return completed
                .then(|| text("text"))
                .flatten()
                .filter(|text| !text.trim().is_empty())
                .map(MessageBody::assistant);
        }
        let (tool, summary) = match kind {
            "commandExecution" => ("exec".to_owned(), text("command")?.to_owned()),
            "fileChange" => (
                "apply_patch".to_owned(),
                item.get("changes")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|change| change.get("path").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join(" "),
            ),
            "mcpToolCall" => (
                format!(
                    "{}.{}",
                    text("server").unwrap_or("mcp"),
                    text("tool").unwrap_or("tool")
                ),
                item.get("arguments").map(input_summary).unwrap_or_default(),
            ),
            "dynamicToolCall" => (
                text("tool").unwrap_or("tool").to_owned(),
                item.get("arguments").map(input_summary).unwrap_or_default(),
            ),
            "webSearch" => (
                "web_search".to_owned(),
                text("query").unwrap_or_default().to_owned(),
            ),
            "collabAgentToolCall" => (
                text("tool").unwrap_or("agent").to_owned(),
                text("prompt").unwrap_or_default().to_owned(),
            ),
            _ => return None,
        };
        if !completed {
            self.summaries
                .insert(id.to_owned(), (tool.clone(), summary.clone()));
            return Some(MessageBody::tool_call(&tool, &summary));
        }
        self.summaries.remove(id);
        let status = text("status").unwrap_or("completed");
        let exit_code = item.get("exitCode").and_then(Value::as_i64);
        let ok = !matches!(status, "failed" | "declined")
            && exit_code.is_none_or(|code| code == 0)
            && item.get("error").is_none_or(Value::is_null)
            && item.get("success").and_then(Value::as_bool) != Some(false);
        let output = brief(text("aggregatedOutput").unwrap_or_default());
        let outcome = if !output.is_empty() {
            output
        } else if let Some(code) = exit_code {
            format!("exit {code}")
        } else {
            status.to_owned()
        };
        Some(MessageBody::tool_result(&tool, ok, &outcome))
    }

    /// What dlgt remembers about the thread item a server request is about.
    fn item_of(&self, request: &Value) -> Option<(String, String)> {
        let id = request.pointer("/params/itemId").and_then(Value::as_str)?;
        self.summaries.get(id).cloned()
    }

    /// The Request one server request stands for. `item` is what dlgt
    /// remembers about the thread item it is about: drafting reads nothing
    /// else of the projection, so it can run outside the Hub.
    #[allow(clippy::too_many_lines)]
    fn request(
        session_cwd: &str,
        item: Option<&(String, String)>,
        request: &Value,
    ) -> Option<RequestDraft> {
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
                    .map(str::to_owned)
                    .or_else(|| item.map(|(_, summary)| summary.clone()))
                    .unwrap_or_default();
                approval(
                    ProviderRequest::CodexCommand,
                    "exec",
                    command.clone(),
                    json!({"command": command}),
                )
            }
            "item/fileChange/requestApproval" => {
                let files = item.map(|(_, summary)| summary.clone()).unwrap_or_default();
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

fn notice(state: &mut State, key: SessionKey, text: Option<&Value>) {
    if let Some(text) = text.and_then(Value::as_str).filter(|text| !text.is_empty()) {
        state.append_message(key, MessageBody::notice(text));
    }
}

/// Apply one Codex app-server notification to the Session.
#[allow(clippy::too_many_lines)]
pub fn apply_notification(
    state: &mut State,
    key: SessionKey,
    items: &mut CodexItems,
    message: &Value,
) -> Result<()> {
    let method = message
        .get("method")
        .and_then(Value::as_str)
        .context("Codex notification has no method")?;
    let params = message.get("params").unwrap_or(&Value::Null);
    let session = state
        .session(key)
        .context("session disappeared while handling Codex notification")?;
    state.touch_provider(key);
    match method {
        "thread/started" => {
            let _thread_id = params
                .pointer("/thread/id")
                .and_then(Value::as_str)
                .context("Codex thread/started had no thread id")?;
            state.record_event(Some(key), None, "provider.thread_started");
        }
        "turn/started" => {
            if !codex_thread_matches(&session, params)? {
                return Ok(());
            }
            let provider_turn_id = params
                .pointer("/turn/id")
                .and_then(Value::as_str)
                .context("Codex turn/started had no turn id")?;
            let current = state
                .session(key)
                .context("session disappeared while starting Codex turn")?;
            if let Some(turn_id) = current.active_turn_id {
                // An execution dlgt submitted takes its provider turn ID from
                // the turn/start response only. A notification naming another
                // turn must not bind to it.
                let bound = state
                    .get_turn(&turn_id)
                    .and_then(|turn| turn.provider_turn_id.as_deref());
                if bound == Some(provider_turn_id) {
                    state.mark_turn_started(&turn_id, None);
                } else {
                    state.record_event(
                        Some(key),
                        Some(&turn_id),
                        "provider.turn_started_unmatched",
                    );
                }
                return Ok(());
            }
            let turn_id = {
                // Codex started a turn dlgt did not submit: it becomes a new
                // execution so its result stays observable.
                let turn_id = format!("turn_{}", Uuid::new_v4().simple());
                let prompt = codex_turn_prompt(params);
                let generation = state
                    .runtime_generation(key)
                    .context("session disappeared while starting Codex turn")?;
                state.submit_turn(&turn_id, key, generation, &prompt, true)?;
                turn_id
            };
            state.mark_turn_started(&turn_id, Some(provider_turn_id));
        }
        "error" => {
            if !codex_thread_matches(&session, params)? {
                return Ok(());
            }
            let provider_turn_id = params.get("turnId").and_then(Value::as_str);
            let turn_id = local_turn_for_provider(state, key, provider_turn_id)?;
            let will_retry = params
                .get("willRetry")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if will_retry {
                let attempt = params.get("attempt").and_then(Value::as_u64).unwrap_or(1);
                state.record_provider_retry_event(Some(key), turn_id.as_deref(), attempt);
            } else {
                state.record_event(Some(key), turn_id.as_deref(), "provider.error");
                notice(state, key, params.pointer("/error/message"));
            }
        }
        "turn/completed" => {
            if !codex_thread_matches(&session, params)? {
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
            let Some(turn_id) = local_turn_for_provider(state, key, Some(provider_turn_id))? else {
                state.record_event(Some(key), None, "provider.completion_unmatched");
                return Ok(());
            };
            let final_message = codex_final_message(params);
            let error = (turn_state != TurnState::Completed)
                .then(|| sanitize_codex_error(params.pointer("/turn/error")));
            let completed = state.finish_turn_if_matching(
                &turn_id,
                Some(provider_turn_id),
                turn_state,
                final_message.as_deref(),
                error.as_ref(),
            )?;
            // The lifecycle records the result event; a report that matched
            // no execution is recorded here, as a diagnostic.
            let settled = completed
                || state.settle_canceled_turn(&turn_id, Some(provider_turn_id))?
                || state
                    .get_turn(&turn_id)
                    .is_some_and(|turn| turn.state == TurnState::Canceled);
            if !settled {
                state.record_event(Some(key), Some(&turn_id), "provider.completion_unmatched");
            }
        }
        "item/started" | "item/completed" => {
            if codex_thread_matches(&session, params)?
                && let Some(item) = params.get("item")
                && let Some(body) = items.message(method == "item/completed", item)
            {
                match owning_execution(state, key, params) {
                    Owner::Session => {
                        state.append_message(key, body);
                    }
                    Owner::Execution(seq) => {
                        state.append_execution_message(key, Some(seq), body);
                    }
                    Owner::Unbound => {}
                }
            }
        }
        "item/autoApprovalReview/completed" => {
            if !codex_thread_matches(&session, params)? {
                return Ok(());
            }
            let decision = match params.pointer("/review/status").and_then(Value::as_str) {
                Some("approved") => Decision::Approved,
                Some("denied") => Decision::Denied,
                Some("timedOut") => Decision::TimedOut,
                Some("aborted") => Decision::Aborted,
                _ => return Ok(()),
            };
            let execution = match owning_execution(state, key, params) {
                Owner::Session => None,
                Owner::Execution(seq) => Some(seq),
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
                state.cancel_requests(key, Some(&id.to_string()));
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
pub fn open_server_request(hub: &Hub, key: SessionKey, generation: u64, message: &Value) -> bool {
    open_measured_server_request(
        hub,
        key,
        generation,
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
    key: SessionKey,
    generation: u64,
    message: &Value,
    fits: impl FnOnce(&RequestDraft) -> bool,
) -> bool {
    let params = message.get("params").unwrap_or(&Value::Null);
    let found = hub.with(|state| {
        state
            .with_projection(
                key,
                generation,
                ProviderProjection::as_codex_mut,
                |state, items| {
                    state.touch_provider(key);
                    let session = state.session(key)?;
                    let execution = server_request_execution(state, &session, params)?;
                    Some((session.cwd.clone(), items.item_of(params), execution))
                },
            )
            .flatten()
    });
    let Some((cwd, item, execution)) = found else {
        return false;
    };
    let Some(draft) = CodexItems::request(&cwd, item.as_ref(), params) else {
        return false;
    };
    let fits = fits(&draft);
    hub.with(|state| {
        let waiting = state.runtime_generation_is_current(key, generation)
            && state.session(key).is_some_and(|session| {
                server_request_execution(state, &session, params).as_ref() == Some(&execution)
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
        state.open_request(key, draft).is_some()
    })
}

/// The execution a server request may block: the active one, while it still
/// runs the provider turn the request names.
fn server_request_execution(
    state: &State,
    session: &SessionRecord,
    params: &Value,
) -> Option<String> {
    let inner = params.get("params")?;
    let provider_turn_id = inner.get("turnId").and_then(Value::as_str)?;
    if !codex_thread_matches(session, inner).is_ok_and(|matches| matches)
        || !matches!(session.state, SessionState::Busy | SessionState::Blocked)
    {
        return None;
    }
    let turn_id = session.active_turn_id.as_deref()?;
    state
        .get_turn(turn_id)
        .is_some_and(|turn| {
            turn.state == TurnState::Running
                && turn.provider_turn_id.as_deref() == Some(provider_turn_id)
        })
        .then(|| turn_id.to_owned())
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

/// The execution a notification belongs to, by its `turnId`: the execution
/// bound to that provider turn, the active one while its turn ID is still
/// unknown, or none when it names a turn dlgt has not bound. `Some(None)`
/// means the notification carries no turn and belongs to the Session.
fn owning_execution(state: &State, key: SessionKey, params: &Value) -> Owner {
    let Some(provider_turn_id) = params.get("turnId").and_then(Value::as_str) else {
        return Owner::Session;
    };
    if let Some(execution) = state.execution_for_provider_turn(key, provider_turn_id) {
        return Owner::Execution(execution);
    }
    state
        .session(key)
        .and_then(|session| session.active_turn_id)
        .and_then(|turn_id| state.get_turn(&turn_id))
        .filter(|active| active.provider_turn_id.is_none())
        .map_or(Owner::Unbound, |active| {
            Owner::Execution(active.execution_seq)
        })
}

enum Owner {
    Session,
    Execution(i64),
    Unbound,
}

fn local_turn_for_provider(
    state: &State,
    key: SessionKey,
    provider_turn_id: Option<&str>,
) -> Result<Option<String>> {
    let Some(turn_id) = state.session(key).and_then(|value| value.active_turn_id) else {
        return Ok(None);
    };
    let turn = state.get_turn(&turn_id).context("active turn not found")?;
    if provider_turn_id.is_some()
        && turn.provider_turn_id.is_some()
        && turn.provider_turn_id.as_deref() != provider_turn_id
    {
        return Ok(None);
    }
    Ok(Some(turn_id))
}

fn codex_turn_prompt(params: &Value) -> String {
    params
        .pointer("/turn/items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .find(|item| item.get("type").and_then(Value::as_str) == Some("userMessage"))
        .and_then(|item| item.get("content"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|input| input.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|input| input.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n")
}

fn codex_final_message(params: &Value) -> Option<String> {
    params
        .get("turn")
        .and_then(final_agent_message_text)
        .map(str::to_owned)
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
        CodexItems, apply_notification, open_measured_server_request, open_server_request,
    };
    use crate::protocol::{ApprovalsMode, SessionState, TurnState};
    use crate::providers::ProviderProjection;
    use crate::state::{Hub, NewSession, SessionKey, State};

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
    ) -> anyhow::Result<()> {
        let key = store.key(selector);
        apply_notification(store, key, &mut CodexItems::default(), message)
    }

    fn apply(
        store: &mut State,
        items: &mut CodexItems,
        message: &serde_json::Value,
    ) -> anyhow::Result<()> {
        let key = store.key("codex:thread-1");
        apply_notification(store, key, items, message)
    }

    /// The store behind a Hub, its Session holding the projection a Codex
    /// runtime attaches, so a server request takes the runtime's path.
    fn serve(mut store: State) -> Hub {
        let key = store.key("codex:thread-1");
        let generation = store.runtime_generation(key).unwrap_or_default();
        store.attach_projection(
            key,
            generation,
            ProviderProjection::Codex(CodexItems::default()),
        );
        Hub::new(store)
    }

    fn runtime(hub: &Hub) -> (SessionKey, u64) {
        hub.with(|store| {
            let key = store.key("codex:thread-1");
            (key, store.runtime_generation(key).unwrap_or_default())
        })
    }

    /// Hand Codex's server request to the Session, as its runtime does.
    fn server_request(hub: &Hub, request: &serde_json::Value) -> bool {
        let (key, generation) = runtime(hub);
        open_server_request(hub, key, generation, request)
    }

    fn approval_request() -> serde_json::Value {
        json!({
            "method": "dlgt/server/request",
            "params": {"method": "item/commandExecution/requestApproval", "id": 1,
                "params": {"threadId": "thread-1", "turnId": "provider-turn", "command": "echo x"}}
        })
    }

    fn busy_store() -> (State, CodexItems) {
        let mut store = ready_store("codex");
        store
            .insert_turn("turn_1", store.key("codex:thread-1"), "hello")
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        // The turn/start response binds the provider turn, as CodexStart does.
        assert!(store.mark_turn_started("turn_1", Some("provider-turn")));
        (store, CodexItems::default())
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
        let hub = serve(store);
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
        let pending = hub.with(|store| store.pending_requests(uid));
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
        assert!(hub.with(|store| store.pending_requests(uid)).is_empty());
        assert_eq!(
            hub.with(|store| state(store)),
            Some(SessionState::Busy),
            "a withdrawn Request unblocks the Session without an answer"
        );
    }

    #[test]
    fn idle_canceling_and_stale_codex_requests_are_refused() {
        let request = approval_request();
        assert!(!server_request(&serve(ready_store("codex")), &request));

        let busy = serve(busy_store().0);
        let mut stale = request.clone();
        stale["params"]["params"]["turnId"] = json!("other-turn");
        assert!(!server_request(&busy, &stale));
        assert!(
            busy.with(|store| store.cancel_turn("turn_1"))
                .unwrap_or(false)
        );
        assert!(!server_request(&busy, &request));
    }

    #[test]
    fn an_approval_names_the_files_its_item_started_with() {
        let hub = serve(busy_store().0);
        let (key, generation) = runtime(&hub);
        let started = json!({"method": "item/started", "params": {
            "threadId": "thread-1", "turnId": "provider-turn",
            "item": {"type": "fileChange", "id": "i4",
                     "changes": [{"path": "src/a.rs"}, {"path": "src/b.rs"}]}}});
        hub.with(|store| {
            store.with_projection(
                key,
                generation,
                ProviderProjection::as_codex_mut,
                |store, items| apply_notification(store, key, items, &started),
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
        let public = hub.with(|store| store.pending_requests(key))[0].public();
        assert_eq!(public["tool"], "apply_patch");
        assert_eq!(public["summary"], "src/a.rs src/b.rs");
    }

    #[test]
    fn a_server_request_is_measured_outside_the_hub() {
        let hub = serve(busy_store().0);
        let (key, generation) = runtime(&hub);
        let mut measured_outside = None;
        let opened =
            open_measured_server_request(&hub, key, generation, &approval_request(), |draft| {
                measured_outside = Some(hub.is_free());
                draft.fits_minimum_request_budget()
            });
        assert!(opened);
        assert_eq!(
            measured_outside,
            Some(true),
            "the draft was measured inside the Hub"
        );
        assert_eq!(hub.with(|store| store.pending_requests(key)).len(), 1);
    }

    #[test]
    fn a_request_whose_execution_ended_while_it_was_measured_is_refused() {
        let hub = serve(busy_store().0);
        let (key, generation) = runtime(&hub);
        let opened =
            open_measured_server_request(&hub, key, generation, &approval_request(), |draft| {
                let replaced = hub.with(|store| {
                    store
                        .complete_turn_if_matching("turn_1", Some("provider-turn"), None, false)
                        .unwrap_or(false)
                        && store.insert_turn("turn_2", key, "second").is_ok()
                        && store.mark_turn_started("turn_2", Some("provider-turn-2"))
                });
                assert!(replaced, "the next execution did not start");
                draft.fits_minimum_request_budget()
            });
        assert!(
            !opened,
            "dlgt took a Request for an execution that had ended"
        );
        assert!(hub.with(|store| store.pending_requests(key)).is_empty());
        assert_eq!(hub.with(|store| state(store)), Some(SessionState::Busy));
    }

    #[test]
    fn a_request_whose_runtime_was_replaced_while_it_was_measured_is_refused() {
        let hub = serve(busy_store().0);
        let (key, generation) = runtime(&hub);
        let opened =
            open_measured_server_request(&hub, key, generation, &approval_request(), |draft| {
                let replaced = hub.with(|store| {
                    let restarting = store
                        .complete_turn_if_matching("turn_1", Some("provider-turn"), None, false)
                        .unwrap_or(false)
                        && store
                            .begin_session_restart(key, generation, "codex:thread-1")
                            .unwrap_or(false);
                    if !restarting {
                        return false;
                    }
                    store.exited(key, generation, "replaced");
                    store.start_restarted_session(key, generation)
                        && store.set_session_running(key)
                        && store.set_session_state(key, SessionState::Idle)
                        && store.insert_turn("turn_2", key, "second").is_ok()
                        && store.mark_turn_started("turn_2", Some("provider-turn"))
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
        assert!(hub.with(|store| store.pending_requests(key)).is_empty());
    }

    #[test]
    fn a_user_input_request_is_a_question_with_choices() {
        let hub = serve(busy_store().0);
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
        let public = hub.with(|store| store.pending_requests(uid))[0].public();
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
        let hub = serve(busy_store().0);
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
        let public = hub.with(|store| store.pending_requests(uid))[0].public();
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
        let hub = serve(busy_store().0);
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
        assert!(hub.with(|store| store.pending_requests(uid)).is_empty());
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
            store.get_turn("turn_1").map(|turn| turn.denied_requests),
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
                .and_then(|turn| turn.provider_turn_id.as_deref()),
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
            store.get_turn("turn_1").map(|turn| turn.denied_requests),
            Some(0)
        );
        assert!(messages(&store).is_empty(), "{:?}", messages(&store));
    }

    #[test]
    fn a_start_notification_never_binds_a_turn_awaiting_its_start_response() {
        let mut store = ready_store("codex");
        store
            .insert_turn("turn_1", store.key("codex:thread-1"), "hello")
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
                .and_then(|turn| turn.provider_turn_id.as_deref()),
            None
        );
    }

    #[test]
    fn codex_retry_error_does_not_finish_before_authoritative_completion() {
        let mut store = ready_store("codex");
        store
            .insert_turn("turn_1", store.key("codex:thread-1"), "hello")
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        assert!(store.mark_turn_started("turn_1", Some("provider-turn")));
        apply_codex_notification(
            &mut store,
            "codex:thread-1",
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
                .state,
            TurnState::Running
        );
        apply_codex_notification(
            &mut store,
            "codex:thread-1",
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
        let turn = store
            .get_turn("turn_1")
            .unwrap_or_else(|| panic!("turn missing"));
        assert_eq!(turn.state, TurnState::Failed);
        let error = turn
            .error
            .as_ref()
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
        let mut store = ready_store("codex");
        store
            .insert_turn("turn_1", store.key("codex:thread-1"), "hello")
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        assert!(store.mark_turn_started("turn_1", Some("provider-turn")));
        store.set_session_state(store.key("codex:thread-1"), SessionState::Busy);
        assert!(
            store
                .cancel_turn("turn_1")
                .unwrap_or_else(|error| panic!("failed to cancel turn: {error}"))
        );

        apply_codex_notification(
            &mut store,
            "codex:thread-1",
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
        assert_eq!(turn.state, TurnState::Canceled);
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
