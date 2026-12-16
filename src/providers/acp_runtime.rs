use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak};
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};

use super::{
    AcpTurnState, AgentRuntime, LaunchError, record_session_exit, sanitize_message, usage_to_snake,
};
use crate::error::{Code, WithCode, coded, fail};
use crate::messages::MessageBody;
use crate::ops::valid_provider_id;
use crate::protocol::{ApprovalsMode, HarnessSpec, TurnState};
use crate::provider::LaunchOptions;
use crate::providers::acp::{self, AcpConnection};
use crate::requests::{ProviderRequest, RequestDraft, RequestKind};
use crate::server::Daemon;
use crate::state::Store;

impl Daemon {
    #[allow(clippy::too_many_lines)]
    pub(crate) fn spawn_acp_runtime(
        &self,
        runtime_session_id: &Arc<RwLock<String>>,
        options: &LaunchOptions<'_>,
        startup_timeout: Duration,
        generation: u64,
    ) -> Result<Arc<AgentRuntime>, LaunchError> {
        let harness = options.agent.as_str().to_owned();
        let spec = options.harness_spec.ok_or_else(|| LaunchError {
            error: coded(
                Code::InvalidArgument,
                format!("ACP Harness {harness:?} has no configured command"),
            ),
            detail: None,
        })?;
        let turn = Arc::new(Mutex::new(AcpTurnState::default()));
        let discard_replay = Arc::new(AtomicBool::new(false));
        let connection_slot: Arc<OnceLock<Weak<AcpConnection>>> = Arc::new(OnceLock::new());
        let event_store = Arc::clone(&self.store);
        let event_sessions = Arc::clone(&self.sessions);
        let event_session_id = Arc::clone(runtime_session_id);
        let event_turn = Arc::clone(&turn);
        let event_connection = Arc::clone(&connection_slot);
        let event_discard_replay = Arc::clone(&discard_replay);
        let event_changed = Arc::clone(&self.submission_changed);
        let on_event: acp::NotificationHandler = Arc::new(move |message: Value| {
            let method = message.get("method").and_then(Value::as_str).unwrap_or("");
            let Ok(session_id) = event_session_id.read().map(|id| id.clone()) else {
                return message.get("id").is_none();
            };
            let accepted = match method {
                "dlgt/transport/closed" => {
                    let reason = message
                        .pointer("/params/message")
                        .and_then(Value::as_str)
                        .unwrap_or("ACP Harness connection closed");
                    let detail = event_connection
                        .get()
                        .and_then(Weak::upgrade)
                        .map(|connection| connection.stderr_tail());
                    record_session_exit(
                        &event_store,
                        &event_sessions,
                        &session_id,
                        generation,
                        reason,
                        detail.as_deref(),
                    );
                    true
                }
                "session/update" if event_discard_replay.load(Ordering::Acquire) => true,
                "session/update" => {
                    handle_acp_update(&event_store, &session_id, generation, &event_turn, &message)
                }
                "session/request_permission" | "elicitation/create" => event_connection
                    .get()
                    .and_then(Weak::upgrade)
                    .is_some_and(|connection| {
                        handle_acp_request(
                            &event_store,
                            &session_id,
                            generation,
                            &event_turn,
                            &message,
                            |id, response| {
                                let _ = connection.respond_server_request(id, response);
                            },
                        )
                    }),
                _ => message.get("id").is_none(),
            };
            event_changed.notify_all();
            accepted
        });

        let (control, initialized) = AcpConnection::connect(
            &spec.command,
            options.cwd,
            options.environment,
            startup_timeout,
            &on_event,
            &self.reaper,
        )
        .map_err(|error| LaunchError {
            error: crate::error::with_code(
                error.context("launch failed: ACP initialize"),
                Code::LaunchFailed,
            ),
            detail: None,
        })?;
        let _ = connection_slot.set(Arc::downgrade(&control));

        if harness == "opencode"
            && let Some(version) = initialized
                .pointer("/agentInfo/version")
                .and_then(Value::as_str)
            && version
                .split('.')
                .next()
                .and_then(|major| major.parse::<u64>().ok())
                .is_some_and(|major| major < 2)
        {
            control.force_stop();
            return Err(LaunchError {
                error: coded(
                    Code::LaunchFailed,
                    format!("OpenCode {version} is unsupported; upgrade to OpenCode 2 or later"),
                ),
                detail: Some(control.stderr_tail()),
            });
        }

        let session_response = if let Some(provider_id) = options.resume_provider_id {
            let params = json!({
                "sessionId":provider_id,
                "cwd":options.cwd.to_string_lossy(),
                "mcpServers":[],
            });
            if acp::session_capability(&initialized, "resume") {
                control.request("session/resume", &params, startup_timeout)
            } else if acp::load_session_capability(&initialized) {
                discard_replay.store(true, Ordering::Release);
                let loaded = control.request("session/load", &params, startup_timeout);
                discard_replay.store(false, Ordering::Release);
                loaded
            } else {
                control.force_stop();
                return Err(LaunchError {
                    error: coded(
                        Code::Unsupported,
                        "ACP agent supports neither session/resume nor session/load",
                    ),
                    detail: Some(control.stderr_tail()),
                });
            }
        } else {
            control.request(
                "session/new",
                &json!({"cwd":options.cwd.to_string_lossy(),"mcpServers":[]}),
                startup_timeout,
            )
        }
        .map_err(|error| acp_launch_error(error, &harness, &initialized, &control))?;
        let provider_session_id = session_response
            .get("sessionId")
            .and_then(Value::as_str)
            .or(options.resume_provider_id)
            .filter(|id| valid_provider_id(id))
            .context("ACP session response had no valid sessionId")
            .map_err(|error| LaunchError {
                error: crate::error::with_code(
                    error.context("launch failed: ACP session response"),
                    Code::LaunchFailed,
                ),
                detail: Some(control.stderr_tail()),
            })?
            .to_owned();

        let mode = spec.approvals.get(&options.approvals).map(String::as_str);
        let resolved_model = apply_acp_launch_options(
            &control,
            &provider_session_id,
            &session_response,
            &AcpSelection {
                model: options.model,
                effort: options.effort,
                mode,
            },
        )
        .map_err(|error| LaunchError {
            error,
            detail: Some(control.stderr_tail()),
        })?;
        if let Ok(session_id) = runtime_session_id.read()
            && let Ok(store) = self.store.lock()
        {
            store.set_agent_info(&session_id, initialized.get("agentInfo").cloned());
            if let Some(model) = resolved_model.as_deref() {
                store.set_resolved_model(&session_id, model);
            }
        }
        Ok(Arc::new(AgentRuntime::Acp {
            control,
            session_id: provider_session_id,
            close_supported: acp::session_capability(&initialized, "close"),
            turn,
            generation,
        }))
    }
}

fn acp_launch_error(
    error: anyhow::Error,
    harness: &str,
    initialized: &Value,
    control: &AcpConnection,
) -> LaunchError {
    let mapped = error
        .downcast_ref::<acp::AcpRpcError>()
        .and_then(|rpc| acp::auth_required(rpc, harness, initialized))
        .unwrap_or_else(|| crate::error::with_code(error, Code::LaunchFailed));
    LaunchError {
        error: mapped,
        detail: Some(control.stderr_tail()),
    }
}

/// What a launch asks the agent to select, each through its config option.
struct AcpSelection<'a> {
    model: Option<&'a str>,
    effort: Option<&'a str>,
    /// The agent's `mode` value for the Session's approvals mode.
    mode: Option<&'a str>,
}

/// Apply the launch selection to a new or resumed ACP session and return the
/// model the agent then reports.
fn apply_acp_launch_options(
    control: &AcpConnection,
    session_id: &str,
    session_response: &Value,
    selection: &AcpSelection<'_>,
) -> Result<Option<String>> {
    let mut configuration = session_response.clone();
    if let Some(model) = selection.model {
        if acp::config_option(&configuration, "model").is_some() {
            set_acp_config_option(control, session_id, &mut configuration, "model", model)?;
        } else if !acp::session_models(&configuration).is_empty() {
            control
                .request(
                    "session/set_model",
                    &json!({"sessionId":session_id,"modelId":model}),
                    acp::REQUEST_TIMEOUT,
                )
                .map_err(|error| crate::error::with_code(error, Code::LaunchFailed))?;
            configuration["models"]["currentModelId"] = json!(model);
        } else {
            fail!(Unsupported, "ACP agent does not expose model selection");
        }
    }
    if let Some(effort) = selection.effort {
        if acp::config_option(&configuration, "thought_level").is_none() {
            fail!(
                Unsupported,
                "ACP agent does not expose a thought_level option for --effort"
            );
        }
        set_acp_config_option(
            control,
            session_id,
            &mut configuration,
            "thought_level",
            effort,
        )?;
    }
    if let Some(mode) = selection.mode {
        if acp::config_option(&configuration, "mode").is_none() {
            fail!(
                LaunchFailed,
                "launch failed: ACP agent does not expose a mode option for --approvals"
            );
        }
        set_acp_config_option(control, session_id, &mut configuration, "mode", mode)?;
    }
    Ok(acp::config_option(&configuration, "model")
        .and_then(|option| option.get("currentValue"))
        .and_then(Value::as_str)
        .or_else(|| {
            configuration
                .pointer("/models/currentModelId")
                .and_then(Value::as_str)
        })
        .or(selection.model)
        .map(str::to_owned))
}

/// Set the config option of `category`, which the caller found, and keep the
/// option list the agent answers with.
fn set_acp_config_option(
    control: &AcpConnection,
    session_id: &str,
    configuration: &mut Value,
    category: &str,
    value: &str,
) -> Result<()> {
    let config_id = acp::config_option(configuration, category)
        .and_then(|option| option.get("id"))
        .and_then(Value::as_str)
        .with_context(|| format!("launch failed: ACP {category} config option has no id"))
        .code(Code::LaunchFailed)?;
    let response = control
        .request(
            "session/set_config_option",
            &json!({"sessionId":session_id,"configId":config_id,"value":value}),
            acp::REQUEST_TIMEOUT,
        )
        .with_context(|| format!("launch failed: ACP agent rejected {category} {value:?}"))
        .code(Code::LaunchFailed)?;
    if let Some(options) = response.get("configOptions") {
        configuration["configOptions"] = options.clone();
    }
    Ok(())
}

/// An ACP Harness takes an approvals mode only through its mapping to the
/// agent's `mode` option, and only the modes that mapping names.
pub(crate) fn check_acp_approvals(
    harness: &str,
    spec: &HarnessSpec,
    requested: Option<ApprovalsMode>,
) -> Result<()> {
    if spec.approvals.is_empty() {
        if requested.is_some() {
            fail!(
                Unsupported,
                "Harness {harness:?} has no approvals mapping and does not support --approvals"
            );
        }
        return Ok(());
    }
    let mode = requested.unwrap_or(ApprovalsMode::Auto);
    if !spec.approvals.contains_key(&mode) {
        fail!(
            Unsupported,
            "Harness {harness:?} has no approvals mapping for {:?}",
            mode.as_str()
        );
    }
    Ok(())
}

fn handle_acp_update(
    store: &Mutex<Store>,
    session_id: &str,
    generation: u64,
    turn: &Mutex<AcpTurnState>,
    message: &Value,
) -> bool {
    let update = message.pointer("/params/update").unwrap_or(&Value::Null);
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or("");
    let Ok(mut turn) = turn.lock() else {
        return false;
    };
    let Some(turn_id) = turn.turn_id.clone() else {
        return true;
    };
    let Ok(store) = store.lock() else {
        return false;
    };
    if !store.runtime_generation_is_current(session_id, generation) {
        return true;
    }
    store.touch_provider(session_id);
    if acp::update_confirms_prompt(kind) {
        store.mark_turn_started(&turn_id, None);
    }
    let tool_title = |turn: &AcpTurnState| {
        update
            .get("title")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| {
                let id = update.get("toolCallId").and_then(Value::as_str)?;
                turn.tool_titles.get(id).cloned()
            })
            .or_else(|| {
                update
                    .get("kind")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "tool".to_owned())
    };
    let body = match kind {
        "agent_message_chunk" => {
            let text = update
                .pointer("/content/text")
                .and_then(Value::as_str)
                .unwrap_or_default();
            turn.chunk(text);
            None
        }
        "tool_call" => {
            let tool = tool_title(&turn);
            if let Some(id) = update.get("toolCallId").and_then(Value::as_str) {
                turn.tool_titles.insert(id.to_owned(), tool.clone());
            }
            let summary = update
                .get("rawInput")
                .filter(|input| !input.is_null())
                .map_or_else(String::new, Value::to_string);
            Some(MessageBody::tool_call(&tool, &summary))
        }
        "tool_call_update" => {
            let status = update.get("status").and_then(Value::as_str).unwrap_or("");
            matches!(status, "completed" | "failed").then(|| {
                let summary = update
                    .get("content")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|block| block.pointer("/content/text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("\n");
                MessageBody::tool_result(&tool_title(&turn), status == "completed", &summary)
            })
        }
        "notice" => Some(MessageBody::notice(
            update
                .get("content")
                .and_then(Value::as_str)
                .or_else(|| update.get("text").and_then(Value::as_str))
                .unwrap_or_default(),
        )),
        _ => None,
    };
    if let Some(body) = body {
        // Chunks join until another message interrupts them.
        if let Some((seq, text)) = turn.flush_chunks() {
            store.append_execution_message(session_id, seq, MessageBody::assistant(&text));
        }
        store.append_execution_message(session_id, turn.execution_seq, body);
    }
    true
}

fn acp_permission_draft(id: &str, params: &Value, cwd: Option<String>) -> RequestDraft {
    let tool_call = params.get("toolCall").unwrap_or(&Value::Null);
    let text = |key: &str| tool_call.get(key).and_then(Value::as_str);
    RequestDraft {
        kind: RequestKind::Approval,
        provider_key: id.to_owned(),
        provider: ProviderRequest::AcpPermission {
            options: params.get("options").cloned().unwrap_or_else(|| json!([])),
        },
        tool: text("kind").or(text("title")).unwrap_or("tool").to_owned(),
        summary: text("title").unwrap_or("Approval required").to_owned(),
        input: tool_call.get("rawInput").cloned().unwrap_or(Value::Null),
        cwd,
        reason: None,
        text: None,
        choices: Vec::new(),
    }
}

/// Open an agent's permission or elicitation request as a Request, or refuse
/// it through `respond`. The reply write can stall for the ACP write timeout,
/// so `respond` runs only after the store and turn locks are released: a
/// stalled agent must not freeze every other Session.
fn handle_acp_request(
    store: &Mutex<Store>,
    session_id: &str,
    generation: u64,
    turn: &Mutex<AcpTurnState>,
    message: &Value,
    respond: impl FnOnce(&str, &Value),
) -> bool {
    let Some(id) = message.get("id") else {
        return false;
    };
    let id = id.to_string();
    let method = message.get("method").and_then(Value::as_str).unwrap_or("");
    let params = message.get("params").cloned().unwrap_or(Value::Null);
    let Ok(mut turn) = turn.lock() else {
        return false;
    };
    let Some(turn_id) = turn.turn_id.clone() else {
        return false;
    };
    let Ok(store) = store.lock() else {
        return false;
    };
    if !store.runtime_generation_is_current(session_id, generation) {
        return false;
    }
    store.mark_turn_started(&turn_id, None);
    store.touch_provider(session_id);
    if let Some((seq, text)) = turn.flush_chunks() {
        store.append_execution_message(session_id, seq, MessageBody::assistant(&text));
    }
    let session = store.get_session(session_id);
    let cwd = session.as_ref().map(|session| session.cwd.clone());
    let draft = match method {
        "session/request_permission" => acp_permission_draft(&id, &params, cwd),
        "elicitation/create" => {
            let form = params
                .get("mode")
                .and_then(|mode| mode.get("form").or(Some(mode)))
                .is_some_and(|mode| mode.as_str() == Some("form") || mode.get("schema").is_some());
            if !form {
                store.append_execution_message(
                    session_id,
                    turn.execution_seq,
                    MessageBody::notice("ACP URL-mode elicitation was declined"),
                );
                drop(store);
                drop(turn);
                respond(&id, &json!({"action":"decline"}));
                return true;
            }
            let schema = params
                .pointer("/mode/schema")
                .or_else(|| params.get("requestedSchema"))
                .cloned()
                .unwrap_or_else(|| json!({"type":"object"}));
            RequestDraft {
                kind: RequestKind::Question,
                provider_key: id.clone(),
                provider: ProviderRequest::AcpElicitation { schema },
                tool: "elicitation".to_owned(),
                summary: params
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("Additional input requested")
                    .to_owned(),
                input: params.clone(),
                cwd,
                reason: None,
                text: params
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                choices: Vec::new(),
            }
        }
        _ => return false,
    };
    if store.open_request(session_id, draft).is_none() {
        drop(store);
        drop(turn);
        let canceled = if method == "session/request_permission" {
            json!({"outcome":{"outcome":"cancelled"}})
        } else {
            json!({"action":"decline"})
        };
        respond(&id, &canceled);
    }
    true
}

/// One `turn/start` request and the bookkeeping for its outcome, run off the
/// RPC thread so a slow acknowledgement cannot hold the submit receipt.
pub(crate) struct AcpPrompt {
    pub(crate) store: Arc<Mutex<Store>>,
    pub(crate) control: Arc<AcpConnection>,
    pub(crate) provider_session_id: String,
    pub(crate) session_id: String,
    pub(crate) turn_id: String,
    pub(crate) generation: u64,
    pub(crate) turn: Arc<Mutex<AcpTurnState>>,
    pub(crate) submission_changed: Arc<Condvar>,
    pub(crate) prompt: String,
}

impl AcpPrompt {
    pub(crate) fn run(self) {
        let response = self.control.prompt(&self.provider_session_id, &self.prompt);
        let (execution_seq, final_text, pending_chunks) = self
            .turn
            .lock()
            .map(|mut turn| turn.end())
            .unwrap_or_default();
        let Ok(store) = self.store.lock() else { return };
        if !store.runtime_generation_is_current(&self.session_id, self.generation) {
            return;
        }
        store.mark_turn_started(&self.turn_id, None);
        self.submission_changed.notify_all();
        if !pending_chunks.is_empty() {
            store.append_execution_message(
                &self.session_id,
                execution_seq,
                MessageBody::assistant(&pending_chunks),
            );
        }
        let final_message = (!final_text.is_empty()).then_some(final_text.as_str());
        match response {
            Ok(response) => {
                if let Some(usage) = response.get("usage") {
                    store.set_turn_usage(&self.turn_id, usage_to_snake(usage));
                }
                let stop_reason = response
                    .get("stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                let (state, error) = match stop_reason {
                    "end_turn" => (TurnState::Completed, None),
                    "cancelled" => (TurnState::Canceled, None),
                    "max_tokens" | "max_turn_requests" | "refusal" => (
                        TurnState::Failed,
                        Some(json!({"code":"PROVIDER_STOP","message":stop_reason})),
                    ),
                    _ => (
                        TurnState::Failed,
                        Some(json!({
                            "code":"PROVIDER_ERROR",
                            "message":format!("ACP returned unknown stopReason {stop_reason:?}"),
                        })),
                    ),
                };
                let _ = store.finish_provider_turn_if_matching(
                    &self.turn_id,
                    None,
                    state,
                    final_message,
                    final_message.is_some(),
                    error.as_ref(),
                );
            }
            Err(error) => {
                let error = json!({
                    "code":"PROVIDER_ERROR",
                    "message":sanitize_message(&error.to_string()),
                });
                let _ = store.finish_provider_turn_if_matching(
                    &self.turn_id,
                    None,
                    TurnState::Failed,
                    final_message,
                    final_message.is_some(),
                    Some(&error),
                );
            }
        }
        self.submission_changed.notify_all();
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, mpsc};
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::{check_acp_approvals, handle_acp_request, handle_acp_update};
    use crate::ops::{public_session, resume_command};
    use crate::protocol::{ApprovalsMode, HarnessSpec, TurnState};
    use crate::providers::AcpTurnState;
    use crate::server::tests::ready_store;
    use crate::state::Store;

    const AGY_SESSION: &str = "agy:thread-1";

    fn agy_spec() -> HarnessSpec {
        crate::config::Config::default()
            .harness_spec("agy")
            .unwrap_or_else(|error| panic!("agy is not built in: {error}"))
    }

    /// An agy Session with one submitted, unconfirmed execution.
    fn prompted_agy() -> (Mutex<Store>, Mutex<AcpTurnState>, u64) {
        let store = ready_store("agy");
        let turn = store
            .insert_turn("turn_1", AGY_SESSION, "hello")
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        let generation = store
            .runtime_generation(AGY_SESSION)
            .unwrap_or_else(|| panic!("generation missing"));
        let mut acp_turn = AcpTurnState::default();
        acp_turn.begin("turn_1", turn.execution_seq);
        (Mutex::new(store), Mutex::new(acp_turn), generation)
    }

    fn agy_update(update: &Value) -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "cfa001bc-3ba3-4c63-b172-5f7f3a85bfd8", "update": update},
        })
    }

    fn turn_state(store: &Mutex<Store>) -> TurnState {
        store
            .lock()
            .unwrap_or_else(|_| panic!("store lock poisoned"))
            .get_turn("turn_1")
            .unwrap_or_else(|| panic!("turn missing"))
            .state
    }

    /// Handle an agent request on another thread while its reply write stalls,
    /// as it does when the agent's stdin pipe is full, and return the reply.
    /// Fails when the store or turn lock is still held during that write.
    fn reply_with_a_stalled_write(
        store: &Mutex<Store>,
        turn: &Mutex<AcpTurnState>,
        generation: u64,
        request: &Value,
    ) -> (String, Value) {
        std::thread::scope(|scope| {
            let (written, write) = mpsc::channel();
            let agent_reader = scope.spawn(move || {
                handle_acp_request(
                    store,
                    AGY_SESSION,
                    generation,
                    turn,
                    request,
                    |id, response| {
                        let (release, released) = mpsc::channel::<()>();
                        if written
                            .send((id.to_owned(), response.clone(), release))
                            .is_ok()
                        {
                            let _ = released.recv();
                        }
                    },
                )
            });
            let received = write.recv_timeout(Duration::from_secs(5));
            drop(write);
            let (id, response, release) =
                received.unwrap_or_else(|_| panic!("no reply was written to the agent"));
            let store_free = store.try_lock().is_ok();
            let turn_free = turn.try_lock().is_ok();
            drop(release);
            let handled = agent_reader
                .join()
                .unwrap_or_else(|_| panic!("the request handler panicked"));
            assert!(store_free, "the store lock was held during the reply write");
            assert!(turn_free, "the turn lock was held during the reply write");
            assert!(handled, "the agent request was left unhandled");
            (id, response)
        })
    }

    #[test]
    fn a_declined_url_elicitation_is_written_after_the_locks_are_released() {
        let (store, turn, generation) = prompted_agy();
        let request = json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "elicitation/create",
            "params": {"mode": "url", "url": "https://example.com/sign-in", "message": "Sign in"},
        });
        let (id, response) = reply_with_a_stalled_write(&store, &turn, generation, &request);
        assert_eq!(id, "7");
        assert_eq!(response, json!({"action": "decline"}));

        let store = store
            .lock()
            .unwrap_or_else(|_| panic!("store lock poisoned"));
        let uid = store
            .session_uid(AGY_SESSION)
            .unwrap_or_else(|| panic!("session uid missing"));
        let notices = store
            .messages_after(&uid, 0, 16)
            .messages
            .iter()
            .map(|message| serde_json::to_value(message).unwrap_or_default())
            .filter(|message| message["kind"] == "notice")
            .map(|message| message["text"].clone())
            .collect::<Vec<_>>();
        assert_eq!(notices, [json!("ACP URL-mode elicitation was declined")]);
        assert!(store.pending_requests(&uid).is_empty());
    }

    #[test]
    fn a_permission_request_refused_during_cancel_is_written_after_the_locks_are_released() {
        let (store, turn, generation) = prompted_agy();
        assert!(
            store
                .lock()
                .unwrap_or_else(|_| panic!("store lock poisoned"))
                .cancel_turn("turn_1")
                .unwrap_or_else(|error| panic!("cancel failed: {error}"))
        );
        let request = json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "session/request_permission",
            "params": {
                "toolCall": {"toolCallId": "call_1", "kind": "execute", "title": "touch probe"},
                "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
            },
        });
        let (id, response) = reply_with_a_stalled_write(&store, &turn, generation, &request);
        assert_eq!(id, "8");
        assert_eq!(response, json!({"outcome": {"outcome": "cancelled"}}));

        let store = store
            .lock()
            .unwrap_or_else(|_| panic!("store lock poisoned"));
        let uid = store
            .session_uid(AGY_SESSION)
            .unwrap_or_else(|| panic!("session uid missing"));
        assert!(store.pending_requests(&uid).is_empty());
    }

    #[test]
    fn acp_updates_the_prompt_did_not_cause_leave_the_submission_unconfirmed() {
        let (store, turn, generation) = prompted_agy();
        for update in [
            json!({"sessionUpdate": "config_option_update", "configOptions": []}),
            json!({"sessionUpdate": "available_commands_update", "availableCommands": []}),
            json!({"sessionUpdate": "usage_update", "used": 0, "size": 1_048_576}),
            json!({"sessionUpdate": "session_info_update", "title": "Reply marker"}),
        ] {
            assert!(handle_acp_update(
                &store,
                AGY_SESSION,
                generation,
                &turn,
                &agy_update(&update)
            ));
            assert_eq!(turn_state(&store), TurnState::Submitted, "{update}");
        }
        assert!(handle_acp_update(
            &store,
            AGY_SESSION,
            generation,
            &turn,
            &agy_update(&json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "ALPHA-731"},
            })),
        ));
        assert_eq!(turn_state(&store), TurnState::Running);
    }

    #[test]
    fn acp_message_chunks_join_until_a_tool_call_interrupts_them() {
        let (store, turn, generation) = prompted_agy();
        let tool = json!({
            "toolCallId": "call_670380651062977068",
            "kind": "execute",
            "title": "touch probe-allow.txt",
            "rawInput": {"CommandLine": "touch probe-allow.txt"},
        });
        let with = |extra: Value| {
            let mut update = tool.clone();
            for (key, value) in extra.as_object().into_iter().flatten() {
                update[key] = value.clone();
            }
            update
        };
        for update in [
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "ALPHA"}}),
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "-731"}}),
            with(json!({"sessionUpdate": "tool_call", "status": "in_progress"})),
            with(json!({"sessionUpdate": "tool_call_update", "status": "pending"})),
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "call_670380651062977068",
                   "status": "completed",
                   "content": [{"type": "content", "content": {"type": "text", "text": "Command exited with code 0."}}]}),
        ] {
            handle_acp_update(&store, AGY_SESSION, generation, &turn, &agy_update(&update));
        }
        let store = store
            .lock()
            .unwrap_or_else(|_| panic!("store lock poisoned"));
        let uid = store
            .session_uid(AGY_SESSION)
            .unwrap_or_else(|| panic!("session uid missing"));
        let messages = store
            .messages_after(&uid, 0, 16)
            .messages
            .iter()
            .map(|message| serde_json::to_value(message).unwrap_or_default())
            .collect::<Vec<_>>();
        let kinds = messages
            .iter()
            .map(|message| message["kind"].as_str().unwrap_or_default())
            .collect::<Vec<_>>();
        assert_eq!(kinds, ["assistant", "tool_call", "tool_result"]);
        assert_eq!(messages[0]["text"], "ALPHA-731");
        assert_eq!(messages[1]["tool"], "touch probe-allow.txt");
        assert_eq!(messages[2]["tool"], "touch probe-allow.txt");
        assert_eq!(messages[2]["ok"], true);
        assert_eq!(messages[2]["summary"], "Command exited with code 0.");
    }

    #[test]
    fn an_acp_session_without_an_approvals_mapping_reports_the_agent_default() {
        let store = ready_store("opencode");
        store.set_harness_spec(
            "opencode:thread-1",
            Some(HarnessSpec {
                command: vec!["opencode".to_owned(), "acp".to_owned()],
                ..HarnessSpec::default()
            }),
        );
        let session = store
            .get_session("opencode:thread-1")
            .unwrap_or_else(|| panic!("session missing"));
        let public = public_session(&session);
        assert_eq!(
            public["approvals"],
            json!({"requested": null, "effective": "agent_default"})
        );
        assert_eq!(public["command"], "opencode");
        assert_eq!(resume_command(&session), None);
    }

    #[test]
    fn an_acp_session_with_an_approvals_mapping_reports_its_mode_and_resume_command() {
        let store = ready_store("agy");
        store.set_harness_spec(AGY_SESSION, Some(agy_spec()));
        store.set_requested_approvals(AGY_SESSION, ApprovalsMode::Ask);
        let session = store
            .get_session(AGY_SESSION)
            .unwrap_or_else(|| panic!("session missing"));
        assert_eq!(
            public_session(&session)["approvals"],
            json!({"requested": "ask", "effective": "ask"})
        );
        assert_eq!(
            resume_command(&session).as_deref(),
            Some("agy --conversation thread-1")
        );
    }

    #[test]
    fn acp_approvals_are_limited_to_the_modes_the_harness_maps() {
        let code = |result: anyhow::Result<()>| {
            result.err().and_then(|error| crate::error::code_of(&error))
        };
        let agy = agy_spec();
        assert!(check_acp_approvals("agy", &agy, None).is_ok());
        assert!(check_acp_approvals("agy", &agy, Some(ApprovalsMode::Ask)).is_ok());
        assert_eq!(
            code(check_acp_approvals(
                "agy",
                &agy,
                Some(ApprovalsMode::Bypass)
            )),
            Some(crate::error::Code::Unsupported)
        );
        let unmapped = HarnessSpec {
            command: vec!["opencode".to_owned(), "acp".to_owned()],
            ..HarnessSpec::default()
        };
        assert!(check_acp_approvals("opencode", &unmapped, None).is_ok());
        assert_eq!(
            code(check_acp_approvals(
                "opencode",
                &unmapped,
                Some(ApprovalsMode::Auto)
            )),
            Some(crate::error::Code::Unsupported)
        );
    }
}
