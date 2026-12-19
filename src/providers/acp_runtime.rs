use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};

use super::{
    AgentRuntime, LaunchError, PromptTurn, ProviderProjection, sanitize_message, session_exited,
    usage_to_snake,
};
use crate::error::{Code, WithCode, coded, fail};
use crate::messages::MessageBody;
use crate::ops::valid_provider_id;
use crate::protocol::{ApprovalsMode, HarnessSpec, TurnState};
use crate::provider::LaunchOptions;
use crate::providers::acp::{self, AcpConnection};
use crate::requests::{ProviderRequest, RequestDraft, RequestKind};
use crate::server::Daemon;
use crate::state::{ExecLease, GenLease, Hub, State};

impl Daemon {
    #[allow(clippy::too_many_lines)]
    pub(crate) fn spawn_acp_runtime(
        &self,
        lease: GenLease,
        options: &LaunchOptions<'_>,
        startup_timeout: Duration,
    ) -> Result<Arc<AgentRuntime>, LaunchError> {
        let harness = options.agent.as_str().to_owned();
        let spec = options.harness_spec.ok_or_else(|| LaunchError {
            error: coded(
                Code::InvalidArgument,
                format!("ACP Harness {harness:?} has no configured command"),
            ),
            detail: None,
        })?;
        let discard_replay = Arc::new(AtomicBool::new(false));
        let connection_slot: Arc<OnceLock<Weak<AcpConnection>>> = Arc::new(OnceLock::new());
        let event_hub = Arc::clone(&self.hub);
        let event_connection = Arc::clone(&connection_slot);
        let event_discard_replay = Arc::clone(&discard_replay);
        let on_event: acp::NotificationHandler = Arc::new(move |message: Value| {
            let method = message.get("method").and_then(Value::as_str).unwrap_or("");
            match method {
                "dlgt/transport/closed" => {
                    let reason = message
                        .pointer("/params/message")
                        .and_then(Value::as_str)
                        .unwrap_or("ACP Harness connection closed");
                    let detail = event_connection
                        .get()
                        .and_then(Weak::upgrade)
                        .map(|connection| connection.stderr_tail());
                    event_hub.with(|state| {
                        settle_prompt_at_exit(state, lease, reason);
                        session_exited(state, lease, reason, detail.as_deref());
                    });
                    true
                }
                "session/update" if event_discard_replay.load(Ordering::Acquire) => true,
                "session/update" => {
                    handle_acp_update(&event_hub, lease, &message);
                    true
                }
                "session/request_permission" | "elicitation/create" => event_connection
                    .get()
                    .and_then(Weak::upgrade)
                    .is_some_and(|connection| {
                        handle_acp_request(&event_hub, lease, message, |id, response| {
                            let _ = connection.respond_server_request(id, response);
                        })
                    }),
                _ => message.get("id").is_none(),
            }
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
        self.hub.with(|state| {
            state.set_agent_info(lease, initialized.get("agentInfo").cloned());
            if let Some(model) = resolved_model.as_deref() {
                state.set_resolved_model(lease, model);
            }
        });
        Ok(Arc::new(AgentRuntime::Acp {
            control,
            session_id: provider_session_id,
            close_supported: acp::session_capability(&initialized, "close"),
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

fn handle_acp_update(hub: &Hub, lease: GenLease, message: &Value) {
    let update = message.pointer("/params/update").unwrap_or(&Value::Null);
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or("");
    hub.with(|state| {
        state.with_projection(lease, ProviderProjection::as_acp_mut, |state, turn| {
            let Some(prompt) = turn.prompt.as_mut() else {
                return;
            };
            state.touch_provider(prompt.execution.key());
            if acp::update_confirms_prompt(kind) {
                state.mark_turn_started(prompt.execution, None);
            }
            apply_acp_update(state, prompt, update, kind);
        })
    });
}

/// Record what one `session/update` says about the execution whose prompt
/// is running.
fn apply_acp_update(state: &mut State, prompt: &mut PromptTurn, update: &Value, kind: &str) {
    let tool_title = |prompt: &PromptTurn| {
        update
            .get("title")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| {
                let id = update.get("toolCallId").and_then(Value::as_str)?;
                prompt.tool_titles.get(id).cloned()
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
            prompt.chunk(text);
            None
        }
        "tool_call" => {
            let tool = tool_title(prompt);
            if let Some(id) = update.get("toolCallId").and_then(Value::as_str) {
                prompt.tool_titles.insert(id.to_owned(), tool.clone());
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
                MessageBody::tool_result(&tool_title(prompt), status == "completed", &summary)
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
        flush_chunks(state, prompt);
        append_to(state, prompt.execution, body);
    }
}

/// Record the agent's text since the last message, as one message of the
/// execution that produced it.
fn flush_chunks(state: &mut State, prompt: &mut PromptTurn) {
    if let Some(text) = prompt.take_chunks() {
        append_to(state, prompt.execution, MessageBody::assistant(&text));
    }
}

fn append_to(state: &mut State, execution: ExecLease, body: MessageBody) {
    state.append_execution_message(execution.key(), Some(execution.seq()), body);
}

/// What an agent's permission or elicitation request asks of the caller.
enum AgentAsk {
    /// A Request to open, once the Hub fills in the Session's working
    /// directory.
    Open(Box<RequestDraft>),
    /// A URL-mode elicitation, which dlgt declines.
    Url,
}

/// Work out what the agent request `method` asks, moving what its draft
/// keeps out of `params` rather than copying it: the agent's JSON can be any
/// size, and this runs before the Hub's lock is taken.
fn agent_ask(id: &str, method: &str, mut params: Value) -> Option<AgentAsk> {
    let draft = match method {
        "session/request_permission" => {
            let options = params
                .get_mut("options")
                .map_or_else(|| json!([]), Value::take);
            let mut tool_call = params.get_mut("toolCall").map_or(Value::Null, Value::take);
            let text = |key: &str| tool_call.get(key).and_then(Value::as_str);
            let tool = text("kind").or(text("title")).unwrap_or("tool").to_owned();
            let summary = text("title").unwrap_or("Approval required").to_owned();
            RequestDraft {
                kind: RequestKind::Approval,
                provider_key: id.to_owned(),
                provider: ProviderRequest::AcpPermission { options },
                tool,
                summary,
                input: tool_call
                    .get_mut("rawInput")
                    .map_or(Value::Null, Value::take),
                cwd: None,
                reason: None,
                text: None,
                choices: Vec::new(),
            }
        }
        "elicitation/create" => {
            let form = params
                .get("mode")
                .and_then(|mode| mode.get("form").or(Some(mode)))
                .is_some_and(|mode| mode.as_str() == Some("form") || mode.get("schema").is_some());
            if !form {
                return Some(AgentAsk::Url);
            }
            let schema = params
                .pointer("/mode/schema")
                .or_else(|| params.get("requestedSchema"))
                .cloned()
                .unwrap_or_else(|| json!({"type":"object"}));
            let asked = params.get("message").and_then(Value::as_str);
            RequestDraft {
                kind: RequestKind::Question,
                provider_key: id.to_owned(),
                provider: ProviderRequest::AcpElicitation { schema },
                tool: "elicitation".to_owned(),
                summary: asked.unwrap_or("Additional input requested").to_owned(),
                text: asked.map(str::to_owned),
                input: params,
                cwd: None,
                reason: None,
                choices: Vec::new(),
            }
        }
        _ => return None,
    };
    Some(AgentAsk::Open(Box::new(draft)))
}

/// What became of an agent request.
enum AgentRequest {
    /// Not for the running execution of this generation.
    Ignored,
    /// Opened as a Request for the caller to answer.
    Opened,
    /// Refused with this reply.
    Refused(Value),
}

/// Open an agent's permission or elicitation request as a Request, or refuse
/// it through `respond`. The reply write can stall for the ACP write timeout,
/// so `respond` runs only after the Hub lock is released: a stalled agent
/// must not freeze every other Session.
fn handle_acp_request(
    hub: &Hub,
    lease: GenLease,
    mut message: Value,
    respond: impl FnOnce(&str, &Value),
) -> bool {
    let Some(id) = message.get("id").map(Value::to_string) else {
        return false;
    };
    let params = message.get_mut("params").map_or(Value::Null, Value::take);
    let method = message.get("method").and_then(Value::as_str).unwrap_or("");
    // Taken only once a prompt can use it, so an ask nothing opens is
    // dropped after the lock is released.
    let mut ask = agent_ask(&id, method, params);
    if ask.is_none() {
        return false;
    }
    let handled = hub.with(|state| {
        state.with_projection(lease, ProviderProjection::as_acp_mut, |state, turn| {
            let Some(prompt) = turn.prompt.as_mut() else {
                return AgentRequest::Ignored;
            };
            let Some(ask) = ask.take() else {
                return AgentRequest::Ignored;
            };
            let execution = prompt.execution;
            state.mark_turn_started(execution, None);
            state.touch_provider(execution.key());
            flush_chunks(state, prompt);
            open_acp_request(state, execution, ask)
        })
    });
    match handled.unwrap_or(AgentRequest::Ignored) {
        AgentRequest::Ignored => false,
        AgentRequest::Opened => true,
        AgentRequest::Refused(reply) => {
            respond(&id, &reply);
            true
        }
    }
}

fn open_acp_request(state: &mut State, execution: ExecLease, ask: AgentAsk) -> AgentRequest {
    let mut draft = match ask {
        AgentAsk::Open(draft) => draft,
        AgentAsk::Url => {
            append_to(
                state,
                execution,
                MessageBody::notice("ACP URL-mode elicitation was declined"),
            );
            return AgentRequest::Refused(json!({"action":"decline"}));
        }
    };
    let refusal = if matches!(draft.provider, ProviderRequest::AcpPermission { .. }) {
        json!({"outcome":{"outcome":"cancelled"}})
    } else {
        json!({"action":"decline"})
    };
    draft.cwd = state
        .session(execution.key())
        .map(|session| session.meta.cwd);
    if state.open_request(execution, *draft).is_some() {
        return AgentRequest::Opened;
    }
    AgentRequest::Refused(refusal)
}

/// Keep what the agent said in the prompt it was running when it went away.
/// The exit takes the projection holding that text out of the Session, so
/// the prompt worker, woken by the same exit, may find nothing left to
/// record. Whichever of the two runs first ends the prompt's state, so the
/// text is recorded once.
fn settle_prompt_at_exit(state: &mut State, lease: GenLease, reason: &str) {
    state.with_projection(lease, ProviderProjection::as_acp_mut, |state, turn| {
        let Some(ended) = turn.prompt.take() else {
            return;
        };
        let execution = ended.execution;
        if !ended.pending_chunks.is_empty() {
            append_to(
                state,
                execution,
                MessageBody::assistant(&ended.pending_chunks),
            );
        }
        let running = state
            .execution_of(execution)
            .is_some_and(|execution| execution.state().is_active());
        if running && !ended.final_text.is_empty() {
            // The result the exit would give the execution, with the text it
            // had produced.
            let error = json!({"code": "provider_exit", "message": reason});
            let _ = state.finish_provider_turn_if_matching(
                execution,
                None,
                TurnState::Failed,
                Some(ended.final_text),
                true,
                Some(error),
            );
        }
    });
}

/// One `turn/start` request and the bookkeeping for its outcome, run off the
/// RPC thread so a slow acknowledgement cannot hold the submit receipt.
pub(crate) struct AcpPrompt {
    pub(crate) hub: Arc<Hub>,
    pub(crate) control: Arc<AcpConnection>,
    pub(crate) provider_session_id: String,
    pub(crate) execution: ExecLease,
    pub(crate) prompt: String,
}

impl AcpPrompt {
    pub(crate) fn run(self) {
        let control = Arc::clone(&self.control);
        let provider_session_id = self.provider_session_id.clone();
        let prompt = self.prompt.clone();
        control.prompt_with_callback(&provider_session_id, &prompt, move |response| {
            let execution = self.execution;
            self.hub.with(|state| {
                state.with_projection(
                    execution.gen_lease(),
                    ProviderProjection::as_acp_mut,
                    |state, turn| {
                        let ended = turn.end(execution);
                        state.mark_turn_started(execution, None);
                        let final_text = ended.map_or_else(String::new, |ended| {
                            if !ended.pending_chunks.is_empty() {
                                append_to(
                                    state,
                                    execution,
                                    MessageBody::assistant(&ended.pending_chunks),
                                );
                            }
                            ended.final_text
                        });
                        let final_message = (!final_text.is_empty()).then_some(final_text);
                        self.finish(state, &response, final_message);
                    },
                )
            });
        });
    }

    /// Record the prompt's outcome as the execution's result.
    fn finish(&self, state: &mut State, response: &Result<Value>, final_message: Option<String>) {
        let recovered = final_message.is_some();
        match response {
            Ok(response) => {
                if let Some(usage) = response.get("usage") {
                    state.set_turn_usage(self.execution, usage_to_snake(usage));
                }
                let stop_reason = response
                    .get("stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                let (result, error) = match stop_reason {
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
                let _ = state.finish_provider_turn_if_matching(
                    self.execution,
                    None,
                    result,
                    final_message,
                    recovered,
                    error,
                );
            }
            Err(error) => {
                let error = json!({
                    "code":"PROVIDER_ERROR",
                    "message":sanitize_message(&error.to_string()),
                });
                let _ = state.finish_provider_turn_if_matching(
                    self.execution,
                    None,
                    TurnState::Failed,
                    final_message,
                    recovered,
                    Some(error),
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::{
        check_acp_approvals, handle_acp_request, handle_acp_update, settle_prompt_at_exit,
    };
    use crate::ops::{public_session, resume_command};
    use crate::protocol::{ApprovalsMode, HarnessSpec, TurnState};
    use crate::providers::{AcpTurnState, ProviderProjection};
    use crate::server::tests::ready_store;
    use crate::state::{ExecView, GenLease, Hub};

    const AGY_SESSION: &str = "agy:thread-1";

    fn agy_spec() -> HarnessSpec {
        crate::config::Config::default()
            .harness_spec("agy")
            .unwrap_or_else(|error| panic!("agy is not built in: {error}"))
    }

    /// An agy Session with one submitted, unconfirmed execution.
    fn prompted_agy() -> (Hub, GenLease) {
        let mut store = ready_store("agy");
        let turn = store
            .insert_turn("turn_1", store.key(AGY_SESSION))
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        let generation = store.lease(store.key(AGY_SESSION));
        let mut acp_turn = AcpTurnState::default();
        acp_turn.begin(turn);
        store.attach_projection(generation, ProviderProjection::Acp(acp_turn));
        (Hub::new(store), generation)
    }

    fn agy_update(update: &Value) -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "cfa001bc-3ba3-4c63-b172-5f7f3a85bfd8", "update": update},
        })
    }

    fn turn_state(hub: &Hub) -> TurnState {
        hub.with(|state| state.get_turn("turn_1").map(ExecView::state))
            .unwrap_or_else(|| panic!("turn missing"))
    }

    /// Handle an agent request on another thread while its reply write stalls,
    /// as it does when the agent's stdin pipe is full, and return the reply.
    /// Fails when the Hub lock is still held during that write.
    fn reply_with_a_stalled_write(
        hub: &Hub,
        generation: GenLease,
        request: &Value,
    ) -> (String, Value) {
        std::thread::scope(|scope| {
            let (written, write) = mpsc::channel();
            let agent_reader = scope.spawn(move || {
                handle_acp_request(hub, generation, request.clone(), |id, response| {
                    let (release, released) = mpsc::channel::<()>();
                    if written
                        .send((id.to_owned(), response.clone(), release))
                        .is_ok()
                    {
                        let _ = released.recv();
                    }
                })
            });
            let received = write.recv_timeout(Duration::from_secs(5));
            drop(write);
            let (id, response, release) =
                received.unwrap_or_else(|_| panic!("no reply was written to the agent"));
            let hub_free = hub.is_free();
            drop(release);
            let handled = agent_reader
                .join()
                .unwrap_or_else(|_| panic!("the request handler panicked"));
            assert!(hub_free, "the Hub lock was held during the reply write");
            assert!(handled, "the agent request was left unhandled");
            (id, response)
        })
    }

    #[test]
    fn a_declined_url_elicitation_is_written_after_the_locks_are_released() {
        let (hub, generation) = prompted_agy();
        let request = json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "elicitation/create",
            "params": {"mode": "url", "url": "https://example.com/sign-in", "message": "Sign in"},
        });
        let (id, response) = reply_with_a_stalled_write(&hub, generation, &request);
        assert_eq!(id, "7");
        assert_eq!(response, json!({"action": "decline"}));

        let store = hub.with(std::mem::take);
        let uid = store.key(AGY_SESSION);
        let notices = store
            .messages_after(uid, 0, 16)
            .messages
            .iter()
            .map(|message| serde_json::to_value(message).unwrap_or_default())
            .filter(|message| message["kind"] == "notice")
            .map(|message| message["text"].clone())
            .collect::<Vec<_>>();
        assert_eq!(notices, [json!("ACP URL-mode elicitation was declined")]);
        assert!(store.open_requests(uid).is_empty());
    }

    #[test]
    fn a_permission_request_refused_during_cancel_is_written_after_the_locks_are_released() {
        let (hub, generation) = prompted_agy();
        assert!(hub.with(|state| state.cancel_turn(state.exec("turn_1"))));
        let request = json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "session/request_permission",
            "params": {
                "toolCall": {"toolCallId": "call_1", "kind": "execute", "title": "touch probe"},
                "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
            },
        });
        let (id, response) = reply_with_a_stalled_write(&hub, generation, &request);
        assert_eq!(id, "8");
        assert_eq!(response, json!({"outcome": {"outcome": "cancelled"}}));

        let store = hub.with(std::mem::take);
        let uid = store.key(AGY_SESSION);
        assert!(store.open_requests(uid).is_empty());
    }

    #[test]
    fn an_agent_requests_json_is_kept_as_it_came_never_copied() {
        let (hub, generation) = prompted_agy();
        let command = "x".repeat(2 * 1024 * 1024);
        let command_sent = command.as_ptr();
        let mut permission = json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "session/request_permission",
            "params": {
                "toolCall": {"toolCallId": "call_1", "kind": "execute", "title": "run it",
                             "rawInput": {}},
                "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
            },
        });
        permission["params"]["toolCall"]["rawInput"]["command"] = Value::String(command);
        let context = "y".repeat(2 * 1024 * 1024);
        let context_sent = context.as_ptr();
        let mut form = json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "elicitation/create",
            "params": {"mode": "form", "message": "Name it", "requestedSchema": {"type": "object"}},
        });
        form["params"]["context"] = Value::String(context);
        for request in [permission, form] {
            assert!(handle_acp_request(&hub, generation, request, |_, _| {
                panic!("the agent request was refused")
            }));
        }

        let opened = hub.with(|store| store.open_requests(store.key(AGY_SESSION)));
        let kept = |index: usize, pointer: &str| {
            opened[index]
                .draft
                .input
                .pointer(pointer)
                .and_then(Value::as_str)
                .map(str::as_ptr)
        };
        assert_eq!(
            kept(0, "/command"),
            Some(command_sent),
            "the raw input was copied"
        );
        assert_eq!(
            kept(1, "/context"),
            Some(context_sent),
            "the form's params were copied"
        );
    }

    #[test]
    fn acp_updates_the_prompt_did_not_cause_leave_the_submission_unconfirmed() {
        let (hub, generation) = prompted_agy();
        for update in [
            json!({"sessionUpdate": "config_option_update", "configOptions": []}),
            json!({"sessionUpdate": "available_commands_update", "availableCommands": []}),
            json!({"sessionUpdate": "usage_update", "used": 0, "size": 1_048_576}),
            json!({"sessionUpdate": "session_info_update", "title": "Reply marker"}),
        ] {
            handle_acp_update(&hub, generation, &agy_update(&update));
            assert_eq!(turn_state(&hub), TurnState::Submitted, "{update}");
        }
        handle_acp_update(
            &hub,
            generation,
            &agy_update(&json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "ALPHA-731"},
            })),
        );
        assert_eq!(turn_state(&hub), TurnState::Running);
    }

    #[test]
    fn a_prompt_ended_by_an_exit_keeps_its_text_without_copying_it() {
        let (hub, generation) = prompted_agy();
        handle_acp_update(
            &hub,
            generation,
            &agy_update(&json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "ALPHA-731"},
            })),
        );
        let text_at = hub.with(|state| match state.projection(generation) {
            Some(ProviderProjection::Acp(turn)) => turn
                .prompt
                .as_ref()
                .map(|prompt| prompt.final_text.as_ptr()),
            _ => None,
        });

        hub.with(|state| settle_prompt_at_exit(state, generation, "agent exited"));

        let result = hub
            .with(|state| state.get_turn("turn_1").and_then(ExecView::result).cloned())
            .unwrap_or_else(|| panic!("turn_1 has no result"));
        assert_eq!(result.final_message(), Some("ALPHA-731"));
        assert_eq!(result.final_message().map(str::as_ptr), text_at);
    }

    #[test]
    fn acp_message_chunks_join_until_a_tool_call_interrupts_them() {
        let (hub, generation) = prompted_agy();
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
            handle_acp_update(&hub, generation, &agy_update(&update));
        }
        let store = hub.with(std::mem::take);
        let uid = store.key(AGY_SESSION);
        let messages = store
            .messages_after(uid, 0, 16)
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
        let mut store = ready_store("opencode");
        store.set_harness_spec(
            store.lease(store.key("opencode:thread-1")),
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
        let mut store = ready_store("agy");
        store.set_harness_spec(store.lease(store.key(AGY_SESSION)), Some(agy_spec()));
        store.set_requested_approvals(store.lease(store.key(AGY_SESSION)), ApprovalsMode::Ask);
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
    fn agy_home_scopes_launch_and_login_without_changing_the_stored_command() {
        let spec = agy_spec();
        let path = "/tmp/work profile";
        let mut env = std::collections::HashMap::new();
        let launch = crate::ops::acp_launch_spec("agy", &spec, Some(path), &mut env);
        assert_eq!(launch.command, ["agy", "acp", "--gemini-dir", path]);
        assert_eq!(env["AGY_CLI_FORCE_FILE_TOKEN_STORAGE"], "1");
        assert_eq!(
            crate::ops::login_hint("agy", &spec, Some(path)).as_deref(),
            Some(
                "GEMINI_HOME='/tmp/work profile' AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1 agy acp --gemini-dir '/tmp/work profile' --login"
            )
        );
        let mut env = std::collections::HashMap::new();
        let reset = crate::ops::acp_launch_spec("agy", &spec, None, &mut env);
        assert_eq!(reset.command, ["agy", "acp"]);
        assert!(env.is_empty());
        let mut store = ready_store("agy");
        let lease = store.lease(store.key(AGY_SESSION));
        store.set_harness_spec(lease, Some(spec));
        store.set_home(lease, Some(path.to_owned()));
        let session = store
            .get_session(AGY_SESSION)
            .unwrap_or_else(|| panic!("session missing"));
        assert_eq!(resume_command(&session), None);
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
