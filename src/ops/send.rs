use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::{Value, json};
use uuid::Uuid;

use super::LiveSession;
use crate::error::{Code, WithCode, fail};
use crate::protocol::{SessionRecord, SessionState};
use crate::providers::acp_runtime::AcpPrompt;
use crate::providers::claude::ClaudeProcess;
use crate::providers::codex::CodexConnection;
use crate::providers::codex_runtime::CodexStart;
use crate::providers::{AgentRuntime, ProviderProjection, sanitize_message};
use crate::server::rpc::{ActionHint, params_string};
use crate::server::{Daemon, test_pause};
use crate::state::{ExecLease, GenLease, LiveRuntime, SessionKey, State};

/// A short confirmation window covers the normal provider acknowledgement
/// without turning submission into observation. Expiry is a successful
/// `pending` receipt.
const SUBMISSION_CONFIRM_TIMEOUT: Duration = Duration::from_secs(5);

struct SteerDelivery<'a> {
    session: &'a SessionRecord,
    /// The execution the steer was sent to, as the operation found it.
    execution: ExecLease,
    attempt_id: &'a str,
    text: &'a str,
}

impl SteerDelivery<'_> {
    fn ended(&self) -> anyhow::Error {
        crate::error::coded(
            Code::NoActiveExecution,
            format!(
                "execution on Session {} ended before steer delivery",
                self.session.id
            ),
        )
    }
}

impl Daemon {
    pub(crate) fn submit_turn(&self, params: &Value) -> Result<Value> {
        let live = self.live_session(params_string(params, "session")?)?;
        self.submit_turn_to(live.key, &live.session, &live.runtime, params)
    }

    /// Accept the first prompt of a Session the caller launched, only for the
    /// generation `lease` names: a restart in between owns the Session now.
    pub(super) fn submit_initial_turn(&self, lease: GenLease, params: &Value) -> Result<Value> {
        let (current, session, runtime) = self.hub.with(|state| {
            (
                state.is_current(lease),
                state.session(lease.key()),
                state.live_runtime(lease.key()),
            )
        });
        let session = session.context("session not found").code(Code::NotFound)?;
        // Checked before the runtime: a replacement that is still starting
        // has no runtime yet, and this launch is stale all the same.
        if !current {
            return Err(crate::lifecycle::Refusal::Stale.into_error(&session.id));
        }
        let runtime = super::live_runtime(&session, runtime)?;
        self.submit_turn_to(lease.key(), &session, &runtime, params)
    }

    #[allow(clippy::too_many_lines)]
    fn submit_turn_to(
        &self,
        key: SessionKey,
        session: &SessionRecord,
        runtime: &LiveRuntime,
        params: &Value,
    ) -> Result<Value> {
        if session.state == SessionState::Blocked {
            fail!(SessionBlocked, "session blocked on input");
        }
        if matches!(session.state, SessionState::Busy | SessionState::Quiescing)
            || session.active_turn_id.is_some()
        {
            fail!(SessionBusy, "session already has an active turn");
        }
        if session.state != SessionState::Idle {
            fail!(
                SessionUnavailable,
                "session is unavailable in state {}",
                session.state
            );
        }
        let prompt = params_string(params, "prompt")?;
        if prompt.is_empty() {
            fail!(InvalidArgument, "prompt must not be empty");
        }
        let turn_id = format!("turn_{}", Uuid::new_v4().simple());
        let claude_uuid = matches!(*runtime.handle, AgentRuntime::Claude { .. })
            .then(|| Uuid::new_v4().to_string());
        test_pause("DLGT_TEST_PAUSE_BEFORE_SUBMIT_RESERVATION_MS");
        // A restart may have replaced the runtime captured above; the
        // lifecycle refuses a reservation for any generation but the one this
        // prompt will be written to. The execution and the provider's record
        // of the prompt it waits for become visible as one step, before the
        // transport write can begin.
        let (execution, acceptance_cursor) = self.hub.with(|state| {
            Self::accept_with_cursor(state, key, |state| {
                let execution = state.submit_turn(runtime.lease, &turn_id, None)?;
                match state.projection_mut(runtime.lease) {
                    Some(ProviderProjection::Claude(turns)) => {
                        turns.begin(execution, claude_uuid.as_deref().unwrap_or_default());
                    }
                    Some(ProviderProjection::Acp(acp_turn)) => acp_turn.begin(execution),
                    _ => {}
                }
                Ok(execution)
            })
        })?;
        // Build a receipt-safe snapshot before provider delivery. After the
        // delivery boundary, internal observation failures must degrade to a
        // pending receipt rather than erase idempotency and invite a retry.
        let fallback_public_session = self.public_session(key, session);
        let mut synchronously_confirmed = false;
        let mut window_spent = false;
        // One receipt window covers delivery and acknowledgement together.
        let receipt_deadline = Instant::now() + SUBMISSION_CONFIRM_TIMEOUT;
        let remaining = || receipt_deadline.saturating_duration_since(Instant::now());
        match runtime.handle.as_ref() {
            AgentRuntime::Codex { control, thread_id } => {
                // turn/start is answered only when Codex acknowledges the turn,
                // which can take longer than the receipt window. The request
                // runs on its own thread; past the window the receipt is
                // `pending` and that thread records the outcome when it comes.
                let (sender, outcome) = mpsc::channel();
                let starter = CodexStart {
                    hub: Arc::clone(&self.hub),
                    control: Arc::clone(control),
                    thread_id: thread_id.clone(),
                    execution,
                    prompt: prompt.to_owned(),
                };
                std::thread::Builder::new()
                    .name("dlgt-codex-turn-start".to_owned())
                    .spawn(move || {
                        let _ = sender.send(starter.run());
                    })
                    .context("failed to start Codex turn/start worker")?;
                match outcome.recv_timeout(remaining()) {
                    Ok(Ok(())) => synchronously_confirmed = true,
                    Ok(Err(error)) => return Err(error),
                    Err(_) => window_spent = true,
                }
            }
            AgentRuntime::Claude { process } => {
                test_pause("DLGT_TEST_PAUSE_BEFORE_CLAUDE_RESERVATION_MS");
                let uuid = claude_uuid.as_deref().unwrap_or_default();
                let delivered = process.send_user_within(uuid, prompt, remaining());
                if matches!(delivered, Ok(false)) {
                    window_spent = true;
                }
                if let Err(error) = delivered {
                    self.hub.with(|state| {
                        state.fail_execution(
                            execution,
                            "provider_error",
                            &sanitize_message(&error.to_string()),
                        )
                    });
                    return Err(crate::error::with_code(error, Code::SessionUnavailable));
                }
            }
            AgentRuntime::Acp {
                control,
                session_id: provider_session_id,
                ..
            } => {
                let worker = AcpPrompt {
                    hub: Arc::clone(&self.hub),
                    control: Arc::clone(control),
                    provider_session_id: provider_session_id.clone(),
                    execution,
                    prompt: prompt.to_owned(),
                };
                std::thread::Builder::new()
                    .name("dlgt-acp-session-prompt".to_owned())
                    .spawn(move || worker.run())
                    .context("failed to start ACP prompt worker")?;
            }
        }
        let confirmed = synchronously_confirmed
            || (!window_spent
                && self.wait_for_submission_confirmation(execution, receipt_deadline));
        let submission = if confirmed { "confirmed" } else { "pending" };
        let public_session = self
            .session(key)
            .map_or(fallback_public_session, |current| {
                self.public_session(key, &current)
            });
        let mut result = json!({
            "session": public_session,
            "execution_seq": execution.seq(),
            "cursor": acceptance_cursor,
            "submission": submission,
        });
        if submission == "pending" {
            result["hint"] =
                json!("provider confirmation has not arrived; do not resend with a new request_id");
            result["action"] = json!(format!("dlgt fetch {} --wait 25s", session.id));
        }
        if let Some(correlation_id) = params.get("correlation_id").and_then(Value::as_str)
            && !correlation_id.is_empty()
        {
            result["correlation_id"] = json!(correlation_id);
        }
        Ok(result)
    }

    /// Add a message to the execution that is already running. Never creates
    /// an execution, never queues work for later, and never interrupts.
    pub(crate) fn steer_turn(&self, params: &Value) -> Result<Value> {
        let LiveSession {
            key,
            session,
            runtime,
            execution,
        } = self.live_session(params_string(params, "session")?)?;
        let text = params_string(params, "prompt")?;
        if text.is_empty() {
            fail!(InvalidArgument, "prompt must not be empty");
        }
        match session.state {
            SessionState::Busy => {}
            SessionState::Blocked => fail!(SessionBlocked, "session blocked on input"),
            SessionState::Idle => fail!(
                NoActiveExecution,
                "Session {} has no running execution to steer; send the prompt without --steer",
                session.id
            ),
            other => fail!(
                SessionUnavailable,
                "session is unavailable in state {}",
                other.public_name()
            ),
        }
        if matches!(*runtime.handle, AgentRuntime::Acp { .. }) {
            return Err(ActionHint {
                message: "this harness cannot steer a running turn".to_owned(),
                action: format!(
                    "dlgt send {} --steer --interrupt --request-id <ID> -- <PROMPT>",
                    session.id
                ),
            }
            .into());
        }
        let execution = execution
            .with_context(|| format!("Session {} has no running execution to steer", session.id))
            .code(Code::NoActiveExecution)?;
        let attempt_id = Uuid::new_v4().to_string();
        let delivery = SteerDelivery {
            session: &session,
            execution,
            attempt_id: &attempt_id,
            text,
        };
        let cursor = match runtime.handle.as_ref() {
            AgentRuntime::Codex { control, thread_id } => {
                self.steer_codex(&delivery, control, thread_id)?
            }
            AgentRuntime::Claude { process } => self.steer_claude(&delivery, process)?,
            AgentRuntime::Acp { .. } => unreachable!("ACP steering returned UNSUPPORTED above"),
        };
        let current = self.session(key)?;
        Ok(json!({
            "session": self.public_session(key, &current),
            "execution_seq": execution.seq(),
            "steer": "accepted",
            "cursor": cursor,
        }))
    }

    /// Cancel the execution the Session runs and submit the prompt in its
    /// place, both through the leases taken as the request began: a restart
    /// in between owns the Session, and neither step reaches it.
    pub(crate) fn steer_interrupt(&self, params: &Value) -> Result<Value> {
        let LiveSession {
            key,
            session,
            runtime,
            execution,
        } = self.live_session(params_string(params, "session")?)?;
        if session.state == SessionState::Idle {
            fail!(
                NoActiveExecution,
                "Session {} has no running execution to interrupt",
                session.id
            );
        }
        if !matches!(
            session.state,
            SessionState::Busy | SessionState::Blocked | SessionState::Quiescing
        ) {
            fail!(
                SessionUnavailable,
                "session is unavailable in state {}",
                session.state.public_name()
            );
        }
        let execution = execution
            .context("Session has no active execution to interrupt")
            .code(Code::NoActiveExecution)?;
        let canceled =
            self.cancel_execution(&session, execution, Some(&runtime), Duration::from_secs(30))?;
        if canceled.get("canceled").and_then(Value::as_bool) != Some(true) {
            fail!(
                NoActiveExecution,
                "execution {} ended before it could be interrupted",
                execution.seq()
            );
        }
        let session = self.session(key)?;
        let mut result = self.submit_turn_to(key, &session, &runtime, params)?;
        result["canceled_execution_seq"] = json!(execution.seq());
        result["steer"] = json!("interrupted");
        Ok(result)
    }

    fn steer_codex(
        &self,
        delivery: &SteerDelivery<'_>,
        control: &CodexConnection,
        thread_id: &str,
    ) -> Result<String> {
        let provider_turn_id = self
            .hub
            .with(|state| {
                state
                    .execution_of(delivery.execution)?
                    .provider_turn_id()
                    .map(str::to_owned)
            })
            .with_context(|| {
                format!(
                    "session is unavailable: Codex has not acknowledged execution {} yet",
                    delivery.execution.seq()
                )
            })
            .code(Code::SessionUnavailable)?;
        let cursor = self.hub.with(|state| Self::begin_steer(state, delivery))?;
        let delivered = control.steer_turn(thread_id, &provider_turn_id, delivery.text);
        self.hub.with(|state| {
            state.finish_steer_attempt(
                delivery.execution,
                delivery.attempt_id,
                delivery.text,
                delivered.is_ok(),
            )
        });
        delivered.code(Code::SessionUnavailable)?;
        Ok(cursor)
    }

    fn steer_claude(
        &self,
        delivery: &SteerDelivery<'_>,
        process: &ClaudeProcess,
    ) -> Result<String> {
        let generation = delivery.execution.gen_lease();
        let cursor = self.hub.with(|state| {
            let accepts = state
                .projection(generation)
                .and_then(ProviderProjection::as_claude)
                .is_some_and(|turns| turns.accepts_steer(delivery.execution));
            if !accepts {
                return Err(delivery.ended());
            }
            let cursor = Self::begin_steer(state, delivery)?;
            if let Some(turns) = state
                .projection_mut(generation)
                .and_then(ProviderProjection::as_claude_mut)
            {
                turns.add_steer(delivery.attempt_id, delivery.text);
            }
            Ok(cursor)
        })?;
        if let Err(error) = process.send_user(delivery.attempt_id, delivery.text) {
            self.hub.with(|state| {
                state.finish_steer_attempt(
                    delivery.execution,
                    delivery.attempt_id,
                    delivery.text,
                    false,
                );
                if let Some(turns) = state
                    .projection_mut(generation)
                    .and_then(ProviderProjection::as_claude_mut)
                {
                    turns.discard_without_record(delivery.attempt_id);
                }
            });
            return Err(crate::error::with_code(error, Code::SessionUnavailable));
        }
        Ok(cursor)
    }

    /// Claim the running execution for a steer and position the caller's
    /// cursor before it.
    fn begin_steer(state: &mut State, delivery: &SteerDelivery<'_>) -> Result<String> {
        if !state.execution_is_current(delivery.execution) {
            return Err(delivery.ended());
        }
        let ((), cursor) = Self::accept_with_cursor(state, delivery.execution.key(), |state| {
            if state.begin_steer_attempt(delivery.execution, delivery.attempt_id, delivery.text) {
                Ok(())
            } else {
                Err(delivery.ended())
            }
        })?;
        Ok(cursor)
    }

    /// Whether the provider acknowledged the accepted execution before
    /// `deadline`. An execution that ended or disappeared first is
    /// unconfirmed.
    fn wait_for_submission_confirmation(&self, execution: ExecLease, deadline: Instant) -> bool {
        self.hub
            .wait_until(deadline, |state| {
                let Some(execution) = state.execution_of(execution) else {
                    return Some(false);
                };
                if execution.started_at_ms().is_some() {
                    return Some(true);
                }
                execution.state().is_terminal().then_some(false)
            })
            .unwrap_or(false)
    }
}
