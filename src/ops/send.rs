use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::error::{Code, WithCode, fail};
use crate::protocol::{SessionRecord, SessionState, TurnRecord};
use crate::providers::acp_runtime::AcpPrompt;
use crate::providers::claude::{ClaudeProcess, ClaudeTurns};
use crate::providers::codex::CodexConnection;
use crate::providers::codex_runtime::CodexStart;
use crate::providers::{AgentRuntime, sanitize_message};
use crate::server::rpc::{ActionHint, params_string};
use crate::server::{Daemon, test_pause};

/// A short confirmation window covers the normal provider acknowledgement
/// without turning submission into observation. Expiry is a successful
/// `pending` receipt.
const SUBMISSION_CONFIRM_TIMEOUT: Duration = Duration::from_secs(5);

struct SteerDelivery<'a> {
    session: &'a SessionRecord,
    turn: &'a TurnRecord,
    runtime_generation: u64,
    attempt_id: &'a str,
    text: &'a str,
}

impl Daemon {
    #[allow(clippy::too_many_lines)]
    pub(crate) fn submit_turn(&self, params: &Value) -> Result<Value> {
        self.submit_turn_to(params, None)
    }

    /// Accept a prompt for the live runtime, or only for `generation` when the
    /// caller launched that runtime itself and must not reach a replacement.
    #[allow(clippy::too_many_lines)]
    pub(super) fn submit_turn_to(&self, params: &Value, generation: Option<u64>) -> Result<Value> {
        let (session, runtime) = self.live_session(params_string(params, "session")?)?;
        if generation.is_some_and(|generation| generation != runtime.generation()) {
            return Err(crate::lifecycle::Refusal::Stale.into_error(&session.id));
        }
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
        let claude_uuid = matches!(runtime.as_ref(), AgentRuntime::Claude { .. })
            .then(|| Uuid::new_v4().to_string());
        test_pause("DLGT_TEST_PAUSE_BEFORE_SUBMIT_RESERVATION_MS");
        // A restart may have replaced the runtime captured above. Reserve the
        // execution only for the generation this prompt will be written to.
        let (turn, acceptance_cursor) = match runtime.as_ref() {
            AgentRuntime::Codex { .. } => {
                // The reservation is for the runtime captured above; a
                // restart in between makes the lifecycle refuse it as stale.
                let store = self.lock_store()?;
                let acceptance_cursor = Self::acceptance_cursor(&store, &session.id)?;
                let turn = store.submit_turn(
                    &turn_id,
                    &session.id,
                    runtime.generation(),
                    prompt,
                    false,
                )?;
                (turn, acceptance_cursor)
            }
            AgentRuntime::Claude { turns, .. } => {
                // Keep the established turns-then-store lock order. The unread
                // prompt reservation and active execution become visible as a
                // single operation before the transport write can begin.
                let mut turns = turns
                    .lock()
                    .map_err(|_| anyhow!("Claude turn lock poisoned"))?;
                // The reservation is for the runtime captured above; a
                // restart in between makes the lifecycle refuse it as stale.
                let store = self.lock_store()?;
                let acceptance_cursor = Self::acceptance_cursor(&store, &session.id)?;
                let turn = store.submit_turn(
                    &turn_id,
                    &session.id,
                    runtime.generation(),
                    prompt,
                    false,
                )?;
                test_pause("DLGT_TEST_PAUSE_BEFORE_CLAUDE_RESERVATION_MS");
                turns.begin(claude_uuid.as_deref().unwrap_or_default());
                (turn, acceptance_cursor)
            }
            AgentRuntime::Acp { turn: acp_turn, .. } => {
                let mut acp_turn = acp_turn
                    .lock()
                    .map_err(|_| anyhow!("ACP turn state lock poisoned"))?;
                let store = self.lock_store()?;
                let acceptance_cursor = Self::acceptance_cursor(&store, &session.id)?;
                let turn = store.submit_turn(
                    &turn_id,
                    &session.id,
                    runtime.generation(),
                    prompt,
                    false,
                )?;
                acp_turn.begin(&turn_id, turn.execution_seq);
                (turn, acceptance_cursor)
            }
        };
        // Build a receipt-safe snapshot before provider delivery. After the
        // delivery boundary, internal observation failures must degrade to a
        // pending receipt rather than erase idempotency and invite a retry.
        let fallback_public_session = self.public_session(&session)?;
        let mut synchronously_confirmed = false;
        let mut window_spent = false;
        // One receipt window covers delivery and acknowledgement together.
        let receipt_deadline = Instant::now() + SUBMISSION_CONFIRM_TIMEOUT;
        let remaining = || receipt_deadline.saturating_duration_since(Instant::now());
        match runtime.as_ref() {
            AgentRuntime::Codex {
                control, thread_id, ..
            } => {
                // turn/start is answered only when Codex acknowledges the turn,
                // which can take longer than the receipt window. The request
                // runs on its own thread; past the window the receipt is
                // `pending` and that thread records the outcome when it comes.
                let (sender, outcome) = mpsc::channel();
                let starter = CodexStart {
                    store: Arc::clone(&self.store),
                    control: Arc::clone(control),
                    thread_id: thread_id.clone(),
                    turn_id: turn_id.clone(),
                    generation: runtime.generation(),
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
            AgentRuntime::Claude { process, .. } => {
                let uuid = claude_uuid.as_deref().unwrap_or_default();
                let delivered = process.send_user_within(uuid, prompt, remaining());
                if matches!(delivered, Ok(false)) {
                    window_spent = true;
                }
                if let Err(error) = delivered {
                    self.lock_store()?.fail_execution(
                        &turn_id,
                        runtime.generation(),
                        "provider_error",
                        &sanitize_message(&error.to_string()),
                    );
                    return Err(crate::error::with_code(error, Code::SessionUnavailable));
                }
            }
            AgentRuntime::Acp {
                control,
                session_id: provider_session_id,
                turn: acp_turn,
                ..
            } => {
                let worker = AcpPrompt {
                    store: Arc::clone(&self.store),
                    control: Arc::clone(control),
                    provider_session_id: provider_session_id.clone(),
                    session_id: session.id.clone(),
                    turn_id: turn_id.clone(),
                    generation: runtime.generation(),
                    turn: Arc::clone(acp_turn),
                    submission_changed: Arc::clone(&self.submission_changed),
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
                && self
                    .wait_for_submission_confirmation(&turn_id, receipt_deadline)
                    .unwrap_or(false));
        let submission = if confirmed { "confirmed" } else { "pending" };
        let public_session = self
            .resolve_session(&session.id)
            .and_then(|current| self.public_session(&current))
            .unwrap_or(fallback_public_session);
        let mut result = json!({
            "session": public_session,
            "execution_seq": turn.execution_seq,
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
        let (session, runtime) = self.live_session(params_string(params, "session")?)?;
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
        if matches!(runtime.as_ref(), AgentRuntime::Acp { .. }) {
            return Err(ActionHint {
                message: "this harness cannot steer a running turn".to_owned(),
                action: format!(
                    "dlgt send {} --steer --interrupt --request-id <ID> -- <PROMPT>",
                    session.id
                ),
            }
            .into());
        }
        let turn = session
            .active_turn_id
            .as_deref()
            .and_then(|id| self.lock_store().ok()?.get_turn(id))
            .with_context(|| format!("Session {} has no running execution to steer", session.id))
            .code(Code::NoActiveExecution)?;
        let runtime_generation = runtime.generation();
        let attempt_id = Uuid::new_v4().to_string();
        let delivery = SteerDelivery {
            session: &session,
            turn: &turn,
            runtime_generation,
            attempt_id: &attempt_id,
            text,
        };
        let cursor = match runtime.as_ref() {
            AgentRuntime::Codex {
                control, thread_id, ..
            } => self.steer_codex(&delivery, control, thread_id)?,
            AgentRuntime::Claude {
                process,
                turns: turn_state,
                ..
            } => self.steer_claude(&delivery, process, turn_state)?,
            AgentRuntime::Acp { .. } => unreachable!("ACP steering returned UNSUPPORTED above"),
        };
        let current = self.resolve_session(&session.id)?;
        Ok(json!({
            "session": self.public_session(&current)?,
            "execution_seq": turn.execution_seq,
            "steer": "accepted",
            "cursor": cursor,
        }))
    }

    pub(crate) fn steer_interrupt(&self, params: &Value) -> Result<Value> {
        let (session, _) = self.live_session(params_string(params, "session")?)?;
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
        let old_turn = session
            .active_turn_id
            .as_deref()
            .and_then(|id| self.lock_store().ok()?.get_turn(id))
            .context("Session has no active execution to interrupt")
            .code(Code::NoActiveExecution)?;
        let canceled = self.cancel_session(&json!({
            "session":session.id,
            "timeout_ms":30_000,
        }))?;
        if canceled.get("canceled").and_then(Value::as_bool) != Some(true) {
            fail!(
                NoActiveExecution,
                "execution {} ended before it could be interrupted",
                old_turn.execution_seq
            );
        }
        let mut result = self.submit_turn(params)?;
        result["canceled_execution_seq"] = json!(old_turn.execution_seq);
        result["steer"] = json!("interrupted");
        Ok(result)
    }

    fn steer_codex(
        &self,
        delivery: &SteerDelivery<'_>,
        control: &CodexConnection,
        thread_id: &str,
    ) -> Result<String> {
        let provider_turn_id = delivery
            .turn
            .provider_turn_id
            .as_deref()
            .with_context(|| {
                format!(
                    "session is unavailable: Codex has not acknowledged execution {} yet",
                    delivery.turn.execution_seq
                )
            })
            .code(Code::SessionUnavailable)?;
        let cursor = {
            let store = self.lock_store()?;
            if !store.execution_is_current(
                &delivery.session.id,
                delivery.runtime_generation,
                &delivery.turn.id,
                delivery.turn.execution_seq,
            ) {
                fail!(
                    NoActiveExecution,
                    "execution on Session {} ended before steer delivery",
                    delivery.session.id
                );
            }
            let cursor = Self::acceptance_cursor(&store, &delivery.session.id)?;
            if !store.begin_steer_attempt(
                &delivery.session.id,
                delivery.runtime_generation,
                &delivery.turn.id,
                delivery.turn.execution_seq,
                delivery.attempt_id,
                delivery.text,
            ) {
                fail!(
                    NoActiveExecution,
                    "execution on Session {} ended before steer delivery",
                    delivery.session.id
                );
            }
            cursor
        };
        let delivered = control.steer_turn(thread_id, provider_turn_id, delivery.text);
        self.lock_store()?.finish_steer_attempt(
            &delivery.session.id,
            delivery.runtime_generation,
            delivery.attempt_id,
            delivery.text,
            delivered.is_ok(),
        );
        delivered.code(Code::SessionUnavailable)?;
        Ok(cursor)
    }

    fn steer_claude(
        &self,
        delivery: &SteerDelivery<'_>,
        process: &ClaudeProcess,
        turn_state: &Arc<Mutex<ClaudeTurns>>,
    ) -> Result<String> {
        let mut turns = turn_state
            .lock()
            .map_err(|_| anyhow!("Claude turn lock poisoned"))?;
        let store = self.lock_store()?;
        if !store.execution_is_current(
            &delivery.session.id,
            delivery.runtime_generation,
            &delivery.turn.id,
            delivery.turn.execution_seq,
        ) {
            fail!(
                NoActiveExecution,
                "execution on Session {} ended before steer delivery",
                delivery.session.id
            );
        }
        let cursor = Self::acceptance_cursor(&store, &delivery.session.id)?;
        if !store.begin_steer_attempt(
            &delivery.session.id,
            delivery.runtime_generation,
            &delivery.turn.id,
            delivery.turn.execution_seq,
            delivery.attempt_id,
            delivery.text,
        ) {
            fail!(
                NoActiveExecution,
                "execution on Session {} ended before steer delivery",
                delivery.session.id
            );
        }
        turns.add_steer(delivery.attempt_id, delivery.text);
        drop(store);
        drop(turns);
        if let Err(error) = process.send_user(delivery.attempt_id, delivery.text) {
            let mut turns = turn_state
                .lock()
                .map_err(|_| anyhow!("Claude turn lock poisoned"))?;
            self.lock_store()?.finish_steer_attempt(
                &delivery.session.id,
                delivery.runtime_generation,
                delivery.attempt_id,
                delivery.text,
                false,
            );
            turns.discard_without_record(delivery.attempt_id);
            return Err(crate::error::with_code(error, Code::SessionUnavailable));
        }
        Ok(cursor)
    }

    fn wait_for_submission_confirmation(&self, turn_id: &str, deadline: Instant) -> Result<bool> {
        let mut store = self.lock_store()?;
        loop {
            let turn = store
                .get_turn(turn_id)
                .context("accepted turn disappeared before provider confirmation")?;
            if turn.started_at_ms.is_some() {
                return Ok(true);
            }
            if turn.state.is_terminal() {
                return Ok(false);
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            let (next, timeout) = self
                .submission_changed
                .wait_timeout(store, deadline.saturating_duration_since(now))
                .map_err(|_| anyhow!("session store lock poisoned"))?;
            store = next;
            if timeout.timed_out() {
                return Ok(store
                    .get_turn(turn_id)
                    .is_some_and(|turn| turn.started_at_ms.is_some()));
            }
        }
    }
}
