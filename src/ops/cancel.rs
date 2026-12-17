use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::{Value, json};

use super::public_result;
use crate::error::{Code, WithCode, fail};
use crate::protocol::{SessionRecord, SessionState, TurnState};
use crate::providers::acp::AcpConnection;
use crate::providers::claude::ClaudeProcess;
use crate::providers::codex::CodexConnection;
use crate::providers::{AgentRuntime, ProviderProjection, sanitize_message};
use crate::requests::ProviderRequest;
use crate::server::rpc::params_string;
use crate::server::{Daemon, test_pause};
use crate::state::{ExecLease, ExecView, Hub, LiveRuntime, State};

/// How long a provider gets to acknowledge a control request it normally
/// answers at once.
const CLAUDE_CONTROL_TIMEOUT: Duration = Duration::from_secs(10);

impl Daemon {
    pub(crate) fn cancel_session(&self, params: &Value) -> Result<Value> {
        let selector = params_string(params, "session")?;
        // The cancel acts on the execution it found here, with the process
        // of the generation that runs it: whatever replaces either meanwhile
        // is never canceled by it.
        let (session, runtime, execution) = self
            .hub
            .with(|state| {
                let key = state.resolve(selector)?;
                let execution = state
                    .gen_lease(key)
                    .and_then(|lease| state.active_execution(lease));
                Some((state.session(key)?, state.live_runtime(key), execution))
            })
            .with_context(|| format!("session not found: {selector}"))
            .code(Code::NotFound)?;
        let Some(execution) = execution else {
            return Ok(json!({
                "session_id": session.id,
                "canceled": false,
                "reason": "NO_ACTIVE_WORK",
            }));
        };
        let timeout_ms = params
            .get("timeout_ms")
            .and_then(Value::as_u64)
            .unwrap_or(30_000);
        self.cancel_execution(
            &session,
            execution,
            runtime.as_ref(),
            Duration::from_millis(timeout_ms),
        )
    }

    /// Cancel the execution `execution` names through `runtime`, the process
    /// of its generation, and wait up to `timeout` for the cancel to settle.
    pub(super) fn cancel_execution(
        &self,
        session: &SessionRecord,
        execution: ExecLease,
        runtime: Option<&LiveRuntime>,
        timeout: Duration,
    ) -> Result<Value> {
        let deadline = Instant::now() + timeout;
        let state_of = || {
            self.hub
                .with(|state| state.execution_of(execution).map(ExecView::state))
                .context("captured execution disappeared while cancellation was in progress")
        };
        if state_of()?.is_active()
            && let Err(error) = self.interrupt_execution(session, execution, runtime)
            && !state_of()?.is_terminal()
        {
            return Err(error);
        }
        loop {
            let settled = self.hub.with(|state| {
                if !state.cancel_execution_complete(execution) {
                    return Ok(None);
                }
                // The result is rendered once the lock is released.
                let result = state
                    .execution_of(execution)
                    .and_then(ExecView::result)
                    .cloned()
                    .context("captured execution disappeared while cancellation was in progress")?;
                Ok::<_, anyhow::Error>(Some(result))
            })?;
            if let Some(result) = settled {
                let current = self.session(execution.key())?;
                return Ok(json!({
                    "session": self.public_session(execution.key(), &current),
                    "canceled": result.status() == TurnState::Canceled,
                    "result": public_result(&result),
                }));
            }
            if Instant::now() >= deadline {
                fail!(
                    CancelTimeout,
                    "cancellation continues for execution {}",
                    execution.seq()
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Record the cancel intent, close pending Requests, and ask the provider
    /// to interrupt. The Session returns to idle only when the provider
    /// reports the interrupted execution's result.
    fn interrupt_execution(
        &self,
        session: &SessionRecord,
        execution: ExecLease,
        runtime: Option<&LiveRuntime>,
    ) -> Result<()> {
        let runtime = runtime
            .filter(|runtime| runtime.lease == execution.gen_lease())
            .with_context(|| format!("session is not active: {}", session.id))
            .code(Code::SessionUnavailable)?;
        match runtime.handle.as_ref() {
            AgentRuntime::Codex { control, thread_id } => {
                self.interrupt_codex(execution, Arc::clone(control), thread_id.clone())
            }
            AgentRuntime::Claude { process } => {
                self.interrupt_claude(execution, Arc::clone(process))
            }
            AgentRuntime::Acp {
                control,
                session_id: provider_session_id,
                ..
            } => self.interrupt_acp(execution, control, provider_session_id),
        }
    }

    fn interrupt_codex(
        &self,
        execution: ExecLease,
        control: Arc<CodexConnection>,
        thread_id: String,
    ) -> Result<()> {
        self.hub.with(|state| claim_cancel(state, execution, 1))?;
        let hub = Arc::clone(&self.hub);
        std::thread::Builder::new()
            .name("dlgt-codex-cancel".to_owned())
            .spawn(move || {
                loop {
                    let polled = hub.with(|state| {
                        cancel_target_is_current(state, execution)
                            .then(|| {
                                state.execution_of(execution).map(|execution| {
                                    execution.provider_turn_id().map(str::to_owned)
                                })
                            })
                            .flatten()
                    });
                    let Some(provider_turn_id) = polled else {
                        return;
                    };
                    if let Some(provider_turn_id) = provider_turn_id {
                        if let Err(error) = control.interrupt_turn(&thread_id, &provider_turn_id) {
                            fail_cancelled_turn(&hub, execution, &error.to_string());
                            control.force_stop();
                            return;
                        }
                        hub.with(|state| {
                            if state.finish_cancel_control(execution) {
                                let _ =
                                    state.settle_canceled_turn(execution, Some(&provider_turn_id));
                            }
                        });
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(25));
                }
            })
            .context("failed to start Codex cancellation worker")?;
        Ok(())
    }

    fn interrupt_claude(&self, execution: ExecLease, process: Arc<ClaudeProcess>) -> Result<()> {
        let generation = execution.gen_lease();
        // Steers are refused from the snapshot until the cancel is recorded,
        // so each one is either withdrawn with the snapshot or never written.
        let snapshot = self.hub.with(|state| {
            if !state.execution_can_cancel(execution) {
                return None;
            }
            state
                .projection_mut(generation)
                .and_then(ProviderProjection::as_claude_mut)
                .and_then(|turns| turns.claim_cancel(execution))
        });
        let Some((claim, unread)) = snapshot else {
            fail!(
                NoActiveExecution,
                "turn is already terminal or no longer active"
            );
        };
        test_pause("DLGT_TEST_PAUSE_AFTER_CANCEL_SNAPSHOT_MS");
        self.hub.with(|state| {
            let claimed = claim_cancel(state, execution, unread.len() + 1);
            if let Some(turns) = state
                .projection_mut(generation)
                .and_then(ProviderProjection::as_claude_mut)
            {
                turns.release_cancel(claim);
            }
            claimed
        })?;
        let hub = Arc::clone(&self.hub);
        std::thread::Builder::new()
            .name("dlgt-claude-cancel".to_owned())
            .spawn(move || {
                let current = || hub.with(|state| cancel_target_is_current(state, execution));
                for message in unread {
                    if !current() {
                        return;
                    }
                    let request = json!({
                        "subtype": "cancel_async_message",
                        "message_uuid": message.uuid,
                    });
                    let response = process.control(&request, CLAUDE_CONTROL_TIMEOUT);
                    let Ok(response) = response else {
                        fail_cancelled_turn(
                            &hub,
                            execution,
                            "Claude rejected or timed out a cancel control",
                        );
                        process.force_stop();
                        return;
                    };
                    let withdrawn =
                        response.get("cancelled").and_then(Value::as_bool) == Some(true);
                    hub.with(|state| {
                        if withdrawn {
                            state.with_projection(
                                generation,
                                ProviderProjection::as_claude_mut,
                                |state, turns| turns.discard(state, execution, &message.uuid),
                            );
                        }
                        state.finish_cancel_control(execution)
                    });
                }
                if !current() {
                    return;
                }
                if process
                    .control(&json!({"subtype": "interrupt"}), CLAUDE_CONTROL_TIMEOUT)
                    .is_err()
                {
                    fail_cancelled_turn(
                        &hub,
                        execution,
                        "Claude rejected or timed out the interrupt control",
                    );
                    process.force_stop();
                    return;
                }
                hub.with(|state| {
                    state.finish_cancel_control(execution);
                    settle_claude_cancel(state, execution);
                });
            })
            .context("failed to start Claude cancellation worker")?;
        Ok(())
    }

    fn interrupt_acp(
        &self,
        execution: ExecLease,
        control: &AcpConnection,
        provider_session_id: &str,
    ) -> Result<()> {
        let permissions = self.hub.with(|state| {
            let permissions = state
                .pending_requests(execution.key())
                .into_iter()
                .filter(|request| {
                    matches!(
                        &request.draft.provider,
                        ProviderRequest::AcpPermission { .. }
                    )
                })
                .collect::<Vec<_>>();
            claim_cancel(state, execution, permissions.len() + 1)?;
            Ok::<_, anyhow::Error>(permissions)
        })?;

        for permission in permissions {
            if let Err(error) = control.respond_server_request(
                &permission.draft.provider_key,
                &json!({"outcome":{"outcome":"cancelled"}}),
            ) {
                fail_cancelled_turn(&self.hub, execution, &error.to_string());
                control.force_stop();
                return Err(crate::error::with_code(error, Code::SessionUnavailable));
            }
            self.hub
                .with(|state| state.finish_cancel_control(execution));
        }

        if let Err(error) = control.cancel_prompt(provider_session_id) {
            fail_cancelled_turn(&self.hub, execution, &error.to_string());
            control.force_stop();
            return Err(crate::error::with_code(error, Code::SessionUnavailable));
        }
        self.hub
            .with(|state| state.finish_cancel_control(execution));
        Ok(())
    }
}

/// Record the cancel of `execution` with the number of provider controls it
/// still has to dispatch.
fn claim_cancel(state: &mut State, execution: ExecLease, controls: usize) -> Result<()> {
    if !state.execution_can_cancel(execution) || !state.cancel_execution(execution, controls) {
        fail!(
            NoActiveExecution,
            "turn is already terminal or no longer active"
        );
    }
    Ok(())
}

/// The cancel of `execution` still owns its Session: that execution is still
/// the active one of its generation, being canceled.
fn cancel_target_is_current(state: &State, execution: ExecLease) -> bool {
    state.execution_owns_session(execution)
        && state
            .lifecycle_of(execution.gen_lease())
            .is_some_and(|lifecycle| lifecycle.public_state() == SessionState::Quiescing)
}

fn fail_cancelled_turn(hub: &Hub, execution: ExecLease, message: &str) {
    hub.with(|state| state.fail_execution(execution, "cancel_failed", &sanitize_message(message)));
}

/// Settle the execution a Claude cancel interrupted, while that cancel still
/// owns the Session and once nothing is left to wait for.
fn settle_claude_cancel(state: &mut State, execution: ExecLease) {
    if !cancel_target_is_current(state, execution) {
        return;
    }
    state.with_projection(
        execution.gen_lease(),
        ProviderProjection::as_claude_mut,
        |state, turns| {
            let _ = turns.settle(state);
        },
    );
}

pub(crate) fn spawn_claude_cancel_control(
    hub: Arc<Hub>,
    process: Arc<ClaudeProcess>,
    execution: ExecLease,
) {
    let _ = std::thread::Builder::new()
        .name("dlgt-claude-late-cancel".to_owned())
        .spawn(move || {
            let current = || hub.with(|state| cancel_target_is_current(state, execution));
            if !current() {
                hub.with(|state| state.finish_cancel_control(execution));
                return;
            }
            if let Err(error) =
                process.control(&json!({"subtype": "interrupt"}), CLAUDE_CONTROL_TIMEOUT)
            {
                fail_cancelled_turn(&hub, execution, &error.to_string());
                process.force_stop();
                return;
            }
            hub.with(|state| {
                state.finish_cancel_control(execution);
                settle_claude_cancel(state, execution);
            });
        });
}
