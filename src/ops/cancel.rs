use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::{Value, json};

use super::public_result;
use crate::error::{Code, fail};
use crate::protocol::{SessionRecord, SessionState, TurnRecord, TurnState};
use crate::providers::acp::AcpConnection;
use crate::providers::claude::ClaudeProcess;
use crate::providers::codex::CodexConnection;
use crate::providers::{AgentRuntime, ProviderProjection, sanitize_message};
use crate::requests::ProviderRequest;
use crate::server::rpc::params_string;
use crate::server::{Daemon, test_pause};
use crate::state::{Hub, SessionKey, State};

/// How long a provider gets to acknowledge a control request it normally
/// answers at once.
const CLAUDE_CONTROL_TIMEOUT: Duration = Duration::from_secs(10);

impl Daemon {
    pub(crate) fn cancel_session(&self, params: &Value) -> Result<Value> {
        let (key, session) = self.resolve_session(params_string(params, "session")?)?;
        let Some(turn_id) = session.active_turn_id.clone() else {
            return Ok(json!({
                "session_id": session.id,
                "canceled": false,
                "reason": "NO_ACTIVE_WORK",
            }));
        };
        let captured = self.resolve_turn(&turn_id)?;
        let timeout_ms = params
            .get("timeout_ms")
            .and_then(Value::as_u64)
            .unwrap_or(30_000);
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        if captured.state.is_active()
            && let Err(error) = self.interrupt_turn(key, &session, &turn_id)
            && !self.resolve_turn(&turn_id)?.state.is_terminal()
        {
            return Err(error);
        }
        loop {
            let current = self.session(key)?;
            let (turn, settled) = self.hub.with(|state| -> Result<_> {
                Ok((
                    state.get_turn(&turn_id).cloned().context(
                        "captured execution disappeared while cancellation was in progress",
                    )?,
                    state.cancel_execution_complete(&turn_id),
                ))
            })?;
            if settled {
                return Ok(json!({
                    "session": self.public_session(key, &current),
                    "canceled": turn.state == TurnState::Canceled,
                    "result": public_result(&turn),
                }));
            }
            if Instant::now() >= deadline {
                fail!(
                    CancelTimeout,
                    "cancellation continues for execution {turn_id}"
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Record the cancel intent, close pending Requests, and ask the provider
    /// to interrupt. The Session returns to idle only when the provider
    /// reports the interrupted turn's result.
    fn interrupt_turn(
        &self,
        key: SessionKey,
        session: &SessionRecord,
        turn_id: &str,
    ) -> Result<()> {
        let runtime = self.runtime(key, session)?;
        let turn = self.resolve_turn(turn_id)?;
        let runtime_generation = runtime.generation;
        match runtime.handle.as_ref() {
            AgentRuntime::Codex { control, thread_id } => self.interrupt_codex_turn(
                key,
                session,
                &turn,
                Arc::clone(control),
                thread_id.clone(),
                runtime_generation,
            ),
            AgentRuntime::Claude { process } => self.interrupt_claude_turn(
                key,
                session,
                &turn,
                Arc::clone(process),
                runtime_generation,
            ),
            AgentRuntime::Acp {
                control,
                session_id: provider_session_id,
                ..
            } => self.interrupt_acp_turn(
                key,
                session,
                &turn,
                control,
                provider_session_id,
                runtime_generation,
            ),
        }
    }

    fn interrupt_codex_turn(
        &self,
        key: SessionKey,
        session: &SessionRecord,
        turn: &TurnRecord,
        control: Arc<CodexConnection>,
        thread_id: String,
        runtime_generation: u64,
    ) -> Result<()> {
        let turn_id = turn.id.as_str();
        if turn.state == TurnState::Canceled && session.state == SessionState::Quiescing {
            return Ok(());
        }
        self.hub
            .with(|state| claim_cancel(state, key, turn, runtime_generation, 1))?;
        let hub = Arc::clone(&self.hub);
        let turn_id = turn_id.to_owned();
        std::thread::Builder::new()
            .name("dlgt-codex-cancel".to_owned())
            .spawn(move || {
                loop {
                    let polled = hub.with(|state| {
                        cancel_target_is_current(state, key, &turn_id, runtime_generation)
                            .then(|| {
                                state
                                    .get_turn(&turn_id)
                                    .map(|turn| turn.provider_turn_id.clone())
                            })
                            .flatten()
                    });
                    let Some(provider_turn_id) = polled else {
                        return;
                    };
                    if let Some(provider_turn_id) = provider_turn_id {
                        if let Err(error) = control.interrupt_turn(&thread_id, &provider_turn_id) {
                            fail_cancelled_turn(
                                &hub,
                                &turn_id,
                                runtime_generation,
                                &error.to_string(),
                            );
                            control.force_stop();
                            return;
                        }
                        hub.with(|state| {
                            if state.finish_cancel_control(&turn_id) {
                                let _ =
                                    state.settle_canceled_turn(&turn_id, Some(&provider_turn_id));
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

    fn interrupt_claude_turn(
        &self,
        key: SessionKey,
        session: &SessionRecord,
        turn: &TurnRecord,
        process: Arc<ClaudeProcess>,
        runtime_generation: u64,
    ) -> Result<()> {
        let turn_id = turn.id.as_str();
        if turn.state == TurnState::Canceled && session.state == SessionState::Quiescing {
            return Ok(());
        }
        // Steers are refused from the snapshot until the cancel is recorded,
        // so each one is either withdrawn with the snapshot or never written.
        let snapshot = self.hub.with(|state| {
            if !state.execution_can_cancel(key, runtime_generation, turn_id, turn.execution_seq) {
                return None;
            }
            state
                .projection_mut(key, runtime_generation)
                .and_then(ProviderProjection::as_claude_mut)
                .map(|turns| turns.claim_cancel(turn.execution_seq))
        });
        let Some((claim, unread)) = snapshot else {
            fail!(
                NoActiveExecution,
                "turn is already terminal or no longer active"
            );
        };
        test_pause("DLGT_TEST_PAUSE_AFTER_CANCEL_SNAPSHOT_MS");
        self.hub.with(|state| {
            let claimed = claim_cancel(state, key, turn, runtime_generation, unread.len() + 1);
            if let Some(turns) = state
                .projection_mut(key, runtime_generation)
                .and_then(ProviderProjection::as_claude_mut)
            {
                turns.release_cancel(claim);
            }
            claimed
        })?;
        let hub = Arc::clone(&self.hub);
        let turn_id = turn_id.to_owned();
        std::thread::Builder::new()
            .name("dlgt-claude-cancel".to_owned())
            .spawn(move || {
                let current = || {
                    hub.with(|state| {
                        cancel_target_is_current(state, key, &turn_id, runtime_generation)
                    })
                };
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
                            &turn_id,
                            runtime_generation,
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
                                key,
                                runtime_generation,
                                ProviderProjection::as_claude_mut,
                                |state, turns| {
                                    turns.discard(state, key, runtime_generation, &message.uuid);
                                },
                            );
                        }
                        state.finish_cancel_control(&turn_id)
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
                        &turn_id,
                        runtime_generation,
                        "Claude rejected or timed out the interrupt control",
                    );
                    process.force_stop();
                    return;
                }
                hub.with(|state| {
                    state.finish_cancel_control(&turn_id);
                    settle_claude_cancel(state, key, &turn_id, runtime_generation);
                });
            })
            .context("failed to start Claude cancellation worker")?;
        Ok(())
    }

    fn interrupt_acp_turn(
        &self,
        key: SessionKey,
        session: &SessionRecord,
        turn: &TurnRecord,
        control: &AcpConnection,
        provider_session_id: &str,
        runtime_generation: u64,
    ) -> Result<()> {
        let turn_id = turn.id.as_str();
        if turn.state == TurnState::Canceled && session.state == SessionState::Quiescing {
            return Ok(());
        }
        let permissions = self.hub.with(|state| {
            let permissions = state
                .pending_requests(key)
                .into_iter()
                .filter(|request| {
                    matches!(
                        &request.draft.provider,
                        ProviderRequest::AcpPermission { .. }
                    )
                })
                .collect::<Vec<_>>();
            claim_cancel(state, key, turn, runtime_generation, permissions.len() + 1)?;
            Ok::<_, anyhow::Error>(permissions)
        })?;

        for permission in permissions {
            if let Err(error) = control.respond_server_request(
                &permission.draft.provider_key,
                &json!({"outcome":{"outcome":"cancelled"}}),
            ) {
                fail_cancelled_turn(&self.hub, turn_id, runtime_generation, &error.to_string());
                control.force_stop();
                return Err(crate::error::with_code(error, Code::SessionUnavailable));
            }
            self.hub.with(|state| state.finish_cancel_control(turn_id));
        }

        if let Err(error) = control.cancel_prompt(provider_session_id) {
            fail_cancelled_turn(&self.hub, turn_id, runtime_generation, &error.to_string());
            control.force_stop();
            return Err(crate::error::with_code(error, Code::SessionUnavailable));
        }
        self.hub.with(|state| state.finish_cancel_control(turn_id));
        Ok(())
    }
}

/// Record the cancel of `turn` with the number of provider controls it still
/// has to dispatch.
fn claim_cancel(
    state: &mut State,
    key: SessionKey,
    turn: &TurnRecord,
    runtime_generation: u64,
    controls: usize,
) -> Result<()> {
    if !state.execution_can_cancel(key, runtime_generation, &turn.id, turn.execution_seq)
        || !state.cancel_turn_with_controls(&turn.id, runtime_generation, controls)?
    {
        fail!(
            NoActiveExecution,
            "turn is already terminal or no longer active"
        );
    }
    Ok(())
}

/// The cancel of `turn_id` still owns its Session: same generation, still
/// canceling that execution.
fn cancel_target_is_current(
    state: &State,
    key: SessionKey,
    turn_id: &str,
    runtime_generation: u64,
) -> bool {
    state.runtime_generation_is_current(key, runtime_generation)
        && state.lifecycle(key).is_some_and(|lifecycle| {
            lifecycle.public_state() == SessionState::Quiescing
                && lifecycle
                    .active()
                    .is_some_and(|execution| execution.turn_id == turn_id)
        })
}

fn fail_cancelled_turn(hub: &Hub, turn_id: &str, runtime_generation: u64, message: &str) {
    hub.with(|state| {
        state.fail_execution(
            turn_id,
            runtime_generation,
            "cancel_failed",
            &sanitize_message(message),
        )
    });
}

/// Settle the execution a Claude cancel interrupted, while that cancel still
/// owns the Session and once nothing is left to wait for.
fn settle_claude_cancel(
    state: &mut State,
    key: SessionKey,
    turn_id: &str,
    runtime_generation: u64,
) {
    if !cancel_target_is_current(state, key, turn_id, runtime_generation) {
        return;
    }
    state.with_projection(
        key,
        runtime_generation,
        ProviderProjection::as_claude_mut,
        |state, turns| {
            let _ = turns.settle(state, key);
        },
    );
}

pub(crate) fn spawn_claude_cancel_control(
    hub: Arc<Hub>,
    process: Arc<ClaudeProcess>,
    key: SessionKey,
    turn_id: String,
    runtime_generation: u64,
) {
    let _ = std::thread::Builder::new()
        .name("dlgt-claude-late-cancel".to_owned())
        .spawn(move || {
            let current = || {
                hub.with(|state| cancel_target_is_current(state, key, &turn_id, runtime_generation))
            };
            if !current() {
                hub.with(|state| state.finish_cancel_control(&turn_id));
                return;
            }
            if let Err(error) =
                process.control(&json!({"subtype": "interrupt"}), CLAUDE_CONTROL_TIMEOUT)
            {
                fail_cancelled_turn(&hub, &turn_id, runtime_generation, &error.to_string());
                process.force_stop();
                return;
            }
            hub.with(|state| {
                state.finish_cancel_control(&turn_id);
                settle_claude_cancel(state, key, &turn_id, runtime_generation);
            });
        });
}
