use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};

use super::public_result;
use crate::error::{Code, fail};
use crate::protocol::{SessionRecord, SessionState, TurnRecord, TurnState};
use crate::providers::acp::AcpConnection;
use crate::providers::claude::{ClaudeProcess, ClaudeTurns};
use crate::providers::codex::CodexConnection;
use crate::providers::{AgentRuntime, sanitize_message};
use crate::requests::ProviderRequest;
use crate::server::rpc::params_string;
use crate::server::{Daemon, test_pause};
use crate::state::Store;

/// How long a provider gets to acknowledge a control request it normally
/// answers at once.
const CLAUDE_CONTROL_TIMEOUT: Duration = Duration::from_secs(10);

impl Daemon {
    pub(crate) fn cancel_session(&self, params: &Value) -> Result<Value> {
        let session = self.resolve_session(params_string(params, "session")?)?;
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
            && let Err(error) = self.interrupt_turn(&session, &turn_id)
            && !self.resolve_turn(&turn_id)?.state.is_terminal()
        {
            return Err(error);
        }
        loop {
            let current = self.resolve_session(&session.id)?;
            let (turn, settled) = {
                let store = self.lock_store()?;
                (
                    store.get_turn(&turn_id).context(
                        "captured execution disappeared while cancellation was in progress",
                    )?,
                    store.cancel_execution_complete(&turn_id),
                )
            };
            if settled {
                return Ok(json!({
                    "session": self.public_session(&current)?,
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
    fn interrupt_turn(&self, session: &SessionRecord, turn_id: &str) -> Result<()> {
        let runtime = self.runtime(&session.id)?;
        let turn = self.resolve_turn(turn_id)?;
        let runtime_generation = runtime.generation();
        match runtime.as_ref() {
            AgentRuntime::Codex {
                control, thread_id, ..
            } => self.interrupt_codex_turn(
                session,
                turn_id,
                &turn,
                Arc::clone(control),
                thread_id.clone(),
                runtime_generation,
            ),
            AgentRuntime::Claude { process, turns, .. } => self.interrupt_claude_turn(
                session,
                turn_id,
                &turn,
                Arc::clone(process),
                Arc::clone(turns),
                runtime_generation,
            ),
            AgentRuntime::Acp {
                control,
                session_id: provider_session_id,
                ..
            } => self.interrupt_acp_turn(
                session,
                turn_id,
                &turn,
                control,
                provider_session_id,
                runtime_generation,
            ),
        }
    }

    fn interrupt_codex_turn(
        &self,
        session: &SessionRecord,
        turn_id: &str,
        turn: &TurnRecord,
        control: Arc<CodexConnection>,
        thread_id: String,
        runtime_generation: u64,
    ) -> Result<()> {
        {
            let mut store = self.lock_store()?;
            if turn.state == TurnState::Canceled && session.state == SessionState::Quiescing {
                return Ok(());
            }
            if !store.execution_can_cancel(
                &session.id,
                runtime_generation,
                turn_id,
                turn.execution_seq,
            ) || !store.cancel_turn_with_controls(turn_id, runtime_generation, 1)?
            {
                fail!(
                    NoActiveExecution,
                    "turn is already terminal or no longer active"
                );
            }
        }
        let store = Arc::clone(&self.store);
        let session_id = session.id.clone();
        let turn_id = turn_id.to_owned();
        std::thread::Builder::new()
            .name("dlgt-codex-cancel".to_owned())
            .spawn(move || {
                loop {
                    let current = store.lock().ok().and_then(|store| {
                        let session = store.get_session(&session_id)?;
                        let turn = store.get_turn(&turn_id)?;
                        Some((
                            session,
                            turn,
                            store.runtime_generation_is_current(&session_id, runtime_generation),
                        ))
                    });
                    let Some((session, turn, owns_generation)) = current else {
                        return;
                    };
                    if session.state != SessionState::Quiescing
                        || session.active_turn_id.as_deref() != Some(turn_id.as_str())
                        || !owns_generation
                    {
                        return;
                    }
                    if let Some(provider_turn_id) = turn.provider_turn_id {
                        if let Err(error) = control.interrupt_turn(&thread_id, &provider_turn_id) {
                            fail_cancelled_turn(
                                &store,
                                &session_id,
                                &turn_id,
                                runtime_generation,
                                &error.to_string(),
                            );
                            control.force_stop();
                            return;
                        }
                        if let Ok(store) = store.lock()
                            && store.finish_cancel_control(&turn_id)
                        {
                            let _ = store.settle_canceled_turn(&turn_id, Some(&provider_turn_id));
                        }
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
        session: &SessionRecord,
        turn_id: &str,
        turn: &TurnRecord,
        process: Arc<ClaudeProcess>,
        turns: Arc<Mutex<ClaudeTurns>>,
        runtime_generation: u64,
    ) -> Result<()> {
        // The unread snapshot and the cancel record are one step under the
        // turns-then-store locks, so a steer is either in the snapshot or
        // refused because the execution is already canceling.
        let unread = {
            let turn_state = turns
                .lock()
                .map_err(|_| anyhow!("Claude turn lock poisoned"))?;
            let unread = turn_state.unread();
            test_pause("DLGT_TEST_PAUSE_AFTER_CANCEL_SNAPSHOT_MS");
            let mut store = self.lock_store()?;
            if turn.state == TurnState::Canceled && session.state == SessionState::Quiescing {
                return Ok(());
            }
            if !store.execution_can_cancel(
                &session.id,
                runtime_generation,
                turn_id,
                turn.execution_seq,
            ) || !store.cancel_turn_with_controls(
                turn_id,
                runtime_generation,
                unread.len() + 1,
            )? {
                fail!(
                    NoActiveExecution,
                    "turn is already terminal or no longer active"
                );
            }
            unread
        };
        let store = Arc::clone(&self.store);
        let session_id = session.id.clone();
        let turn_id = turn_id.to_owned();
        std::thread::Builder::new()
            .name("dlgt-claude-cancel".to_owned())
            .spawn(move || {
                for message in unread {
                    if !cancel_target_is_current(&store, &session_id, &turn_id, runtime_generation)
                    {
                        return;
                    }
                    let request = json!({
                        "subtype": "cancel_async_message",
                        "message_uuid": message.uuid,
                    });
                    let response = process.control(&request, CLAUDE_CONTROL_TIMEOUT);
                    let Ok(response) = response else {
                        fail_cancelled_turn(
                            &store,
                            &session_id,
                            &turn_id,
                            runtime_generation,
                            "Claude rejected or timed out a cancel control",
                        );
                        process.force_stop();
                        return;
                    };
                    if response.get("cancelled").and_then(Value::as_bool) == Some(true)
                        && let (Ok(mut turns), Ok(store)) = (turns.lock(), store.lock())
                    {
                        turns.discard(&store, &session_id, runtime_generation, &message.uuid);
                    }
                    if let Ok(store) = store.lock() {
                        store.finish_cancel_control(&turn_id);
                    }
                }
                if !cancel_target_is_current(&store, &session_id, &turn_id, runtime_generation) {
                    return;
                }
                if process
                    .control(&json!({"subtype": "interrupt"}), CLAUDE_CONTROL_TIMEOUT)
                    .is_err()
                {
                    fail_cancelled_turn(
                        &store,
                        &session_id,
                        &turn_id,
                        runtime_generation,
                        "Claude rejected or timed out the interrupt control",
                    );
                    process.force_stop();
                    return;
                }
                if let Ok(store) = store.lock() {
                    store.finish_cancel_control(&turn_id);
                }
                if cancel_target_is_current(&store, &session_id, &turn_id, runtime_generation)
                    && let (Ok(mut turns), Ok(store)) = (turns.lock(), store.lock())
                {
                    let _ = turns.settle(&store, &session_id);
                }
            })
            .context("failed to start Claude cancellation worker")?;
        Ok(())
    }

    fn interrupt_acp_turn(
        &self,
        session: &SessionRecord,
        turn_id: &str,
        turn: &TurnRecord,
        control: &AcpConnection,
        provider_session_id: &str,
        runtime_generation: u64,
    ) -> Result<()> {
        let permissions = {
            let mut store = self.lock_store()?;
            if turn.state == TurnState::Canceled && session.state == SessionState::Quiescing {
                return Ok(());
            }
            let uid = store
                .session_uid(&session.id)
                .context("ACP Session identity is unavailable")?;
            let permissions = store
                .pending_requests(&uid)
                .into_iter()
                .filter(|request| {
                    matches!(
                        &request.draft.provider,
                        ProviderRequest::AcpPermission { .. }
                    )
                })
                .collect::<Vec<_>>();
            if !store.execution_can_cancel(
                &session.id,
                runtime_generation,
                turn_id,
                turn.execution_seq,
            ) || !store.cancel_turn_with_controls(
                turn_id,
                runtime_generation,
                permissions.len() + 1,
            )? {
                fail!(
                    NoActiveExecution,
                    "turn is already terminal or no longer active"
                );
            }
            permissions
        };

        for permission in permissions {
            if let Err(error) = control.respond_server_request(
                &permission.draft.provider_key,
                &json!({"outcome":{"outcome":"cancelled"}}),
            ) {
                fail_cancelled_turn(
                    &self.store,
                    &session.id,
                    turn_id,
                    runtime_generation,
                    &error.to_string(),
                );
                control.force_stop();
                return Err(crate::error::with_code(error, Code::SessionUnavailable));
            }
            if let Ok(store) = self.store.lock() {
                store.finish_cancel_control(turn_id);
            }
        }

        if let Err(error) = control.cancel_prompt(provider_session_id) {
            fail_cancelled_turn(
                &self.store,
                &session.id,
                turn_id,
                runtime_generation,
                &error.to_string(),
            );
            control.force_stop();
            return Err(crate::error::with_code(error, Code::SessionUnavailable));
        }
        if let Ok(store) = self.store.lock() {
            store.finish_cancel_control(turn_id);
        }
        Ok(())
    }
}

fn cancel_target_is_current(
    store: &Arc<Mutex<Store>>,
    session_id: &str,
    turn_id: &str,
    runtime_generation: u64,
) -> bool {
    store.lock().is_ok_and(|store| {
        store.runtime_generation_is_current(session_id, runtime_generation)
            && store.get_session(session_id).is_some_and(|session| {
                session.state == SessionState::Quiescing
                    && session.active_turn_id.as_deref() == Some(turn_id)
            })
    })
}

fn fail_cancelled_turn(
    store: &Arc<Mutex<Store>>,
    session_id: &str,
    turn_id: &str,
    runtime_generation: u64,
    message: &str,
) {
    let _ = session_id;
    if let Ok(store) = store.lock() {
        store.fail_execution(
            turn_id,
            runtime_generation,
            "cancel_failed",
            &sanitize_message(message),
        );
    }
}

pub(crate) fn spawn_claude_cancel_control(
    store: Arc<Mutex<Store>>,
    turns: Arc<Mutex<ClaudeTurns>>,
    process: Arc<ClaudeProcess>,
    session_id: String,
    turn_id: String,
    runtime_generation: u64,
) {
    let _ = std::thread::Builder::new()
        .name("dlgt-claude-late-cancel".to_owned())
        .spawn(move || {
            if !cancel_target_is_current(&store, &session_id, &turn_id, runtime_generation) {
                if let Ok(store) = store.lock() {
                    store.finish_cancel_control(&turn_id);
                }
                return;
            }
            if let Err(error) =
                process.control(&json!({"subtype": "interrupt"}), CLAUDE_CONTROL_TIMEOUT)
            {
                fail_cancelled_turn(
                    &store,
                    &session_id,
                    &turn_id,
                    runtime_generation,
                    &error.to_string(),
                );
                process.force_stop();
                return;
            }
            if let Ok(store) = store.lock() {
                store.finish_cancel_control(&turn_id);
            }
            if cancel_target_is_current(&store, &session_id, &turn_id, runtime_generation)
                && let (Ok(mut turns), Ok(store)) = (turns.lock(), store.lock())
            {
                let _ = turns.settle(&store, &session_id);
            }
        });
}
