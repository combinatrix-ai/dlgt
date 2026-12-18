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
use crate::server::rpc::params_string;
use crate::server::{Daemon, test_pause};
use crate::state::{ExecLease, ExecView, FrozenResult, Hub, LiveRuntime, State};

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
        let result = await_cancel(&self.hub, execution, deadline)?;
        let current = self.session(execution.key())?;
        Ok(json!({
            "session": self.public_session(execution.key(), &current),
            "canceled": result.status() == TurnState::Canceled,
            "result": public_result(&result),
        }))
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
                let Some(provider_turn_id) = codex_turn_to_interrupt(&hub, execution) else {
                    return;
                };
                if let Err(error) = control.interrupt_turn(&thread_id, &provider_turn_id) {
                    // Codex refuses to interrupt a turn that ended on its own
                    // while the interrupt was on its way, and dlgt may not
                    // have kept the end it reported. An end dlgt keeps
                    // settles the cancel; only a refusal for a turn Codex
                    // still runs fails the Session.
                    if control.reconcile_turn(&thread_id, &provider_turn_id) {
                        return;
                    }
                    let message = sanitize_message(&error.to_string());
                    let failed = hub.with(|state| {
                        matches!(codex_interrupt(state, execution), CodexInterrupt::Turn(_))
                            && state.fail_execution(execution, "cancel_failed", &message)
                    });
                    if failed {
                        control.force_stop();
                    }
                    return;
                }
                hub.with(|state| state.finish_cancel_control(execution));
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
        // Only this execution's own permissions are cancelled, in the same
        // critical section that closes them: one of an earlier execution or
        // generation, or one already answered, is never answered again.
        let permissions = self.hub.with(|state| {
            let permissions = state.acp_permissions_of(execution);
            claim_cancel(state, execution, permissions.len() + 1)?;
            Ok::<_, anyhow::Error>(permissions)
        })?;

        for provider_key in permissions {
            if let Err(error) = control
                .respond_server_request(&provider_key, &json!({"outcome":{"outcome":"cancelled"}}))
            {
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

/// Wait until the cancel of `execution` settles: its result is final and the
/// provider side has quiesced, so the execution no longer owns its Session.
/// The result is shared rather than copied, for rendering once the lock is
/// released.
fn await_cancel(hub: &Hub, execution: ExecLease, deadline: Instant) -> Result<Arc<FrozenResult>> {
    let settled = hub.wait_until(deadline, |state| {
        let Some(view) = state.execution_of(execution) else {
            // Gone: nothing will ever settle it.
            return Some(None);
        };
        state
            .cancel_execution_complete(execution)
            .then(|| view.result().cloned())
    });
    let Some(result) = settled else {
        fail!(
            CancelTimeout,
            "cancellation continues for execution {}",
            execution.seq()
        );
    };
    result.context("captured execution disappeared while cancellation was in progress")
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

/// What the Codex cancel of an execution still has to send.
#[derive(Debug, PartialEq, Eq)]
enum CodexInterrupt {
    /// Nothing: the cancel no longer owns its Session. Codex reporting the
    /// end of the turn on its own settles the cancel with the interrupt
    /// unsent.
    Settled,
    /// The `turn/start` response has not named the turn yet.
    Unnamed,
    /// Interrupt this provider turn.
    Turn(String),
}

fn codex_interrupt(state: &State, execution: ExecLease) -> CodexInterrupt {
    if !cancel_target_is_current(state, execution) {
        return CodexInterrupt::Settled;
    }
    state
        .execution_of(execution)
        .and_then(ExecView::provider_turn_id)
        .map_or(CodexInterrupt::Unnamed, |provider_turn_id| {
            CodexInterrupt::Turn(provider_turn_id.to_owned())
        })
}

/// Wait, past any caller's timeout, until the cancel of `execution` names
/// the provider turn to interrupt. `None` once nothing is left to send: the
/// cancel no longer owns its Session, or the daemon is shutting down and
/// stops the process itself.
fn codex_turn_to_interrupt(hub: &Hub, execution: ExecLease) -> Option<String> {
    hub.wait(|state| {
        if state.shutting_down() {
            return Some(None);
        }
        match codex_interrupt(state, execution) {
            CodexInterrupt::Settled => Some(None),
            CodexInterrupt::Unnamed => None,
            CodexInterrupt::Turn(provider_turn_id) => Some(Some(provider_turn_id)),
        }
    })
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

#[cfg(test)]
mod tests {
    use std::sync::{Arc, mpsc};
    use std::time::{Duration, Instant};

    use serde_json::{Value, json};

    use super::{
        CodexInterrupt, await_cancel, claim_cancel, codex_interrupt, codex_turn_to_interrupt,
    };
    use crate::error::{Code, code_of};
    use crate::protocol::{ApprovalsMode, SessionState, TurnState};
    use crate::providers::codex_events::{CodexTurns, Report, apply_notification, bind_turn};
    use crate::state::{ExecLease, ExecView, Hub, NewSession, State};

    /// A Codex Session whose first execution waits for the `turn/start`
    /// response that names its turn.
    fn awaiting_start() -> (State, CodexTurns, ExecLease) {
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
        let key = store.key("codex:thread-1");
        assert!(store.set_session_running(key));
        assert!(store.set_session_state(key, SessionState::Idle));
        let execution = store
            .insert_turn("turn_1", key)
            .unwrap_or_else(|error| panic!("failed to submit turn_1: {error}"));
        (store, CodexTurns::default(), execution)
    }

    fn report(store: &mut State, turns: &mut CodexTurns, message: &Value) {
        let lease = store.lease(store.key("codex:thread-1"));
        apply_notification(store, lease, turns, Report::as_sent(message.clone()))
            .unwrap_or_else(|error| panic!("failed to apply {message}: {error}"));
    }

    fn started(turn: &str) -> Value {
        json!({"method": "turn/started",
               "params": {"threadId": "thread-1", "turn": {"id": turn, "items": []}}})
    }

    fn completed(turn: &str) -> Value {
        json!({"method": "turn/completed", "params": {"threadId": "thread-1", "turn": {
               "id": turn, "status": "completed",
               "items": [{"type": "agentMessage", "id": "msg-1", "text": "done"}]}}})
    }

    fn settled_idle(store: &State, execution: ExecLease) {
        assert_eq!(
            store
                .get_session("codex:thread-1")
                .map(|session| session.state),
            Some(SessionState::Idle)
        );
        assert_eq!(
            store.execution_of(execution).map(ExecView::state),
            Some(TurnState::Canceled)
        );
        assert!(
            store
                .read_events(Some(execution.key()), 0)
                .iter()
                .any(|event| event.kind == "provider.quiesced")
        );
    }

    /// The Session's public state, as a caller reads it.
    fn session_state(hub: &Hub) -> Option<SessionState> {
        hub.with(|state| {
            state
                .get_session("codex:thread-1")
                .map(|session| session.state)
        })
    }

    #[test]
    fn a_cancel_returns_its_frozen_result_once_the_provider_quiesces() {
        let (mut store, _, execution) = awaiting_start();
        claim_cancel(&mut store, execution, 1)
            .unwrap_or_else(|error| panic!("failed to cancel: {error}"));
        let hub = Hub::new(store);

        // The canceled result is final while the provider side still runs,
        // and the cancel does not return on it alone.
        assert_eq!(
            hub.with(|state| state.execution_of(execution).map(ExecView::state)),
            Some(TurnState::Canceled)
        );
        assert_eq!(session_state(&hub), Some(SessionState::Quiescing));
        let early = await_cancel(&hub, execution, Instant::now() + Duration::from_millis(20))
            .err()
            .unwrap_or_else(|| panic!("the cancel returned before the provider quiesced"));
        assert_eq!(code_of(&early), Some(Code::CancelTimeout));
        assert_eq!(early.to_string(), "cancellation continues for execution 1");

        let deadline = Instant::now() + Duration::from_secs(10);
        let (settled, quiesced) = std::thread::scope(|scope| {
            let waiter = scope.spawn(|| {
                await_cancel(&hub, execution, deadline).map(|result| (result, Instant::now()))
            });
            hub.await_sleeper();
            let quiesced = hub.with(|state| {
                // The provider reports the interrupted turn, then the
                // interrupt control settles.
                state.settle_canceled_turn(execution, None);
                state.finish_cancel_control(execution);
                Instant::now()
            });
            let settled = waiter
                .join()
                .unwrap_or_else(|_| panic!("the cancel waiter panicked"));
            (settled, quiesced)
        });
        let (result, returned) =
            settled.unwrap_or_else(|error| panic!("the cancel failed: {error:#}"));
        assert_eq!(result.status(), TurnState::Canceled);
        assert!(
            returned.duration_since(quiesced) < Duration::from_secs(5),
            "the cancel slept until its deadline"
        );
        assert_eq!(session_state(&hub), Some(SessionState::Idle));
    }

    #[test]
    fn a_cancel_whose_execution_is_gone_fails_at_once() {
        let (mut store, _, execution) = awaiting_start();
        claim_cancel(&mut store, execution, 1)
            .unwrap_or_else(|error| panic!("failed to cancel: {error}"));
        store.evict_turn_for_test("turn_1");
        let hub = Hub::new(store);

        let started = Instant::now();
        let error = await_cancel(&hub, execution, started + Duration::from_secs(10))
            .err()
            .unwrap_or_else(|| panic!("a cancel settled an execution that is gone"));
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the cancel waited for an execution that is gone"
        );
        assert_eq!(
            error.to_string(),
            "captured execution disappeared while cancellation was in progress"
        );
    }

    /// The Hub over `store` once `execution` is canceled with its interrupt
    /// still to send.
    fn canceled(mut store: State, execution: ExecLease) -> Arc<Hub> {
        claim_cancel(&mut store, execution, 1)
            .unwrap_or_else(|error| panic!("failed to cancel: {error}"));
        Arc::new(Hub::new(store))
    }

    /// What the Codex cancel worker of `execution` goes on to interrupt,
    /// when `act` commits a change while the worker sleeps. The worker runs
    /// detached, so one that never wakes fails the test instead of hanging
    /// it.
    fn worker_after(
        hub: &Arc<Hub>,
        execution: ExecLease,
        act: impl FnOnce(&Hub),
    ) -> Option<String> {
        let (found, receive) = mpsc::channel();
        let worker = Arc::clone(hub);
        std::thread::spawn(move || {
            let _ = found.send(codex_turn_to_interrupt(&worker, execution));
        });
        hub.await_sleeper();
        act(hub);
        receive
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| panic!("the cancel worker slept through the change"))
    }

    #[test]
    fn a_cancel_worker_interrupts_a_turn_named_after_its_caller_gave_up() {
        let (store, mut turns, execution) = awaiting_start();
        let hub = canceled(store, execution);
        let interrupted = worker_after(&hub, execution, |hub| {
            let gave_up = await_cancel(hub, execution, Instant::now() + Duration::from_millis(20))
                .err()
                .unwrap_or_else(|| panic!("the cancel settled with its turn unnamed"));
            assert_eq!(code_of(&gave_up), Some(Code::CancelTimeout));
            hub.with(|state| bind_turn(state, &mut turns, execution, "provider-turn"))
                .unwrap_or_else(|error| panic!("failed to bind provider-turn: {error}"));
        });
        assert_eq!(interrupted.as_deref(), Some("provider-turn"));
    }

    #[test]
    fn a_cancel_worker_sends_nothing_once_codex_reported_the_turn_over() {
        let (mut store, mut turns, execution) = awaiting_start();
        // The turn ends before the `turn/start` response names it.
        report(&mut store, &mut turns, &started("provider-turn"));
        report(&mut store, &mut turns, &completed("provider-turn"));
        let hub = canceled(store, execution);
        let interrupted = worker_after(&hub, execution, |hub| {
            hub.with(|state| bind_turn(state, &mut turns, execution, "provider-turn"))
                .unwrap_or_else(|error| panic!("failed to bind provider-turn: {error}"));
        });
        assert_eq!(interrupted, None);
    }

    #[test]
    fn a_cancel_worker_sends_nothing_once_its_process_exited() {
        let (store, _, execution) = awaiting_start();
        let hub = canceled(store, execution);
        let interrupted = worker_after(&hub, execution, |hub| {
            hub.with(|state| state.exited(execution.gen_lease(), "provider exited"));
        });
        assert_eq!(interrupted, None);
    }

    #[test]
    fn a_cancel_worker_stops_when_the_daemon_shuts_down() {
        let (store, _, execution) = awaiting_start();
        let hub = canceled(store, execution);
        let interrupted = worker_after(&hub, execution, |hub| hub.with(State::begin_shutdown));
        assert_eq!(interrupted, None);
    }

    #[test]
    fn a_turn_that_ended_before_its_start_response_is_never_interrupted() {
        let (mut store, mut turns, execution) = awaiting_start();
        report(&mut store, &mut turns, &started("provider-turn"));
        report(&mut store, &mut turns, &completed("provider-turn"));
        claim_cancel(&mut store, execution, 1)
            .unwrap_or_else(|error| panic!("failed to cancel: {error}"));
        assert_eq!(codex_interrupt(&store, execution), CodexInterrupt::Unnamed);

        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind provider-turn: {error}"));

        assert_eq!(
            codex_interrupt(&store, execution),
            CodexInterrupt::Settled,
            "the cancel interrupts a turn Codex already reported over"
        );
        settled_idle(&store, execution);
    }

    #[test]
    fn a_turn_that_ends_while_its_interrupt_is_sent_settles_the_cancel() {
        let (mut store, mut turns, execution) = awaiting_start();
        bind_turn(&mut store, &mut turns, execution, "provider-turn")
            .unwrap_or_else(|error| panic!("failed to bind provider-turn: {error}"));
        claim_cancel(&mut store, execution, 1)
            .unwrap_or_else(|error| panic!("failed to cancel: {error}"));
        assert_eq!(
            codex_interrupt(&store, execution),
            CodexInterrupt::Turn("provider-turn".to_owned())
        );

        // Codex ends the turn on its own before it reads the interrupt, and
        // then refuses the interrupt.
        report(&mut store, &mut turns, &completed("provider-turn"));

        assert_eq!(codex_interrupt(&store, execution), CodexInterrupt::Settled);
        settled_idle(&store, execution);
    }

    #[test]
    fn a_turn_codex_starts_right_after_a_canceled_turn_ended_runs_as_its_own_execution() {
        let (mut store, mut turns, execution) = awaiting_start();
        report(&mut store, &mut turns, &started("A"));
        report(&mut store, &mut turns, &completed("A"));
        claim_cancel(&mut store, execution, 1)
            .unwrap_or_else(|error| panic!("failed to cancel: {error}"));
        bind_turn(&mut store, &mut turns, execution, "A")
            .unwrap_or_else(|error| panic!("failed to bind A: {error}"));
        // Codex starts its next turn before the cancel worker looks again.
        report(&mut store, &mut turns, &started("C"));

        let key = execution.key();
        let next = store.active_execution(store.lease(key));
        assert_eq!(
            next.and_then(|next| store.execution_of(next))
                .and_then(ExecView::provider_turn_id),
            Some("C"),
            "turn C is an execution of its own"
        );
        assert_eq!(
            store.execution_of(execution).map(ExecView::state),
            Some(TurnState::Canceled)
        );
        // The cancel worker finds nothing to interrupt, and an interrupt it
        // had already sent settles nothing of C.
        assert_eq!(codex_interrupt(&store, execution), CodexInterrupt::Settled);
        assert!(!store.finish_cancel_control(execution));
        assert_eq!(store.active_execution(store.lease(key)), next);
        assert_eq!(
            store
                .get_session("codex:thread-1")
                .map(|session| session.state),
            Some(SessionState::Busy)
        );
    }
}
