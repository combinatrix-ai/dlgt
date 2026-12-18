use std::sync::Arc;

use anyhow::{Result, bail};
use serde_json::Value;

use super::result::{Ending, FrozenResult};
use super::{
    ExecLease, FinishTurn, GenLease, SessionKey, SessionSlot, State, SteerAttempt, now_ms,
};
use crate::error::fail;
use crate::lifecycle::{Event, Execution as Active, Outcome as RunOutcome};
use crate::messages::MessageBody;
use crate::protocol::{SessionState, TurnState};

/// One execution of a Session: the names it runs under, and what it has
/// become.
pub(super) struct ExecutionEntry {
    /// The internal turn ID diagnostic events carry.
    pub(super) turn_id: String,
    /// The provider's name for the turn, once the provider acknowledged it.
    /// An execution canceled before then still learns it afterwards: it is
    /// how the cancel reaches the provider turn.
    pub(super) provider_turn_id: Option<String>,
    pub(super) execution: Execution,
}

pub(super) enum Execution {
    Running(RunningExecution),
    /// Shared with every reader, and never written again.
    Done(Arc<FrozenResult>),
}

/// What an execution records while it runs. Its usage and denials are
/// published with its result, so recording them is not an observable change.
pub(super) struct RunningExecution {
    pub(super) created_at_ms: i64,
    /// Set once the provider acknowledged the execution.
    pub(super) started_at_ms: Option<i64>,
    pub(super) usage: Option<Value>,
    /// Denials dlgt recorded as messages, and the provider's own total.
    /// Claude's total includes the caller's denials, so the published count
    /// is the larger of the two rather than their sum.
    recorded_denials: u32,
    provider_denials: u32,
}

impl RunningExecution {
    pub(super) const fn state(&self) -> TurnState {
        if self.started_at_ms.is_some() {
            TurnState::Running
        } else {
            TurnState::Submitted
        }
    }

    pub(super) fn denied_requests(&self) -> u32 {
        self.recorded_denials.max(self.provider_denials)
    }

    pub(super) fn record_denial(&mut self) {
        self.recorded_denials += 1;
    }

    /// Raise the denial count to what the provider itself counted.
    pub(super) fn raise_provider_denials(&mut self, count: u32) {
        self.provider_denials = self.provider_denials.max(count);
    }
}

impl ExecutionEntry {
    /// An execution dlgt submitted, or one the provider started as
    /// `provider_turn_id`.
    fn new(turn_id: &str, provider_turn_id: Option<&str>) -> Self {
        let now = now_ms();
        Self {
            turn_id: turn_id.to_owned(),
            provider_turn_id: provider_turn_id.map(str::to_owned),
            execution: Execution::Running(RunningExecution {
                created_at_ms: now,
                started_at_ms: provider_turn_id.is_some().then_some(now),
                usage: None,
                recorded_denials: 0,
                provider_denials: 0,
            }),
        }
    }

    pub(super) const fn running(&self) -> Option<&RunningExecution> {
        match &self.execution {
            Execution::Running(running) => Some(running),
            Execution::Done(_) => None,
        }
    }

    pub(super) fn running_mut(&mut self) -> Option<&mut RunningExecution> {
        match &mut self.execution {
            Execution::Running(running) => Some(running),
            Execution::Done(_) => None,
        }
    }

    pub(super) const fn result(&self) -> Option<&Arc<FrozenResult>> {
        match &self.execution {
            Execution::Running(_) => None,
            Execution::Done(result) => Some(result),
        }
    }

    /// Publish the running execution `seq` names with how it ended. An
    /// execution freezes once: a published result, a canceled one included,
    /// keeps what it says whatever the provider reports afterwards.
    pub(super) fn freeze(&mut self, seq: i64, ending: Ending) {
        if let Execution::Running(running) = &mut self.execution {
            let result = FrozenResult::new(seq, running, ending);
            self.execution = Execution::Done(Arc::new(result));
        }
    }
}

impl SessionSlot {
    /// The execution `turn_id` names. Events name the newest one most.
    pub(super) fn execution_named(&self, turn_id: &str) -> Option<(i64, &ExecutionEntry)> {
        self.executions
            .iter()
            .rev()
            .find(|(_, entry)| entry.turn_id == turn_id)
            .map(|(&seq, entry)| (seq, entry))
    }

    pub(super) fn execution_named_mut(
        &mut self,
        turn_id: &str,
    ) -> Option<(i64, &mut ExecutionEntry)> {
        self.executions
            .iter_mut()
            .rev()
            .find(|(_, entry)| entry.turn_id == turn_id)
            .map(|(&seq, entry)| (seq, entry))
    }

    /// The results retention keeps, oldest first.
    pub(super) fn results(&self) -> impl DoubleEndedIterator<Item = &Arc<FrozenResult>> {
        self.executions.values().filter_map(ExecutionEntry::result)
    }
}

/// What a reader can see of one execution, running or finished.
#[derive(Clone, Copy)]
pub struct ExecView<'a> {
    entry: &'a ExecutionEntry,
}

impl<'a> ExecView<'a> {
    /// The internal turn ID diagnostic events carry.
    pub fn turn_id(self) -> &'a str {
        &self.entry.turn_id
    }

    pub fn state(self) -> TurnState {
        match &self.entry.execution {
            Execution::Running(running) => running.state(),
            Execution::Done(result) => result.status(),
        }
    }

    pub fn provider_turn_id(self) -> Option<&'a str> {
        self.entry.provider_turn_id.as_deref()
    }

    pub fn created_at_ms(self) -> i64 {
        match &self.entry.execution {
            Execution::Running(running) => running.created_at_ms,
            Execution::Done(result) => result.created_at_ms(),
        }
    }

    pub fn started_at_ms(self) -> Option<i64> {
        match &self.entry.execution {
            Execution::Running(running) => running.started_at_ms,
            Execution::Done(result) => result.started_at_ms(),
        }
    }

    /// The execution's frozen result, once it has one.
    pub const fn result(self) -> Option<&'a Arc<FrozenResult>> {
        self.entry.result()
    }

    /// Approvals denied so far, running or finished.
    #[cfg(test)]
    pub fn denied_requests(self) -> u32 {
        match &self.entry.execution {
            Execution::Running(running) => running.denied_requests(),
            Execution::Done(result) => result.denied_requests(),
        }
    }
}

impl State {
    /// Submit a prompt on the Session's current generation, as a test that
    /// owns the whole Session does.
    #[cfg(test)]
    pub fn insert_turn(&mut self, id: &str, key: SessionKey) -> Result<ExecLease> {
        let lease = self.lease(key);
        self.submit_turn(lease, id, None)
    }

    /// The execution named `id`, in whichever Session holds it.
    #[cfg(test)]
    fn named(&self, id: &str) -> Option<(SessionKey, i64, ExecView<'_>)> {
        self.slots.iter().find_map(|(&key, slot)| {
            let (seq, entry) = slot.execution_named(id)?;
            Some((key, seq, ExecView { entry }))
        })
    }

    /// The lease of the execution named `id`, which a test knows exists.
    #[cfg(test)]
    pub fn exec(&self, id: &str) -> ExecLease {
        let (key, seq, _) = self
            .named(id)
            .unwrap_or_else(|| panic!("no execution has turn ID {id}"));
        ExecLease {
            owner: self.lease(key),
            seq,
        }
    }

    /// The execution named `id`, as a test reads it.
    #[cfg(test)]
    pub fn get_turn(&self, id: &str) -> Option<ExecView<'_>> {
        self.named(id).map(|(_, _, execution)| execution)
    }

    /// Accept a prompt for the generation `lease` names: reserve its
    /// execution and move the Session to busy as one step, and lease the
    /// execution to the caller that writes the prompt. `provider_turn_id`
    /// names the turn when the provider itself started the execution.
    pub fn submit_turn(
        &mut self,
        lease: GenLease,
        id: &str,
        provider_turn_id: Option<&str>,
    ) -> Result<ExecLease> {
        let key = self.ids.current(lease.key);
        let Some(slot) = self.slots.get_mut(&key) else {
            fail!(NotFound, "session not found");
        };
        if slot.execution_named(id).is_some() {
            bail!("turn id already exists");
        }
        let session_id = slot.meta.id.clone();
        let execution_seq = slot.executions.last_key_value().map_or(0, |(&seq, _)| seq) + 1;
        // The execution must exist before the transition records its events.
        slot.executions
            .insert(execution_seq, ExecutionEntry::new(id, provider_turn_id));
        let submitted = self.transition(
            lease,
            &Event::Submit {
                turn_id: id,
                seq: execution_seq,
                acknowledged: provider_turn_id.is_some(),
            },
            None,
        );
        if let Err(refusal) = submitted {
            if let Some(slot) = self.slots.get_mut(&key) {
                slot.executions.remove(&execution_seq);
            }
            return Err(refusal.into_error(&session_id));
        }
        Ok(ExecLease {
            owner: GenLease {
                key,
                generation: lease.generation,
            },
            seq: execution_seq,
        })
    }

    /// The lease of the execution the generation `lease` names is running
    /// now: what an operation on that execution takes as it begins.
    pub fn active_execution(&self, lease: GenLease) -> Option<ExecLease> {
        let lease = self
            .gen_lease(lease.key)
            .filter(|current| *current == lease)?;
        let execution = self.slot(lease.key)?.lifecycle.active()?;
        Some(ExecLease {
            owner: lease,
            seq: execution.seq,
        })
    }

    /// Whether the execution `lease` names is still the active execution of
    /// the generation that owns its Session, canceling included.
    pub fn execution_owns_session(&self, lease: ExecLease) -> bool {
        self.active(lease).is_some()
    }

    /// The lifecycle's record of the execution `lease` names, while it is
    /// the active execution of the generation that owns the Session.
    pub(super) fn active(&self, lease: ExecLease) -> Option<&Active> {
        let slot = self.slot(lease.key())?;
        let execution = slot.lifecycle.active()?;
        (slot.lifecycle.generation() == lease.owner.generation && execution.seq == lease.seq)
            .then_some(execution)
    }

    pub(super) fn execution_entry(&self, lease: ExecLease) -> Option<&ExecutionEntry> {
        self.slot(lease.key())?.executions.get(&lease.seq)
    }

    fn execution_entry_mut(&mut self, lease: ExecLease) -> Option<&mut ExecutionEntry> {
        self.slot_mut(lease.key())?.executions.get_mut(&lease.seq)
    }

    /// The execution `lease` names, while it still runs.
    pub(super) fn running_mut(&mut self, lease: ExecLease) -> Option<&mut RunningExecution> {
        self.execution_entry_mut(lease)?.running_mut()
    }

    /// The execution numbered `seq` in the Session `key` names.
    pub fn execution(&self, key: SessionKey, seq: i64) -> Option<ExecView<'_>> {
        let entry = self.slot(key)?.executions.get(&seq)?;
        Some(ExecView { entry })
    }

    /// The execution `lease` names, running or finished.
    pub fn execution_of(&self, lease: ExecLease) -> Option<ExecView<'_>> {
        self.execution(lease.key(), lease.seq)
    }

    /// Newest retained result. An execution that is still running must not
    /// hide the answer the caller has not read yet.
    pub fn latest_result(&self, key: SessionKey) -> Option<Arc<FrozenResult>> {
        self.slot(key)?.results().next_back().cloned()
    }

    /// The newest execution's sequence, running or finished.
    pub fn latest_execution_seq(&self, key: SessionKey) -> Option<i64> {
        self.slot(key)?
            .executions
            .last_key_value()
            .map(|(&seq, _)| seq)
    }

    /// The provider acknowledged the execution `lease` names, binding it to
    /// `provider_turn_id` when given. A canceled execution keeps its result
    /// and only learns the provider turn it ran as. A repeated report
    /// changes nothing, so it publishes nothing.
    pub fn mark_turn_started(&mut self, lease: ExecLease, provider_turn_id: Option<&str>) -> bool {
        if !self.is_current(lease.owner) {
            return false;
        }
        let Some(entry) = self.execution_entry_mut(lease) else {
            return false;
        };
        let mut changed = match &mut entry.execution {
            Execution::Running(running) if running.started_at_ms.is_none() => {
                running.started_at_ms = Some(now_ms());
                true
            }
            Execution::Done(result) if result.status() == TurnState::Canceled => false,
            _ => return false,
        };
        if entry.provider_turn_id.is_none()
            && let Some(provider_turn_id) = provider_turn_id
        {
            entry.provider_turn_id = Some(provider_turn_id.to_owned());
            changed = true;
        }
        if changed {
            self.changed(lease.key());
        }
        if self
            .active(lease)
            .is_some_and(|execution| !execution.acknowledged)
        {
            let _ = self.transition(lease.owner, &Event::Started { seq: lease.seq }, None);
        }
        true
    }

    pub fn complete_turn_if_matching(
        &mut self,
        lease: ExecLease,
        provider_turn_id: Option<&str>,
        final_message: Option<String>,
        recovered: bool,
    ) -> Result<bool> {
        self.finish_turn(
            lease,
            FinishTurn {
                provider_turn_id,
                state: TurnState::Completed,
                final_message,
                recovered,
                error: None,
            },
        )
    }

    pub fn finish_turn_if_matching(
        &mut self,
        lease: ExecLease,
        provider_turn_id: Option<&str>,
        state: TurnState,
        final_message: Option<String>,
        error: Option<Value>,
    ) -> Result<bool> {
        self.finish_provider_turn_if_matching(
            lease,
            provider_turn_id,
            state,
            final_message,
            false,
            error,
        )
    }

    pub fn finish_provider_turn_if_matching(
        &mut self,
        lease: ExecLease,
        provider_turn_id: Option<&str>,
        state: TurnState,
        final_message: Option<String>,
        recovered: bool,
        error: Option<Value>,
    ) -> Result<bool> {
        self.finish_turn(
            lease,
            FinishTurn {
                provider_turn_id,
                state,
                final_message,
                recovered,
                error,
            },
        )
    }

    /// Record the provider's terminal result for the execution `lease`
    /// names, while it is still the active execution of its generation. The
    /// result and the lifecycle's `Finished` are accepted together or not at
    /// all. A canceled execution keeps its canceled result; the provider's
    /// report only tells the lifecycle that the provider side has settled.
    fn finish_turn(&mut self, lease: ExecLease, finish: FinishTurn<'_>) -> Result<bool> {
        let FinishTurn {
            provider_turn_id,
            state,
            final_message,
            recovered,
            error,
        } = finish;
        if !state.is_terminal() {
            fail!(
                InvalidArgument,
                "invalid terminal turn state {:?}",
                state.as_str()
            );
        }
        let outcome = match state {
            TurnState::Completed => RunOutcome::Completed,
            TurnState::Failed => RunOutcome::Failed,
            _ => RunOutcome::Interrupted,
        };
        if self.active(lease).is_none() {
            return Ok(false);
        }
        let Some(entry) = self.execution_entry_mut(lease) else {
            return Ok(false);
        };
        // A report naming a provider turn ends only the execution bound to
        // that turn, never one still waiting to learn its own.
        if provider_turn_id.is_some() && entry.provider_turn_id.as_deref() != provider_turn_id {
            return Ok(false);
        }
        let canceled = match entry.result() {
            Some(result) if result.status() == TurnState::Canceled => true,
            Some(_) => return Ok(false),
            None => {
                entry.freeze(
                    lease.seq,
                    Ending {
                        status: state,
                        final_message,
                        final_text_recovered: recovered,
                        error,
                    },
                );
                self.changed(lease.key());
                false
            }
        };
        let settled = self
            .transition(
                lease.owner,
                &Event::Finished {
                    seq: lease.seq,
                    outcome,
                },
                None,
            )
            .is_ok();
        Ok(settled && !canceled)
    }

    #[cfg(test)]
    pub fn cancel_turn(&mut self, lease: ExecLease) -> bool {
        self.cancel_execution(lease, 0)
    }

    /// Cancel the execution `lease` names with `controls` provider controls
    /// still to dispatch. Its canceled result is final at once; the Session
    /// stays canceling until the provider side settles.
    pub fn cancel_execution(&mut self, lease: ExecLease, controls: usize) -> bool {
        if self
            .execution_entry(lease)
            .and_then(ExecutionEntry::running)
            .is_none()
        {
            return false;
        }
        if self
            .transition(
                lease.owner,
                &Event::Cancel {
                    seq: lease.seq,
                    controls,
                },
                None,
            )
            .is_err()
        {
            return false;
        }
        if let Some(entry) = self.execution_entry_mut(lease) {
            entry.freeze(lease.seq, Ending::bare(TurnState::Canceled));
        }
        // The transition counted results before this one existed.
        self.enforce_result_retention(lease.key());
        true
    }

    pub fn reserve_cancel_control(&mut self, lease: ExecLease) -> bool {
        self.transition(
            lease.owner,
            &Event::ControlReserved { seq: lease.seq },
            None,
        )
        .is_ok()
    }

    /// Settle one dispatched cancel control and report whether that settled
    /// the cancel.
    pub fn finish_cancel_control(&mut self, lease: ExecLease) -> bool {
        self.transition(lease.owner, &Event::ControlDone { seq: lease.seq }, None)
            .is_ok()
            && self.cancel_execution_complete(lease)
    }

    pub fn cancel_controls_pending(&self, lease: ExecLease) -> bool {
        self.active(lease)
            .and_then(|execution| execution.cancel)
            .is_some_and(|cancel| cancel.pending_controls > 0)
    }

    /// The provider already reported the end of the canceled execution
    /// `lease` names, while some of its cancel controls are still pending.
    pub fn cancel_provider_finished(&self, lease: ExecLease) -> bool {
        self.active(lease)
            .and_then(|execution| execution.cancel)
            .is_some_and(|cancel| cancel.provider_finished)
    }

    /// The execution `lease` names is terminal and no longer owns its
    /// Session.
    pub fn cancel_execution_complete(&self, lease: ExecLease) -> bool {
        self.execution_entry(lease)
            .and_then(ExecutionEntry::result)
            .is_some()
            && self
                .slot(lease.key())
                .and_then(|slot| slot.lifecycle.active())
                .is_none_or(|execution| execution.seq != lease.seq)
    }

    /// The provider failed while the execution `lease` names was active, in
    /// any state including canceling: the Session fails and the execution
    /// gets a failed result.
    pub fn fail_execution(&mut self, lease: ExecLease, code: &str, message: &str) -> bool {
        self.transition(
            lease.owner,
            &Event::Fail {
                seq: Some(lease.seq),
            },
            Some((code, message)),
        )
        .is_ok()
    }

    /// The provider reported the canceled execution's own result.
    pub fn settle_canceled_turn(
        &mut self,
        lease: ExecLease,
        provider_turn_id: Option<&str>,
    ) -> bool {
        let Some(entry) = self.execution_entry(lease) else {
            return false;
        };
        let canceled = entry
            .result()
            .is_some_and(|result| result.status() == TurnState::Canceled);
        if !canceled
            || provider_turn_id.is_some() && entry.provider_turn_id.as_deref() != provider_turn_id
        {
            return false;
        }
        let _ = self.transition(
            lease.owner,
            &Event::Finished {
                seq: lease.seq,
                outcome: RunOutcome::Interrupted,
            },
            None,
        );
        self.cancel_execution_complete(lease)
    }

    /// Record a steer written to the busy execution `lease` names.
    pub fn begin_steer_attempt(&mut self, lease: ExecLease, attempt_id: &str, text: &str) -> bool {
        let busy = self
            .slot(lease.key())
            .is_some_and(|slot| slot.state() == SessionState::Busy);
        if !busy
            || self.active(lease).is_none()
            || self
                .execution_entry(lease)
                .and_then(ExecutionEntry::running)
                .is_none()
            || self.steer_attempts.contains_key(attempt_id)
        {
            return false;
        }
        self.steer_attempts
            .insert(attempt_id.to_owned(), SteerAttempt { lease });
        let key = self.ids.current(lease.key());
        self.messages
            .entry(key)
            .or_default()
            .push(Some(lease.seq), MessageBody::steer(text, false, false));
        self.changed(key);
        true
    }

    /// Settle a steer attempt written for the execution `lease` names:
    /// delivered, or expired while that execution still runs.
    pub fn finish_steer_attempt(
        &mut self,
        lease: ExecLease,
        attempt_id: &str,
        text: &str,
        delivered: bool,
    ) -> bool {
        let Some(SteerAttempt { lease: attempt }) = self.steer_attempts.remove(attempt_id) else {
            return false;
        };
        let owned_attempt = attempt == lease
            && self
                .execution_entry(attempt)
                .is_some_and(|entry| delivered || entry.running().is_some());
        let execution_is_active = self
            .slot(lease.key())
            .is_some_and(|slot| slot.state() == SessionState::Busy)
            && self.active(attempt).is_some();
        if !owned_attempt || !self.is_current(lease.owner) || !delivered && !execution_is_active {
            return false;
        }
        let key = self.ids.current(lease.key());
        self.messages.entry(key).or_default().push(
            Some(attempt.seq),
            MessageBody::steer(text, delivered, !delivered),
        );
        self.changed(key);
        true
    }

    /// The provider will never read a steer written for the execution
    /// `lease` names.
    pub fn expire_steer_attempt(&mut self, lease: ExecLease, attempt_id: &str, text: &str) -> bool {
        let Some(SteerAttempt { lease: attempt }) = self.steer_attempts.remove(attempt_id) else {
            return false;
        };
        let owns_execution = attempt == lease
            && self.active(attempt).is_some()
            && self.slot(lease.key()).is_some_and(|slot| {
                matches!(slot.state(), SessionState::Busy | SessionState::Quiescing)
            });
        if !owns_execution {
            return false;
        }
        let key = self.ids.current(lease.key());
        self.messages
            .entry(key)
            .or_default()
            .push(Some(attempt.seq), MessageBody::steer(text, false, true));
        self.changed(key);
        true
    }
}
