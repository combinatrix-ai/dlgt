use anyhow::{Result, bail};
use serde_json::Value;

use super::{ExecLease, FinishTurn, GenLease, SessionKey, State, SteerAttempt, now_ms};
use crate::error::fail;
use crate::lifecycle::{Event, Execution as Active, Outcome as RunOutcome};
use crate::messages::MessageBody;
use crate::protocol::{SessionState, TurnRecord, TurnState};

/// What a reader can see of one execution, running or finished.
#[derive(Clone, Copy)]
pub struct ExecView<'a> {
    turn: &'a TurnRecord,
}

impl<'a> ExecView<'a> {
    pub const fn seq(self) -> i64 {
        self.turn.execution_seq
    }

    /// The internal turn ID diagnostic events carry.
    pub fn turn_id(self) -> &'a str {
        &self.turn.id
    }

    pub const fn state(self) -> TurnState {
        self.turn.state
    }

    pub fn provider_turn_id(self) -> Option<&'a str> {
        self.turn.provider_turn_id.as_deref()
    }

    pub const fn created_at_ms(self) -> i64 {
        self.turn.created_at_ms
    }

    pub const fn started_at_ms(self) -> Option<i64> {
        self.turn.started_at_ms
    }

    /// The execution's terminal result, once it has one.
    pub fn result(self) -> Option<&'a TurnRecord> {
        self.turn.state.is_terminal().then_some(self.turn)
    }
}

impl State {
    /// Submit a prompt on the Session's current generation, as a test that
    /// owns the whole Session does.
    #[cfg(test)]
    pub fn insert_turn(&mut self, id: &str, key: SessionKey, prompt: &str) -> Result<ExecLease> {
        let lease = self.lease(key);
        self.submit_turn(lease, id, prompt, false)
    }

    /// The lease of the execution named `id`, which a test knows exists.
    #[cfg(test)]
    pub fn exec(&self, id: &str) -> ExecLease {
        let turn = self
            .turns
            .get(id)
            .unwrap_or_else(|| panic!("no execution has turn ID {id}"));
        ExecLease {
            owner: self.lease(turn.session),
            seq: turn.execution_seq,
        }
    }

    /// The execution named `id`, as a test reads its record.
    #[cfg(test)]
    pub fn get_turn(&self, id: &str) -> Option<&TurnRecord> {
        self.turns.get(id)
    }

    /// Accept a prompt for the generation `lease` names: reserve its
    /// execution and move the Session to busy as one step, and lease the
    /// execution to the caller that writes the prompt. `acknowledged` is
    /// true when the provider itself started the execution.
    pub fn submit_turn(
        &mut self,
        lease: GenLease,
        id: &str,
        prompt: &str,
        acknowledged: bool,
    ) -> Result<ExecLease> {
        if self.turns.contains_key(id) {
            bail!("turn id already exists");
        }
        let key = self.ids.current(lease.key);
        let Some(slot) = self.slots.get(&key) else {
            fail!(NotFound, "session not found");
        };
        let session_id = slot.meta.id.clone();
        let execution_seq = self
            .turns
            .values()
            .filter(|turn| self.owns(key, turn))
            .map(|turn| turn.execution_seq)
            .max()
            .unwrap_or(0)
            + 1;
        let now = now_ms();
        let turn = TurnRecord {
            id: id.to_owned(),
            session: key,
            execution_seq,
            prompt: prompt.to_owned(),
            state: if acknowledged {
                TurnState::Running
            } else {
                TurnState::Submitted
            },
            provider_turn_id: None,
            final_message: None,
            final_text_recovered: false,
            denied_requests: 0,
            recorded_denials: 0,
            provider_denials: 0,
            error: None,
            created_at_ms: now,
            started_at_ms: acknowledged.then_some(now),
            completed_at_ms: None,
            usage: None,
        };
        // The turn must exist before the transition records its events.
        self.turns.insert(id.to_owned(), turn);
        let submitted = self.transition(
            lease,
            &Event::Submit {
                turn_id: id,
                seq: execution_seq,
                acknowledged,
            },
            None,
        );
        if let Err(refusal) = submitted {
            self.turns.remove(id);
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

    pub(super) fn turn(&self, lease: ExecLease) -> Option<&TurnRecord> {
        let key = self.ids.current(lease.key());
        self.turns
            .values()
            .find(|turn| self.ids.current(turn.session) == key && turn.execution_seq == lease.seq)
    }

    pub(super) fn turn_mut(&mut self, lease: ExecLease) -> Option<&mut TurnRecord> {
        let ids = &self.ids;
        let key = ids.current(lease.key());
        self.turns
            .values_mut()
            .find(|turn| ids.current(turn.session) == key && turn.execution_seq == lease.seq)
    }

    /// The execution numbered `seq` in the Session `key` names.
    pub fn execution(&self, key: SessionKey, seq: i64) -> Option<ExecView<'_>> {
        self.turns
            .values()
            .find(|turn| self.owns(key, turn) && turn.execution_seq == seq)
            .map(|turn| ExecView { turn })
    }

    /// The execution `lease` names, running or finished.
    pub fn execution_of(&self, lease: ExecLease) -> Option<ExecView<'_>> {
        self.turn(lease).map(|turn| ExecView { turn })
    }

    /// The execution bound to `provider_turn_id` in this Session, if any.
    pub fn execution_for_provider_turn(
        &self,
        key: SessionKey,
        provider_turn_id: &str,
    ) -> Option<i64> {
        self.turns
            .values()
            .find(|turn| {
                self.owns(key, turn) && turn.provider_turn_id.as_deref() == Some(provider_turn_id)
            })
            .map(|turn| turn.execution_seq)
    }

    /// Newest retained *terminal* result. An execution that is still running
    /// must not hide the answer the caller has not read yet.
    pub fn latest_terminal_turn(&self, key: SessionKey) -> Option<&TurnRecord> {
        self.turns
            .values()
            .filter(|turn| self.owns(key, turn) && turn.state.is_terminal())
            .max_by_key(|turn| turn.execution_seq)
    }

    /// The newest execution's sequence, running or finished.
    pub fn latest_execution_seq(&self, key: SessionKey) -> Option<i64> {
        self.turns
            .values()
            .filter(|turn| self.owns(key, turn))
            .map(|turn| turn.execution_seq)
            .max()
    }

    /// The provider acknowledged the execution `lease` names, binding it to
    /// `provider_turn_id` when given. A canceled execution keeps its result
    /// and only learns the provider turn it ran as.
    pub fn mark_turn_started(&mut self, lease: ExecLease, provider_turn_id: Option<&str>) -> bool {
        if !self.is_current(lease.owner) {
            return false;
        }
        let Some(turn) = self.turn_mut(lease) else {
            return false;
        };
        if !matches!(turn.state, TurnState::Submitted | TurnState::Canceled) {
            return false;
        }
        if turn.state == TurnState::Submitted {
            turn.state = TurnState::Running;
        }
        if turn.provider_turn_id.is_none() {
            turn.provider_turn_id = provider_turn_id.map(str::to_owned);
        }
        if !turn.state.is_terminal() {
            turn.started_at_ms.get_or_insert_with(now_ms);
        }
        self.changed(lease.key());
        let _ = self.transition(lease.owner, &Event::Started { seq: lease.seq }, None);
        true
    }

    pub fn complete_turn_if_matching(
        &mut self,
        lease: ExecLease,
        provider_turn_id: Option<&str>,
        final_message: Option<&str>,
        recovered: bool,
    ) -> Result<bool> {
        self.finish_turn(
            lease,
            &FinishTurn {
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
        final_message: Option<&str>,
        error: Option<&Value>,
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
        final_message: Option<&str>,
        recovered: bool,
        error: Option<&Value>,
    ) -> Result<bool> {
        self.finish_turn(
            lease,
            &FinishTurn {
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
    fn finish_turn(&mut self, lease: ExecLease, finish: &FinishTurn<'_>) -> Result<bool> {
        let FinishTurn {
            provider_turn_id,
            state,
            final_message,
            recovered,
            error,
        } = *finish;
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
        let Some(turn) = self.turn_mut(lease) else {
            return Ok(false);
        };
        if provider_turn_id.is_some()
            && turn.provider_turn_id.is_some()
            && turn.provider_turn_id.as_deref() != provider_turn_id
        {
            return Ok(false);
        }
        let canceled = if turn.state == TurnState::Canceled {
            true
        } else if turn.state.is_active() {
            turn.state = state;
            if turn.provider_turn_id.is_none() {
                turn.provider_turn_id = provider_turn_id.map(str::to_owned);
            }
            turn.final_message = final_message.map(str::to_owned);
            turn.final_text_recovered = recovered;
            turn.error = error.cloned();
            turn.completed_at_ms = Some(now_ms());
            self.changed(lease.key());
            false
        } else {
            return Ok(false);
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
        if !self.turn(lease).is_some_and(|turn| turn.state.is_active()) {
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
        if let Some(turn) = self.turn_mut(lease) {
            turn.state = TurnState::Canceled;
            turn.completed_at_ms = Some(now_ms());
        }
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

    /// The execution `lease` names is terminal and no longer owns its
    /// Session.
    pub fn cancel_execution_complete(&self, lease: ExecLease) -> bool {
        self.turn(lease)
            .is_some_and(|turn| turn.state.is_terminal())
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
        let Some(turn) = self.turn(lease) else {
            return false;
        };
        if turn.state != TurnState::Canceled
            || provider_turn_id.is_some()
                && turn.provider_turn_id.is_some()
                && turn.provider_turn_id.as_deref() != provider_turn_id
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
            || !self.turn(lease).is_some_and(|turn| turn.state.is_active())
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
                .turn(attempt)
                .is_some_and(|turn| delivered || turn.state.is_active());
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
