use anyhow::{Context, Result, bail};
use serde_json::Value;

use super::{FinishTurn, SteerAttempt, Store, now_ms};
use crate::error::{Code, WithCode, fail};
use crate::lifecycle::{CancelProgress, Event, Generation, Outcome as RunOutcome};
use crate::messages::MessageBody;
use crate::protocol::{SessionState, TurnRecord, TurnState};

impl Store {
    #[cfg(test)]
    pub fn insert_turn(&self, id: &str, session_id: &str, prompt: &str) -> Result<TurnRecord> {
        let generation = self.runtime_generation(session_id).unwrap_or_default();
        self.submit_turn(id, session_id, generation, prompt, false)
    }

    /// Accept a prompt: reserve its execution and move the Session to busy
    /// as one step. `acknowledged` is true when the provider itself started
    /// the execution.
    pub fn submit_turn(
        &self,
        id: &str,
        session_id: &str,
        generation: Generation,
        prompt: &str,
        acknowledged: bool,
    ) -> Result<TurnRecord> {
        let turn = {
            let state = self.state.borrow();
            if state.turns.contains_key(id) {
                bail!("turn id already exists");
            }
            if !state.sessions.contains_key(session_id) {
                fail!(NotFound, "session not found");
            }
            let execution_seq = state
                .turns
                .values()
                .filter(|turn| turn.session_id == session_id)
                .map(|turn| turn.execution_seq)
                .max()
                .unwrap_or(0)
                + 1;
            let now = now_ms();
            TurnRecord {
                id: id.to_owned(),
                session_id: session_id.to_owned(),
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
            }
        };
        // The turn must exist before the transition records its events.
        self.state
            .borrow_mut()
            .turns
            .insert(id.to_owned(), turn.clone());
        let submitted = self.transition(
            session_id,
            generation,
            &Event::Submit {
                turn_id: id,
                seq: turn.execution_seq,
                acknowledged,
            },
            None,
        );
        if let Err(refusal) = submitted {
            self.state.borrow_mut().turns.remove(id);
            return Err(refusal.into_error(session_id));
        }
        Ok(turn)
    }

    pub fn get_turn(&self, id: &str) -> Option<TurnRecord> {
        self.state.borrow().turns.get(id).cloned()
    }

    /// The execution bound to `provider_turn_id` in this Session, if any.
    pub fn execution_for_provider_turn(
        &self,
        session_id: &str,
        provider_turn_id: &str,
    ) -> Option<i64> {
        let session_id = self.session_key(session_id);
        self.state
            .borrow()
            .turns
            .values()
            .find(|turn| {
                turn.session_id == session_id
                    && turn.provider_turn_id.as_deref() == Some(provider_turn_id)
            })
            .map(|turn| turn.execution_seq)
    }

    pub fn turn_for_execution(&self, session_id: &str, execution_seq: i64) -> Option<TurnRecord> {
        self.state
            .borrow()
            .turns
            .values()
            .find(|turn| turn.session_id == session_id && turn.execution_seq == execution_seq)
            .cloned()
    }

    /// Newest retained *terminal* result. An execution that is still running
    /// must not hide the answer the caller has not read yet.
    pub fn latest_terminal_turn(&self, session_id: &str) -> Option<TurnRecord> {
        self.state
            .borrow()
            .turns
            .values()
            .filter(|turn| turn.session_id == session_id && turn.state.is_terminal())
            .max_by_key(|turn| turn.execution_seq)
            .cloned()
    }

    pub fn latest_turn(&self, session_id: &str) -> Option<TurnRecord> {
        self.state
            .borrow()
            .turns
            .values()
            .filter(|turn| turn.session_id == session_id)
            .max_by_key(|turn| turn.execution_seq)
            .cloned()
    }

    pub fn mark_turn_started(&self, id: &str, provider_turn_id: Option<&str>) -> bool {
        {
            let mut state = self.state.borrow_mut();
            let Some(turn) = state.turns.get_mut(id) else {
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
        }
        let _ = self.transition_turn(id, |seq| Event::Started { seq }, None);
        true
    }

    pub fn complete_turn_if_matching(
        &self,
        id: &str,
        provider_turn_id: Option<&str>,
        final_message: Option<&str>,
        recovered: bool,
    ) -> Result<bool> {
        self.finish_turn(&FinishTurn {
            id,
            provider_turn_id,
            state: TurnState::Completed,
            final_message,
            recovered,
            error: None,
        })
    }

    pub fn finish_turn_if_matching(
        &self,
        id: &str,
        provider_turn_id: Option<&str>,
        state: TurnState,
        final_message: Option<&str>,
        error: Option<&Value>,
    ) -> Result<bool> {
        self.finish_provider_turn_if_matching(
            id,
            provider_turn_id,
            state,
            final_message,
            false,
            error,
        )
    }

    pub fn finish_provider_turn_if_matching(
        &self,
        id: &str,
        provider_turn_id: Option<&str>,
        state: TurnState,
        final_message: Option<&str>,
        recovered: bool,
        error: Option<&Value>,
    ) -> Result<bool> {
        self.finish_turn(&FinishTurn {
            id,
            provider_turn_id,
            state,
            final_message,
            recovered,
            error,
        })
    }

    /// Record the provider's terminal result for `finish.id`. A canceled
    /// execution keeps its canceled result; the provider's report only
    /// tells the lifecycle that the provider side has settled.
    fn finish_turn(&self, finish: &FinishTurn<'_>) -> Result<bool> {
        let FinishTurn {
            id,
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
        let canceled = {
            let mut memory = self.state.borrow_mut();
            let turn = memory
                .turns
                .get_mut(id)
                .context("turn not found")
                .code(Code::NotFound)?;
            if provider_turn_id.is_some()
                && turn.provider_turn_id.is_some()
                && turn.provider_turn_id.as_deref() != provider_turn_id
            {
                return Ok(false);
            }
            if turn.state == TurnState::Canceled {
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
                false
            } else {
                return Ok(false);
            }
        };
        let settled = self
            .transition_turn(id, |seq| Event::Finished { seq, outcome }, None)
            .is_ok();
        Ok(settled && !canceled)
    }

    #[cfg(test)]
    pub fn cancel_turn(&mut self, id: &str) -> Result<bool> {
        let generation = self
            .runtime_generation_for_turn(id)
            .context("turn runtime generation is missing")?;
        self.cancel_turn_with_controls(id, generation, 0)
    }

    pub fn cancel_turn_with_controls(
        &mut self,
        id: &str,
        runtime_generation: u64,
        controls: usize,
    ) -> Result<bool> {
        let (session_id, seq) = {
            let state = self.state.borrow();
            let Some(turn) = state.turns.get(id) else {
                fail!(NotFound, "turn not found");
            };
            if !turn.state.is_active() {
                return Ok(false);
            }
            (turn.session_id.clone(), turn.execution_seq)
        };
        if self
            .transition(
                &session_id,
                runtime_generation,
                &Event::Cancel { seq, controls },
                None,
            )
            .is_err()
        {
            return Ok(false);
        }
        if let Some(turn) = self.state.borrow_mut().turns.get_mut(id) {
            turn.state = TurnState::Canceled;
            turn.completed_at_ms = Some(now_ms());
        }
        Ok(true)
    }

    pub fn reserve_cancel_control(&self, id: &str) -> bool {
        self.transition_turn(id, |seq| Event::ControlReserved { seq }, None)
            .is_ok()
    }

    /// Settle one dispatched cancel control and report whether that settled
    /// the cancel.
    pub fn finish_cancel_control(&self, id: &str) -> bool {
        self.transition_turn(id, |seq| Event::ControlDone { seq }, None)
            .is_ok()
            && self.cancel_execution_complete(id)
    }

    pub fn cancel_controls_pending(&self, id: &str) -> bool {
        self.canceling_execution(id)
            .is_some_and(|cancel| cancel.pending_controls > 0)
    }

    fn canceling_execution(&self, id: &str) -> Option<CancelProgress> {
        let state = self.state.borrow();
        let turn = state.turns.get(id)?;
        let execution = state.sessions.get(&turn.session_id)?.lifecycle.active()?;
        (execution.seq == turn.execution_seq)
            .then_some(execution.cancel)
            .flatten()
    }

    /// The execution `id` names is terminal and no longer owns its Session.
    pub fn cancel_execution_complete(&self, id: &str) -> bool {
        let state = self.state.borrow();
        let Some(turn) = state.turns.get(id) else {
            return false;
        };
        turn.state.is_terminal()
            && state
                .sessions
                .get(&turn.session_id)
                .and_then(|session| session.lifecycle.active())
                .is_none_or(|execution| execution.seq != turn.execution_seq)
    }

    /// The provider failed while `id` was active, in any state including
    /// canceling: the Session fails and the execution gets a failed result.
    pub fn fail_execution(
        &self,
        id: &str,
        runtime_generation: u64,
        code: &str,
        message: &str,
    ) -> bool {
        let Some((session_id, seq)) = self
            .state
            .borrow()
            .turns
            .get(id)
            .map(|turn| (turn.session_id.clone(), turn.execution_seq))
        else {
            return false;
        };
        self.transition(
            &session_id,
            runtime_generation,
            &Event::Fail { seq: Some(seq) },
            Some((code, message)),
        )
        .is_ok()
    }

    /// The provider reported the canceled execution's own result.
    pub fn settle_canceled_turn(&self, id: &str, provider_turn_id: Option<&str>) -> Result<bool> {
        {
            let state = self.state.borrow();
            let turn = state
                .turns
                .get(id)
                .context("turn not found")
                .code(Code::NotFound)?;
            if turn.state != TurnState::Canceled
                || provider_turn_id.is_some()
                    && turn.provider_turn_id.is_some()
                    && turn.provider_turn_id.as_deref() != provider_turn_id
            {
                return Ok(false);
            }
        }
        let _ = self.transition_turn(
            id,
            |seq| Event::Finished {
                seq,
                outcome: RunOutcome::Interrupted,
            },
            None,
        );
        Ok(self.cancel_execution_complete(id))
    }

    #[cfg(test)]
    fn runtime_generation_for_turn(&self, id: &str) -> Option<u64> {
        let state = self.state.borrow();
        let turn = state.turns.get(id)?;
        state
            .sessions
            .get(&turn.session_id)
            .map(|session| session.lifecycle.generation())
    }

    pub fn begin_steer_attempt(
        &self,
        session_id: &str,
        runtime_generation: u64,
        turn_id: &str,
        execution_seq: i64,
        attempt_id: &str,
        text: &str,
    ) -> bool {
        let mut state = self.state.borrow_mut();
        let Some(session) = state.sessions.get(session_id) else {
            return false;
        };
        if session.lifecycle.generation() != runtime_generation
            || session.record.state != SessionState::Busy
            || session.record.active_turn_id.as_deref() != Some(turn_id)
            || !state
                .turns
                .get(turn_id)
                .is_some_and(|turn| turn.state.is_active() && turn.execution_seq == execution_seq)
            || state.steer_attempts.contains_key(attempt_id)
        {
            return false;
        }
        let uid = session.uid.clone();
        state.steer_attempts.insert(
            attempt_id.to_owned(),
            SteerAttempt {
                session_uid: uid.clone(),
                runtime_generation,
                turn_id: turn_id.to_owned(),
                execution_seq,
            },
        );
        state
            .messages
            .entry(uid)
            .or_default()
            .push(Some(execution_seq), MessageBody::steer(text, false, false));
        true
    }

    pub fn finish_steer_attempt(
        &self,
        session_id: &str,
        runtime_generation: u64,
        attempt_id: &str,
        text: &str,
        delivered: bool,
    ) -> bool {
        let mut state = self.state.borrow_mut();
        let Some(attempt) = state.steer_attempts.get(attempt_id).cloned() else {
            return false;
        };
        let Some(session) = state.sessions.get(session_id) else {
            state.steer_attempts.remove(attempt_id);
            return false;
        };
        let uid = session.uid.clone();
        let session_generation = session.lifecycle.generation();
        let session_state = session.record.state;
        let active_turn_id = session.record.active_turn_id.clone();
        let owned_attempt = attempt.session_uid == uid
            && attempt.runtime_generation == runtime_generation
            && state.turns.get(&attempt.turn_id).is_some_and(|turn| {
                turn.execution_seq == attempt.execution_seq && (delivered || turn.state.is_active())
            });
        let session_owns_generation = session_generation == runtime_generation;
        let execution_is_active = session_state == SessionState::Busy
            && active_turn_id.as_deref() == Some(attempt.turn_id.as_str());
        state.steer_attempts.remove(attempt_id);
        if !owned_attempt || !session_owns_generation || !delivered && !execution_is_active {
            return false;
        }
        state.messages.entry(uid).or_default().push(
            Some(attempt.execution_seq),
            MessageBody::steer(text, delivered, !delivered),
        );
        true
    }

    pub fn expire_steer_attempt(
        &self,
        session_id: &str,
        runtime_generation: u64,
        attempt_id: &str,
        text: &str,
    ) -> bool {
        let mut state = self.state.borrow_mut();
        let Some(attempt) = state.steer_attempts.get(attempt_id).cloned() else {
            return false;
        };
        let Some(session) = state.sessions.get(session_id) else {
            state.steer_attempts.remove(attempt_id);
            return false;
        };
        let uid = session.uid.clone();
        let session_generation = session.lifecycle.generation();
        let active_turn_id = session.record.active_turn_id.clone();
        let session_state = session.record.state;
        let owns_generation = attempt.session_uid == uid
            && attempt.runtime_generation == runtime_generation
            && attempt.runtime_generation == session_generation
            && active_turn_id.as_deref() == Some(attempt.turn_id.as_str())
            && matches!(session_state, SessionState::Busy | SessionState::Quiescing)
            && state
                .turns
                .get(&attempt.turn_id)
                .is_some_and(|turn| turn.execution_seq == attempt.execution_seq);
        state.steer_attempts.remove(attempt_id);
        if !owns_generation {
            return false;
        }
        state.messages.entry(uid).or_default().push(
            Some(attempt.execution_seq),
            MessageBody::steer(text, false, true),
        );
        true
    }
}
