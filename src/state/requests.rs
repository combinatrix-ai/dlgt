use serde_json::Value;

use super::{SessionKey, Store, now_ms};
use crate::lifecycle::{Event, Execution};
use crate::protocol::SessionState;
use crate::requests::{
    Answer, AnswerClaim, Outcome, RequestDraft, RequestRecord, RequestTable, Resolution,
};

impl Store {
    /// Open a Request and block the Session on it. A Session that is not
    /// running an execution cannot be blocked, so the Request is not opened.
    pub fn open_request(&self, key: SessionKey, draft: RequestDraft) -> Option<RequestRecord> {
        let (key, generation, seq) = {
            let state = self.state.borrow();
            let key = state.ids.current(key);
            let session = state.sessions.get(&key)?;
            let execution = session.lifecycle.active()?;
            if execution.cancel.is_some() {
                return None;
            }
            (key, session.lifecycle.generation(), execution.seq)
        };
        let record = self
            .state
            .borrow_mut()
            .requests
            .entry(key)
            .or_default()
            .open(draft, Some(seq), now_ms());
        let _ = self.transition(key, generation, &Event::Blocked { seq }, None);
        Some(record)
    }

    pub fn request(&self, key: SessionKey, id: &str) -> Option<RequestRecord> {
        let state = self.state.borrow();
        state
            .requests
            .get(&state.ids.current(key))?
            .get(id)
            .cloned()
    }

    pub fn pending_requests(&self, key: SessionKey) -> Vec<RequestRecord> {
        let state = self.state.borrow();
        state
            .requests
            .get(&state.ids.current(key))
            .map(RequestTable::pending)
            .unwrap_or_default()
    }

    pub fn begin_request_answer(
        &self,
        key: SessionKey,
        id: &str,
        answer: &Answer,
    ) -> Option<AnswerClaim> {
        let mut state = self.state.borrow_mut();
        let key = state.ids.current(key);
        state.requests.get_mut(&key)?.begin_answer(id, answer)
    }

    pub fn answer_attempt_status(
        &self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
    ) -> Option<(crate::requests::AnswerAttemptState, Option<Resolution>)> {
        let state = self.state.borrow();
        state
            .requests
            .get(&state.ids.current(key))?
            .answer_attempt_status(id, attempt_id)
    }

    pub fn answer_attempt_owns_execution(
        &self,
        key: SessionKey,
        runtime_generation: u64,
        request_id: &str,
        attempt_id: u64,
        turn_id: &str,
    ) -> bool {
        let state = self.state.borrow();
        let key = state.ids.current(key);
        let Some(session) = state.sessions.get(&key) else {
            return false;
        };
        if session.lifecycle.generation() != runtime_generation
            || !matches!(
                session.record.state,
                SessionState::Busy | SessionState::Blocked
            )
            || session.record.active_turn_id.as_deref() != Some(turn_id)
        {
            return false;
        }
        let Some(turn) = state.turns.get(turn_id) else {
            return false;
        };
        if !turn.state.is_active() {
            return false;
        }
        let Some(request) = state
            .requests
            .get(&key)
            .and_then(|table| table.get(request_id))
        else {
            return false;
        };
        request.answer_state == crate::requests::AnswerState::Sending
            && request.answer_attempt_id == Some(attempt_id)
            && request.execution_seq == Some(turn.execution_seq)
    }

    /// `turn_id` is the running execution of `runtime_generation`: busy, not
    /// blocked, not canceling.
    pub fn execution_is_current(
        &self,
        key: SessionKey,
        runtime_generation: u64,
        turn_id: &str,
        execution_seq: i64,
    ) -> bool {
        self.owned_execution(key, runtime_generation, turn_id, execution_seq)
            .is_some_and(|execution| !execution.blocked && execution.cancel.is_none())
    }

    fn owned_execution(
        &self,
        key: SessionKey,
        runtime_generation: u64,
        turn_id: &str,
        execution_seq: i64,
    ) -> Option<Execution> {
        let state = self.state.borrow();
        let session = state.session(key)?;
        let execution = session.lifecycle.active()?;
        (session.lifecycle.generation() == runtime_generation
            && execution.turn_id == turn_id
            && execution.seq == execution_seq)
            .then(|| execution.clone())
    }

    pub fn execution_can_cancel(
        &self,
        key: SessionKey,
        runtime_generation: u64,
        turn_id: &str,
        execution_seq: i64,
    ) -> bool {
        self.owned_execution(key, runtime_generation, turn_id, execution_seq)
            .is_some_and(|execution| execution.cancel.is_none())
    }

    pub fn release_answer_waiter(&mut self, key: SessionKey, id: &str, attempt_id: u64) {
        let mut state = self.state.borrow_mut();
        let key = state.ids.current(key);
        if let Some(table) = state.requests.get_mut(&key) {
            table.release_answer_waiter(id, attempt_id);
        }
    }

    pub fn finish_request_answer(
        &self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
        outcome: Outcome,
        receipt: Value,
    ) -> bool {
        let resolved = {
            let mut state = self.state.borrow_mut();
            let key = state.ids.current(key);
            state
                .requests
                .get_mut(&key)
                .and_then(|table| {
                    table.deliver_with_receipt(
                        id,
                        attempt_id,
                        answer,
                        Resolution {
                            outcome,
                            answer: Some(answer.clone()),
                        },
                        receipt,
                    )
                })
                .is_some()
        };
        if resolved {
            self.unblock_if_settled(key);
        }
        resolved
    }

    pub fn retry_request_answer(
        &self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let mut state = self.state.borrow_mut();
        let key = state.ids.current(key);
        state
            .requests
            .get_mut(&key)
            .is_some_and(|table| table.retry_answer(id, attempt_id, answer))
    }

    pub fn fail_request_answer(
        &self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let mut state = self.state.borrow_mut();
        let key = state.ids.current(key);
        state
            .requests
            .get_mut(&key)
            .is_some_and(|table| table.fail_answer(id, attempt_id, answer))
    }

    /// Settle an old delivery failure only when the provider has already
    /// withdrawn the Request. This deliberately does not change Session or
    /// execution state, which may belong to a replacement runtime.
    pub fn fail_withdrawn_request_answer(
        &self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let mut state = self.state.borrow_mut();
        let key = state.ids.current(key);
        state
            .requests
            .get_mut(&key)
            .is_some_and(|table| table.fail_withdrawn_answer(id, attempt_id, answer))
    }

    /// Close pending Requests as canceled: all of them, or the one the
    /// provider withdrew.
    pub fn cancel_requests(
        &self,
        key: SessionKey,
        provider_key: Option<&str>,
    ) -> Vec<RequestRecord> {
        let closed = {
            let mut state = self.state.borrow_mut();
            let key = state.ids.current(key);
            state
                .requests
                .get_mut(&key)
                .map(|table| table.cancel(provider_key))
                .unwrap_or_default()
        };
        if !closed.is_empty() {
            self.unblock_if_settled(key);
        }
        closed
    }

    fn unblock_if_settled(&self, key: SessionKey) {
        let (generation, seq) = {
            let state = self.state.borrow();
            let key = state.ids.current(key);
            let Some(session) = state.sessions.get(&key) else {
                return;
            };
            let Some(execution) = session.lifecycle.active() else {
                return;
            };
            if state
                .requests
                .get(&key)
                .is_some_and(RequestTable::has_pending)
            {
                return;
            }
            (session.lifecycle.generation(), execution.seq)
        };
        let _ = self.transition(key, generation, &Event::Unblocked { seq }, None);
    }
}
