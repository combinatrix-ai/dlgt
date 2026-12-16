use serde_json::Value;

use super::{Store, now_ms};
use crate::lifecycle::{Event, Execution};
use crate::protocol::SessionState;
use crate::requests::{
    Answer, AnswerClaim, Outcome, RequestDraft, RequestRecord, RequestTable, Resolution,
};

impl Store {
    /// Open a Request and block the Session on it. A Session that is not
    /// running an execution cannot be blocked, so the Request is not opened.
    pub fn open_request(&self, session_id: &str, draft: RequestDraft) -> Option<RequestRecord> {
        let (generation, seq, uid) = {
            let state = self.state.borrow();
            let session = state.sessions.get(session_id)?;
            let execution = session.lifecycle.active()?;
            if execution.cancel.is_some() {
                return None;
            }
            (
                session.lifecycle.generation(),
                execution.seq,
                session.uid.clone(),
            )
        };
        let record = self
            .state
            .borrow_mut()
            .requests
            .entry(uid)
            .or_default()
            .open(draft, Some(seq), now_ms());
        let _ = self.transition(session_id, generation, &Event::Blocked { seq }, None);
        Some(record)
    }

    pub fn request(&self, session_id: &str, id: &str) -> Option<RequestRecord> {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let state = self.state.borrow();
        let uid = &state.sessions.get(session_id)?.uid;
        state.requests.get(uid)?.get(id).cloned()
    }

    pub fn pending_requests(&self, uid: &str) -> Vec<RequestRecord> {
        self.state
            .borrow()
            .requests
            .get(uid)
            .map(RequestTable::pending)
            .unwrap_or_default()
    }

    pub fn begin_request_answer(
        &self,
        session_id: &str,
        id: &str,
        answer: &Answer,
    ) -> Option<AnswerClaim> {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let mut state = self.state.borrow_mut();
        let uid = state.sessions.get(session_id)?.uid.clone();
        state.requests.get_mut(&uid)?.begin_answer(id, answer)
    }

    pub fn answer_attempt_status(
        &self,
        session_id: &str,
        id: &str,
        attempt_id: u64,
    ) -> Option<(crate::requests::AnswerAttemptState, Option<Resolution>)> {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let state = self.state.borrow();
        let uid = &state.sessions.get(session_id)?.uid;
        state
            .requests
            .get(uid)?
            .answer_attempt_status(id, attempt_id)
    }

    pub fn answer_attempt_owns_execution(
        &self,
        session_id: &str,
        runtime_generation: u64,
        request_id: &str,
        attempt_id: u64,
        turn_id: &str,
    ) -> bool {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let state = self.state.borrow();
        let Some(session) = state.sessions.get(session_id) else {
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
            .get(&session.uid)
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
        session_id: &str,
        runtime_generation: u64,
        turn_id: &str,
        execution_seq: i64,
    ) -> bool {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        self.owned_execution(session_id, runtime_generation, turn_id, execution_seq)
            .is_some_and(|execution| !execution.blocked && execution.cancel.is_none())
    }

    fn owned_execution(
        &self,
        session_id: &str,
        runtime_generation: u64,
        turn_id: &str,
        execution_seq: i64,
    ) -> Option<Execution> {
        let state = self.state.borrow();
        let session = state.sessions.get(session_id)?;
        let execution = session.lifecycle.active()?;
        (session.lifecycle.generation() == runtime_generation
            && execution.turn_id == turn_id
            && execution.seq == execution_seq)
            .then(|| execution.clone())
    }

    pub fn execution_can_cancel(
        &self,
        session_id: &str,
        runtime_generation: u64,
        turn_id: &str,
        execution_seq: i64,
    ) -> bool {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        self.owned_execution(session_id, runtime_generation, turn_id, execution_seq)
            .is_some_and(|execution| execution.cancel.is_none())
    }

    pub fn release_answer_waiter(&mut self, session_id: &str, id: &str, attempt_id: u64) {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let mut state = self.state.borrow_mut();
        let Some(uid) = state
            .sessions
            .get(session_id)
            .map(|session| session.uid.clone())
        else {
            return;
        };
        if let Some(table) = state.requests.get_mut(&uid) {
            table.release_answer_waiter(id, attempt_id);
        }
    }

    pub fn finish_request_answer(
        &self,
        session_id: &str,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
        outcome: Outcome,
        receipt: Value,
    ) -> bool {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let resolved = {
            let mut state = self.state.borrow_mut();
            let Some(uid) = state
                .sessions
                .get(session_id)
                .map(|session| session.uid.clone())
            else {
                return false;
            };
            state
                .requests
                .get_mut(&uid)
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
            self.unblock_if_settled(session_id);
        }
        resolved
    }

    pub fn retry_request_answer(
        &self,
        session_id: &str,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let mut state = self.state.borrow_mut();
        let Some(uid) = state
            .sessions
            .get(session_id)
            .map(|session| session.uid.clone())
        else {
            return false;
        };
        state
            .requests
            .get_mut(&uid)
            .is_some_and(|table| table.retry_answer(id, attempt_id, answer))
    }

    pub fn fail_request_answer(
        &self,
        session_id: &str,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let mut state = self.state.borrow_mut();
        let Some(uid) = state
            .sessions
            .get(session_id)
            .map(|session| session.uid.clone())
        else {
            return false;
        };
        state
            .requests
            .get_mut(&uid)
            .is_some_and(|table| table.fail_answer(id, attempt_id, answer))
    }

    /// Settle an old delivery failure only when the provider has already
    /// withdrawn the Request. This deliberately does not change Session or
    /// execution state, which may belong to a replacement runtime.
    pub fn fail_withdrawn_request_answer(
        &self,
        session_id: &str,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let mut state = self.state.borrow_mut();
        let Some(uid) = state
            .sessions
            .get(session_id)
            .map(|session| session.uid.clone())
        else {
            return false;
        };
        state
            .requests
            .get_mut(&uid)
            .is_some_and(|table| table.fail_withdrawn_answer(id, attempt_id, answer))
    }

    /// Close pending Requests as canceled: all of them, or the one the
    /// provider withdrew.
    pub fn cancel_requests(
        &self,
        session_id: &str,
        provider_key: Option<&str>,
    ) -> Vec<RequestRecord> {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let closed = {
            let mut state = self.state.borrow_mut();
            let Some(uid) = state.sessions.get(session_id).map(|s| s.uid.clone()) else {
                return Vec::new();
            };
            state
                .requests
                .get_mut(&uid)
                .map(|table| table.cancel(provider_key))
                .unwrap_or_default()
        };
        if !closed.is_empty() {
            self.unblock_if_settled(session_id);
        }
        closed
    }

    fn unblock_if_settled(&self, session_id: &str) {
        let (generation, seq) = {
            let state = self.state.borrow();
            let Some(session) = state.sessions.get(session_id) else {
                return;
            };
            let Some(execution) = session.lifecycle.active() else {
                return;
            };
            if state
                .requests
                .get(&session.uid)
                .is_some_and(RequestTable::has_pending)
            {
                return;
            }
            (session.lifecycle.generation(), execution.seq)
        };
        let _ = self.transition(session_id, generation, &Event::Unblocked { seq }, None);
    }
}
