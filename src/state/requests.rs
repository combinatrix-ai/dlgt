use serde_json::Value;

use super::{SessionKey, State, now_ms};
use crate::lifecycle::{Event, Execution};
use crate::protocol::SessionState;
use crate::requests::{
    Answer, AnswerClaim, Outcome, RequestDraft, RequestRecord, RequestTable, Resolution,
};

impl State {
    /// Open a Request and block the Session on it. A Session that is not
    /// running an execution cannot be blocked, so the Request is not opened.
    /// Returns only the Request ID so storing a large draft never clones its
    /// summary or input under the Hub lock.
    pub fn open_request(&mut self, key: SessionKey, draft: RequestDraft) -> Option<String> {
        let key = self.ids.current(key);
        let slot = self.slots.get(&key)?;
        let execution = slot.lifecycle.active()?;
        if execution.cancel.is_some() {
            return None;
        }
        let (generation, seq) = (slot.lifecycle.generation(), execution.seq);
        let id = self
            .requests
            .entry(key)
            .or_default()
            .open_id(draft, Some(seq), now_ms());
        self.changed(key);
        let _ = self.transition(key, generation, &Event::Blocked { seq }, None);
        Some(id)
    }

    pub fn request(&self, key: SessionKey, id: &str) -> Option<&RequestRecord> {
        self.requests.get(&self.ids.current(key))?.get(id)
    }

    pub fn pending_requests(&self, key: SessionKey) -> Vec<RequestRecord> {
        self.requests
            .get(&self.ids.current(key))
            .map(RequestTable::pending)
            .unwrap_or_default()
    }

    pub fn begin_request_answer(
        &mut self,
        key: SessionKey,
        id: &str,
        answer: &Answer,
    ) -> Option<AnswerClaim> {
        let key = self.ids.current(key);
        let claim = self.requests.get_mut(&key)?.begin_answer(id, answer)?;
        if matches!(claim, AnswerClaim::Started(_)) {
            self.changed(key);
        }
        Some(claim)
    }

    pub fn answer_attempt_status(
        &self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
    ) -> Option<(crate::requests::AnswerAttemptState, Option<Resolution>)> {
        self.requests
            .get(&self.ids.current(key))?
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
        let key = self.ids.current(key);
        let Some(slot) = self.slots.get(&key) else {
            return false;
        };
        if slot.lifecycle.generation() != runtime_generation
            || !matches!(slot.state(), SessionState::Busy | SessionState::Blocked)
            || slot.active_turn_id() != Some(turn_id)
        {
            return false;
        }
        let Some(turn) = self.turns.get(turn_id) else {
            return false;
        };
        if !turn.state.is_active() {
            return false;
        }
        let Some(request) = self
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
    ) -> Option<&Execution> {
        let slot = self.slot(key)?;
        let execution = slot.lifecycle.active()?;
        (slot.lifecycle.generation() == runtime_generation
            && execution.turn_id == turn_id
            && execution.seq == execution_seq)
            .then_some(execution)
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
        let key = self.ids.current(key);
        if self
            .requests
            .get_mut(&key)
            .is_some_and(|table| table.release_answer_waiter(id, attempt_id))
        {
            self.changed(key);
        }
    }

    pub fn finish_request_answer(
        &mut self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
        outcome: Outcome,
        receipt: Value,
    ) -> bool {
        let key = self.ids.current(key);
        let resolved = self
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
            .is_some();
        if resolved {
            self.changed(key);
            self.unblock_if_settled(key);
        }
        resolved
    }

    pub fn retry_request_answer(
        &mut self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let key = self.ids.current(key);
        let retried = self
            .requests
            .get_mut(&key)
            .is_some_and(|table| table.retry_answer(id, attempt_id, answer));
        if retried {
            self.changed(key);
        }
        retried
    }

    pub fn fail_request_answer(
        &mut self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let key = self.ids.current(key);
        let failed = self
            .requests
            .get_mut(&key)
            .is_some_and(|table| table.fail_answer(id, attempt_id, answer));
        if failed {
            self.changed(key);
        }
        failed
    }

    /// Settle an old delivery failure only when the provider has already
    /// withdrawn the Request. This deliberately does not change Session or
    /// execution state, which may belong to a replacement runtime.
    pub fn fail_withdrawn_request_answer(
        &mut self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let key = self.ids.current(key);
        let failed = self
            .requests
            .get_mut(&key)
            .is_some_and(|table| table.fail_withdrawn_answer(id, attempt_id, answer));
        if failed {
            self.changed(key);
        }
        failed
    }

    /// Close pending Requests as canceled: all of them, or the one the
    /// provider withdrew. Returns the Requests it closed; one whose answer is
    /// being delivered is only marked withdrawn and settles with that answer.
    pub fn cancel_requests(
        &mut self,
        key: SessionKey,
        provider_key: Option<&str>,
    ) -> Vec<RequestRecord> {
        let key = self.ids.current(key);
        let closed = self
            .requests
            .get_mut(&key)
            .map(|table| table.cancel(provider_key))
            .unwrap_or_default();
        if !closed.is_empty() {
            self.changed(key);
            self.unblock_if_settled(key);
        }
        closed
    }

    fn unblock_if_settled(&mut self, key: SessionKey) {
        let key = self.ids.current(key);
        let Some(slot) = self.slots.get(&key) else {
            return;
        };
        let Some(execution) = slot.lifecycle.active() else {
            return;
        };
        if self
            .requests
            .get(&key)
            .is_some_and(RequestTable::has_pending)
        {
            return;
        }
        let (generation, seq) = (slot.lifecycle.generation(), execution.seq);
        let _ = self.transition(key, generation, &Event::Unblocked { seq }, None);
    }
}
