use serde_json::Value;

use super::{ExecLease, GenLease, SessionKey, State, now_ms};
use crate::lifecycle::{Event, Execution};
use crate::protocol::SessionState;
use crate::requests::{
    Answer, AnswerClaim, Outcome, RequestDraft, RequestRecord, RequestTable, Resolution,
};

impl State {
    /// Open a Request for the execution `lease` names and block the Session
    /// on it. Only the running execution of the generation that owns the
    /// Session can be blocked, and not while it is being canceled, so
    /// otherwise the Request is not opened. Returns only the Request ID so
    /// storing a large draft never clones its summary or input under the Hub
    /// lock.
    pub fn open_request(&mut self, lease: ExecLease, draft: RequestDraft) -> Option<String> {
        if self.active(lease)?.cancel.is_some() {
            return None;
        }
        let key = self.ids.current(lease.key());
        let id = self
            .requests
            .entry(key)
            .or_default()
            .open_id(draft, Some(lease.seq), now_ms());
        self.changed(key);
        let _ = self.transition(lease.owner, &Event::Blocked { seq: lease.seq }, None);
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

    /// Whether the answer attempt `attempt_id` of `request_id` is still
    /// delivering to the execution `lease` names, which still runs.
    pub fn answer_attempt_owns_execution(
        &self,
        lease: ExecLease,
        request_id: &str,
        attempt_id: u64,
    ) -> bool {
        let key = self.ids.current(lease.key());
        let Some(slot) = self.slots.get(&key) else {
            return false;
        };
        if !matches!(slot.state(), SessionState::Busy | SessionState::Blocked)
            || self.active(lease).is_none()
            || !self
                .execution_of(lease)
                .is_some_and(|execution| execution.state().is_active())
        {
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
            && request.execution_seq == Some(lease.seq)
    }

    /// The execution `lease` names is running: busy, not blocked, not
    /// canceling.
    pub fn execution_is_current(&self, lease: ExecLease) -> bool {
        self.active(lease)
            .is_some_and(|execution| !execution.blocked && execution.cancel.is_none())
    }

    pub fn execution_can_cancel(&self, lease: ExecLease) -> bool {
        self.active(lease)
            .is_some_and(|execution: &Execution| execution.cancel.is_none())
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

    /// Close, as canceled, the pending Request the provider of `lease`
    /// withdrew. Returns the Requests it closed; one whose answer is being
    /// delivered is only marked withdrawn and settles with that answer. A
    /// replaced provider's withdrawal closes nothing: its Requests closed
    /// when it lost the Session, and the key may name a newer one's.
    pub fn cancel_requests(&mut self, lease: GenLease, provider_key: &str) -> Vec<RequestRecord> {
        if !self.is_current(lease) {
            return Vec::new();
        }
        let key = self.ids.current(lease.key);
        let closed = self
            .requests
            .get_mut(&key)
            .map(|table| table.cancel(Some(provider_key)))
            .unwrap_or_default();
        if !closed.is_empty() {
            self.changed(key);
            self.unblock_if_settled(key);
        }
        closed
    }

    /// A Session is blocked exactly while one of its Requests is pending:
    /// once the last one settles, whichever execution is blocked on them now
    /// resumes. Request settlement is owned by the Request and its answer
    /// attempt rather than by a generation, so the execution comes from the
    /// lifecycle in this same critical section.
    fn unblock_if_settled(&mut self, key: SessionKey) {
        let key = self.ids.current(key);
        if self
            .requests
            .get(&key)
            .is_some_and(RequestTable::has_pending)
        {
            return;
        }
        let Some(lease) = self
            .gen_lease(key)
            .and_then(|lease| self.active_execution(lease))
        else {
            return;
        };
        let _ = self.transition(lease.owner, &Event::Unblocked { seq: lease.seq }, None);
    }
}
