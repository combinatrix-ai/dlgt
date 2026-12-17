use serde_json::Value;

use super::{ExecLease, GenLease, SessionKey, State, now_ms};
use crate::lifecycle::{Event, Execution};
use crate::protocol::SessionState;
use crate::requests::{
    Answer, AnswerClaim, ClosedRequest, DeliveryGate, Outcome, ProviderRequest, RequestDraft,
    RequestRecord, Resolution,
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
            .open_id(draft, Some(lease), now_ms());
        self.changed(key);
        let _ = self.transition(lease.owner, &Event::Blocked { seq: lease.seq }, None);
        Some(id)
    }

    pub fn request(&self, key: SessionKey, id: &str) -> Option<&RequestRecord> {
        self.requests.get(&self.ids.current(key))?.get(id)
    }

    /// The Requests the caller can answer now, oldest first: answerable,
    /// and blocking the active execution of the generation that owns the
    /// Session. Any other retained Request is still found by `request`, for
    /// its receipt, but is never offered as open.
    pub fn open_requests(&self, key: SessionKey) -> Vec<RequestRecord> {
        let Some(table) = self.requests.get(&self.ids.current(key)) else {
            return Vec::new();
        };
        table
            .answerable()
            .filter(|record| {
                record
                    .execution()
                    .is_some_and(|execution| self.active(execution).is_some())
            })
            .cloned()
            .collect()
    }

    /// The gate of answer attempt `attempt_id` of `request_id`, while that
    /// answer may still be handed to the process of the generation `runtime`
    /// names: the Request is still answerable, and that generation's active
    /// execution, which the Request blocks, still runs. Checked in the same
    /// critical section that hands the answer over, so a withdrawal or a new
    /// execution either comes first and stops the answer, or finds it
    /// handed; one that comes while the answer waits in the writer's queue
    /// closes the gate, and the writer withholds the answer.
    pub fn answer_deliverable(
        &self,
        runtime: GenLease,
        request_id: &str,
        attempt_id: u64,
    ) -> Option<DeliveryGate> {
        let request = self.request(runtime.key, request_id)?;
        let deliverable = request.answerable()
            && request.execution().is_some_and(|execution| {
                execution.gen_lease() == runtime
                    && self.answer_attempt_owns_execution(execution, request_id, attempt_id)
            });
        if !deliverable {
            return None;
        }
        self.requests
            .get(&self.ids.current(runtime.key))?
            .answer_gate(request_id, attempt_id)
    }

    /// Record that answer attempt `attempt_id` of `request_id` went to the
    /// provider's transport: a cancel no longer answers that Request.
    pub fn mark_answer_handed(&mut self, key: SessionKey, request_id: &str, attempt_id: u64) {
        if let Some(table) = self.requests.get_mut(&self.ids.current(key)) {
            table.hand_answer(request_id, attempt_id);
        }
    }

    /// The provider keys of the ACP permission requests the execution
    /// `lease` names still waits on: answerable, and with no answer handed
    /// to the transport.
    pub fn acp_permissions_of(&self, lease: ExecLease) -> Vec<String> {
        let Some(table) = self.requests.get(&self.ids.current(lease.key())) else {
            return Vec::new();
        };
        table
            .answerable()
            .filter(|record| {
                record.execution() == Some(lease)
                    && !record.answer_handed()
                    && matches!(record.draft.provider, ProviderRequest::AcpPermission { .. })
            })
            .map(|record| record.draft.provider_key.clone())
            .collect()
    }

    /// Close the ACP permission requests of the generation `lease` names
    /// that no answer was handed for, before its process is told they are
    /// cancelled: an answer arriving meanwhile finds them closed instead of
    /// racing that reply. Returns what it closed.
    pub fn withdraw_acp_permissions(&mut self, lease: GenLease) -> Vec<ClosedRequest> {
        if !self.is_current(lease) {
            return Vec::new();
        }
        let key = self.ids.current(lease.key);
        let closed = self
            .requests
            .get_mut(&key)
            .map(|table| {
                table.cancel(|record| {
                    record
                        .execution()
                        .is_some_and(|execution| execution.gen_lease() == lease)
                        && !record.answer_handed()
                        && matches!(record.draft.provider, ProviderRequest::AcpPermission { .. })
                })
            })
            .unwrap_or_default();
        self.settle_closed(key, &closed);
        closed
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
            && request.execution() == Some(lease)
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
        let Some(delivered) = self.requests.get_mut(&key).and_then(|table| {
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
        }) else {
            return false;
        };
        self.changed(key);
        self.unblock_if_settled(delivered.execution());
        true
    }

    pub fn retry_request_answer(
        &mut self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let key = self.ids.current(key);
        let execution = self.request_execution(key, id);
        let retried = self
            .requests
            .get_mut(&key)
            .is_some_and(|table| table.retry_answer(id, attempt_id, answer));
        if retried {
            self.changed(key);
            // An attempt the provider withdrew meanwhile fails rather than
            // waiting for another answer.
            self.unblock_if_settled(execution);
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
    /// withdrawn the Request. Only the execution the Request blocked can
    /// resume: the Session may belong to a replacement runtime by now.
    pub fn fail_withdrawn_request_answer(
        &mut self,
        key: SessionKey,
        id: &str,
        attempt_id: u64,
        answer: &Answer,
    ) -> bool {
        let key = self.ids.current(key);
        let execution = self.request_execution(key, id);
        let failed = self
            .requests
            .get_mut(&key)
            .is_some_and(|table| table.fail_withdrawn_answer(id, attempt_id, answer));
        if failed {
            self.changed(key);
            self.unblock_if_settled(execution);
        }
        failed
    }

    /// Close, as canceled, the answerable Request of its own generation the
    /// provider of `lease` withdrew, and report how many it closed. One whose
    /// answer is being delivered is only marked withdrawn and settles with
    /// that answer; either way it no longer blocks its execution. An answer
    /// still waiting in the writer's queue is withheld: the provider may ask
    /// again under the same key, and that answer must not reach the new
    /// request. A replaced provider's withdrawal closes nothing: its Requests
    /// closed when it lost the Session, and the key may name a newer one's.
    pub fn cancel_requests(&mut self, lease: GenLease, provider_key: &str) -> usize {
        if !self.is_current(lease) {
            return 0;
        }
        let key = self.ids.current(lease.key);
        let withdrawn = |record: &RequestRecord| {
            record.draft.provider_key == provider_key
                && record
                    .execution()
                    .is_some_and(|execution| execution.gen_lease() == lease)
        };
        let closed = self
            .requests
            .get_mut(&key)
            .map(|table| {
                table.withhold_answers(withdrawn);
                table.cancel(withdrawn)
            })
            .unwrap_or_default();
        self.settle_closed(key, &closed);
        closed.len()
    }

    /// Publish what a cancel closed or withdrew, and resume each execution
    /// it left with nothing to answer.
    fn settle_closed(&mut self, key: SessionKey, closed: &[ClosedRequest]) {
        if !closed.is_empty() {
            self.changed(key);
        }
        for request in closed {
            self.unblock_if_settled(request.execution);
        }
    }

    /// The execution the Request `id` blocks, read before settling the
    /// Request can let retention drop it.
    fn request_execution(&self, key: SessionKey, id: &str) -> Option<ExecLease> {
        self.requests.get(&key)?.get(id)?.execution()
    }

    /// An execution is blocked exactly while one of its own Requests is
    /// pending: once the last one settles, that execution resumes. A Request
    /// of a replaced generation neither holds nor resumes its successor's
    /// execution, and its own lease no longer reaches the Session.
    fn unblock_if_settled(&mut self, execution: Option<ExecLease>) {
        let Some(execution) = execution else {
            return;
        };
        let key = self.ids.current(execution.key());
        if self
            .requests
            .get(&key)
            .is_some_and(|table| table.blocks(execution))
        {
            return;
        }
        let _ = self.transition(
            execution.owner,
            &Event::Unblocked { seq: execution.seq },
            None,
        );
    }
}
