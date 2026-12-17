use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::{Value, json};

use super::LiveSession;
use crate::error::{Code, WithCode, fail};
use crate::messages::{Decider, Decision, MessageBody};
use crate::protocol::SessionRecord;
use crate::provider::{DeliveryCertainty, DeliveryFailure};
use crate::providers::{AgentRuntime, AnswerLine, HandedAnswer, Written, sanitize_message};
use crate::requests::{
    Answer, AnswerAttemptState, AnswerClaim, Outcome, ProviderRequest, RequestKind, RequestRecord,
};
use crate::server::rpc::params_string;
use crate::server::{Daemon, test_pause};
use crate::state::{LiveRuntime, SessionKey, State};

/// How long a duplicate answer waits for the delivery already in flight.
const ANSWER_ATTEMPT_WAIT: Duration = Duration::from_mins(1);

/// What became of an answer at its provider's writer.
enum HandOff {
    Handed(HandedAnswer),
    /// The Request stopped waiting for the answer first.
    Unwanted,
    /// The writer could not take the answer.
    Refused(String),
}

impl Daemon {
    /// Answer a pending Request. Idempotent by Request: the same answer
    /// replays the original receipt, a different one is rejected.
    pub(crate) fn answer_request(&self, params: &Value) -> Result<Value> {
        // Only the process of the generation found here may carry the
        // answer, and only to the execution its Request blocks.
        let LiveSession {
            key,
            session,
            runtime,
            ..
        } = self.live_session(params_string(params, "session")?)?;
        let request_id = params_string(params, "request")?;
        let answer = Answer::parse(params)?;
        let record = self
            .hub
            .with(|state| state.request(key, request_id).cloned())
            .with_context(|| format!("Session {} has no Request {request_id}", session.id))
            .code(Code::RequestNotFound)?;
        let (outcome, payload) = record.reply(&answer)?;
        let line = runtime
            .handle
            .answer_line(&record.draft.provider_key, &payload)?;
        let (claim, waited) = self.claim_request_answer(key, &session, &record, &answer)?;
        if let AnswerClaim::Replay(resolution) = claim {
            // Build the receipt while a waiter still pins the Request against
            // retention trimming, then release it.
            let receipt = self.answer_receipt(key, &record, resolution.outcome, None, None);
            if let Some(attempt_id) = waited {
                self.hub
                    .with(|state| state.release_answer_waiter(key, &record.id, attempt_id));
            }
            return receipt;
        }
        let AnswerClaim::Started(attempt_id) = claim else {
            fail!(RequestFailed, "answer attempt could not be claimed");
        };
        let cursor = match self
            .hub
            .with(|state| Self::accept_with_cursor(state, key, |_| Ok(())))
        {
            Ok(((), cursor)) => cursor,
            Err(error) => {
                let failure = DeliveryFailure::not_handed(error.to_string());
                self.handle_answer_delivery_failure(
                    key, &runtime, &record, &answer, attempt_id, &failure,
                );
                return Err(error);
            }
        };
        let receipt_extra =
            match self.deliver_answer(key, &runtime, &record, &answer, attempt_id, line) {
                Ok(receipt_extra) => receipt_extra,
                Err(failure) => {
                    self.handle_answer_delivery_failure(
                        key, &runtime, &record, &answer, attempt_id, &failure,
                    );
                    fail!(
                        RequestDeliveryFailed,
                        "delivery failed for Request {}",
                        record.id
                    );
                }
            };
        self.finish_answer(key, &record, &answer, attempt_id, outcome, &receipt_extra)?;
        // The delivery's own fields, not a re-read: retention may already
        // have trimmed this Request from the table.
        self.answer_receipt(key, &record, outcome, Some(cursor), Some(&receipt_extra))
    }

    fn claim_request_answer(
        &self,
        key: SessionKey,
        session: &SessionRecord,
        record: &RequestRecord,
        answer: &Answer,
    ) -> Result<(AnswerClaim, Option<u64>)> {
        let claim = self
            .hub
            .with(|state| state.begin_request_answer(key, &record.id, answer))
            .with_context(|| format!("Session {} has no Request {}", session.id, record.id))
            .code(Code::RequestNotFound)?;
        match claim {
            AnswerClaim::Started(_) | AnswerClaim::Replay(_) => Ok((claim, None)),
            AnswerClaim::Conflict => fail!(
                RequestResolved,
                "Request {} was answered with a different decision",
                record.id
            ),
            AnswerClaim::Failed => fail!(
                RequestFailed,
                "Request {} failed or its execution ended before an answer was delivered",
                record.id
            ),
            AnswerClaim::Waiting(attempt_id) => {
                let sending = |state: &State| {
                    matches!(
                        state.answer_attempt_status(key, &record.id, attempt_id),
                        Some((AnswerAttemptState::Sending, _))
                    )
                };
                let deadline = Instant::now() + ANSWER_ATTEMPT_WAIT;
                self.hub
                    .wait_until(deadline, |state| (!sending(state)).then_some(()));
                // The attempt can settle between the wait and this step, so
                // decide from what holds now.
                self.hub.with(|state| {
                    let status = state.answer_attempt_status(key, &record.id, attempt_id);
                    if let Some((AnswerAttemptState::Delivered, Some(resolution))) = status {
                        // The waiter keeps the Request pinned until the
                        // caller has built the replayed receipt.
                        return Ok((AnswerClaim::Replay(resolution), Some(attempt_id)));
                    }
                    state.release_answer_waiter(key, &record.id, attempt_id);
                    match status {
                        Some((AnswerAttemptState::Sending, _)) => fail!(
                            RequestBusy,
                            "answer delivery is still in progress for {}",
                            record.id
                        ),
                        Some((AnswerAttemptState::Retryable | AnswerAttemptState::Failed, _)) => {
                            fail!(
                                RequestDeliveryFailed,
                                "answer attempt failed for Request {}",
                                record.id
                            )
                        }
                        _ => fail!(
                            RequestFailed,
                            "answer attempt disappeared for {}",
                            record.id
                        ),
                    }
                })
            }
        }
    }

    fn answer_receipt(
        &self,
        key: SessionKey,
        record: &RequestRecord,
        outcome: Outcome,
        cursor: Option<String>,
        delivered: Option<&serde_json::Map<String, Value>>,
    ) -> Result<Value> {
        let current = self.session(key)?;
        let mut latest = self
            .hub
            .with(|state| state.request(key, &record.id).cloned())
            .unwrap_or_else(|| record.clone());
        if let Some(delivered) = delivered {
            latest.answer_receipt = Some(Value::Object(delivered.clone()));
        }
        let mut value = json!({
            "session": self.public_session(key, &current),
            "request": {"id": record.id, "resolution": outcome.as_str()},
        });
        if let Some(extra) = latest.answer_receipt
            && let Some(object) = extra.as_object()
        {
            for (name, field) in object {
                value["request"][name] = field.clone();
            }
        }
        if let Some(cursor) = cursor {
            value["cursor"] = json!(cursor);
        } else {
            value["replayed"] = json!(true);
        }
        Ok(value)
    }

    /// Deliver an answer to the process of the generation `runtime` names.
    /// The last check that the Request still waits for this answer and the
    /// hand-off to that process's writer share one critical section: a
    /// withdrawal, a cancel, or a restart either comes first and stops the
    /// answer, or finds it already on its way. Only the write itself is
    /// awaited outside the Hub.
    fn deliver_answer(
        &self,
        key: SessionKey,
        runtime: &LiveRuntime,
        record: &RequestRecord,
        answer: &Answer,
        attempt_id: u64,
        line: AnswerLine,
    ) -> std::result::Result<serde_json::Map<String, Value>, DeliveryFailure> {
        let mut receipt_extra = serde_json::Map::new();
        test_pause("DLGT_TEST_PAUSE_BEFORE_ANSWER_DELIVERY_MS");
        if let Some(reason) = self.steer_denial_reason(runtime, record, answer, attempt_id)? {
            receipt_extra.insert("reason_delivered".to_owned(), json!(reason.is_ok()));
            if let Err(error) = reason {
                receipt_extra.insert("reason_error".to_owned(), json!(error));
            }
        }
        let hand_off = self.hub.with(|state| {
            let Some(gate) = state.answer_deliverable(runtime.lease, &record.id, attempt_id) else {
                return HandOff::Unwanted;
            };
            match runtime.handle.hand_answer(line, gate) {
                Ok(handed) => {
                    state.mark_answer_handed(key, &record.id, attempt_id);
                    HandOff::Handed(handed)
                }
                Err(error) => HandOff::Refused(error),
            }
        });
        let handed = match hand_off {
            HandOff::Handed(handed) => handed,
            HandOff::Unwanted => return Err(no_longer_waits(record)),
            HandOff::Refused(error) => {
                // A writer that cannot take a line is stuck or gone: the
                // process cannot be trusted with the execution any more.
                runtime.handle.force_stop();
                return Err(DeliveryFailure::not_handed(error));
            }
        };
        match handed.written() {
            Ok(Written::Sent) => {}
            // The Request stopped waiting while the answer waited in the
            // writer's queue: not a byte of it went out.
            Ok(Written::Withheld) => return Err(no_longer_waits(record)),
            Err(error) => {
                // The provider may have read part of the answer: its process
                // cannot be trusted with the execution any more.
                runtime.handle.force_stop();
                return Err(DeliveryFailure::ambiguous(error));
            }
        }
        if let ProviderRequest::AcpPermission { options } = &record.draft.provider {
            if matches!(answer, Answer::Deny { message: Some(_) }) {
                receipt_extra.insert("reason_delivered".to_owned(), json!(false));
                receipt_extra.insert(
                    "reason_error".to_owned(),
                    json!("the ACP harness cannot deliver a denial reason"),
                );
            }
            let allow = matches!(answer, Answer::Allow);
            if let Some(choice) = crate::requests::acp_permission_choice(options, allow)
                && choice.always
            {
                let text = format!("ACP offered only {}; selected that option", choice.kind);
                self.hub.with(|state| {
                    state.append_execution_message(
                        key,
                        record.execution_seq(),
                        MessageBody::notice(&text),
                    )
                });
                receipt_extra.insert("notice".to_owned(), json!(text));
            }
        }
        Ok(receipt_extra)
    }

    /// Steer the Codex turn a denied approval belongs to with the denial's
    /// reason, which the approval's reply cannot carry, while the Request
    /// still waits for that answer. The steer is rendered outside the Hub
    /// and handed to the writer, behind the answer's gate, in the critical
    /// section that finds the Request still waiting: a withdrawal either
    /// comes first and stops the steer, or has the writer withhold it.
    /// Returns whether the reason went out, or nothing for an answer without
    /// such a reason.
    fn steer_denial_reason(
        &self,
        runtime: &LiveRuntime,
        record: &RequestRecord,
        answer: &Answer,
        attempt_id: u64,
    ) -> std::result::Result<Option<std::result::Result<(), String>>, DeliveryFailure> {
        let AgentRuntime::Codex {
            control, thread_id, ..
        } = &*runtime.handle
        else {
            return Ok(None);
        };
        let Answer::Deny {
            message: Some(message),
        } = answer
        else {
            return Ok(None);
        };
        if !matches!(
            &record.draft.provider,
            ProviderRequest::CodexCommand
                | ProviderRequest::CodexFileChange
                | ProviderRequest::CodexPermissions { .. }
        ) {
            return Ok(None);
        }
        let provider_turn_id = self.hub.with(|state| {
            state
                .answer_deliverable(runtime.lease, &record.id, attempt_id)
                .map(|_| {
                    record.execution().and_then(|execution| {
                        state
                            .execution_of(execution)?
                            .provider_turn_id()
                            .map(str::to_owned)
                    })
                })
        });
        let Some(provider_turn_id) = provider_turn_id else {
            return Err(no_longer_waits(record));
        };
        let Some(turn_id) = provider_turn_id else {
            return Ok(Some(Err(
                "Codex has not acknowledged the active turn".to_owned()
            )));
        };
        let (line, steer) = match control.render_steer(thread_id, &turn_id, message) {
            Ok(rendered) => rendered,
            Err(error) => return Ok(Some(Err(sanitize_message(&error.to_string())))),
        };
        let handed = self.hub.with(|state| {
            state
                .answer_deliverable(runtime.lease, &record.id, attempt_id)
                .map(|gate| control.hand(line, gate))
        });
        let written = match handed {
            Some(Ok(written)) => written,
            Some(Err(error)) => {
                control.forget(&steer);
                return Ok(Some(Err(error)));
            }
            None => {
                control.forget(&steer);
                return Err(no_longer_waits(record));
            }
        };
        match control.reply(steer, &written) {
            Ok(Some(_)) => Ok(Some(Ok(()))),
            // The Request stopped waiting while the steer waited in the
            // writer's queue: not a byte of it went out.
            Ok(None) => Err(no_longer_waits(record)),
            Err(error) => Ok(Some(Err(sanitize_message(&error.to_string())))),
        }
    }

    fn handle_answer_delivery_failure(
        &self,
        key: SessionKey,
        runtime: &LiveRuntime,
        record: &RequestRecord,
        answer: &Answer,
        attempt_id: u64,
        failure: &DeliveryFailure,
    ) {
        let message = sanitize_message(&failure.to_string());
        let stop = self.hub.with(|state| {
            if failure.certainty == DeliveryCertainty::NotHandedToTransport {
                // No byte reached a transport: the Request waits for another
                // answer, unless it was withdrawn meanwhile and closes now.
                state.retry_request_answer(key, &record.id, attempt_id, answer);
                return false;
            }
            let owned = record.execution().filter(|&execution| {
                state.runtime_is_current(runtime.lease)
                    && state.answer_attempt_owns_execution(execution, &record.id, attempt_id)
            });
            let Some(execution) = owned else {
                // A replaced provider may report its write failure after the
                // Request was withdrawn for restart. Settle that old attempt
                // without touching the replacement Session or execution.
                state.fail_withdrawn_request_answer(key, &record.id, attempt_id, answer);
                return false;
            };
            let failed = state.fail_request_answer(key, &record.id, attempt_id, answer);
            if failed {
                state.fail_execution(execution, "REQUEST_DELIVERY_FAILED", &message);
            }
            failed
        });
        // The provider may have half-read the answer: its process cannot be
        // trusted with the execution any more. Stopping it is I/O, so it
        // happens after the critical section.
        if stop {
            runtime.handle.force_stop();
        }
    }

    fn finish_answer(
        &self,
        key: SessionKey,
        record: &RequestRecord,
        answer: &Answer,
        attempt_id: u64,
        outcome: Outcome,
        receipt_extra: &serde_json::Map<String, Value>,
    ) -> Result<()> {
        let extra = Value::Object(receipt_extra.clone());
        test_pause("DLGT_TEST_PAUSE_BEFORE_ANSWER_RECEIPT_MS");
        self.hub.with(|state| {
            if !state.finish_request_answer(key, &record.id, attempt_id, answer, outcome, extra) {
                fail!(
                    RequestResolved,
                    "Request {} was withdrawn before delivery completed",
                    record.id
                );
            }
            if record.draft.kind == RequestKind::Approval {
                state.append_execution_message(
                    key,
                    record.execution_seq(),
                    MessageBody::approval(
                        if outcome == Outcome::Allowed {
                            Decision::Approved
                        } else {
                            Decision::Denied
                        },
                        Decider::Caller,
                        None,
                        Some(&record.id),
                        &record.draft.tool,
                        &record.draft.summary,
                    ),
                );
            }
            Ok(())
        })
    }
}

/// The failure of an answer whose Request stopped waiting for it before the
/// answer reached the provider's writer.
fn no_longer_waits(record: &RequestRecord) -> DeliveryFailure {
    DeliveryFailure::not_handed(format!(
        "Request {} no longer waits for an answer",
        record.id
    ))
}
