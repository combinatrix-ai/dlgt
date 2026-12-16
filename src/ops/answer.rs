use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde_json::{Value, json};

use crate::error::{Code, WithCode, fail};
use crate::messages::{Decider, Decision, MessageBody};
use crate::protocol::SessionRecord;
use crate::providers::{AgentRuntime, sanitize_message};
use crate::requests::{
    Answer, AnswerAttemptState, AnswerClaim, Outcome, ProviderRequest, RequestKind, RequestRecord,
};
use crate::server::rpc::params_string;
use crate::server::{Daemon, test_pause};
use crate::state::{SessionKey, State};

/// How long a duplicate answer waits for the delivery already in flight.
const ANSWER_ATTEMPT_WAIT: Duration = Duration::from_mins(1);

impl Daemon {
    /// Answer a pending Request. Idempotent by Request: the same answer
    /// replays the original receipt, a different one is rejected.
    pub(crate) fn answer_request(&self, params: &Value) -> Result<Value> {
        let (key, session, runtime) = self.live_session(params_string(params, "session")?)?;
        let request_id = params_string(params, "request")?;
        let answer = Answer::parse(params)?;
        let record = self
            .hub
            .with(|state| state.request(key, request_id).cloned())
            .with_context(|| format!("Session {} has no Request {request_id}", session.id))
            .code(Code::RequestNotFound)?;
        let (outcome, payload) = record.reply(&answer)?;
        let codex_request_id = if matches!(runtime.as_ref(), AgentRuntime::Codex { .. }) {
            Some(
                serde_json::from_str::<Value>(&record.draft.provider_key)
                    .context("retained Codex request ID is not valid JSON")?,
            )
        } else {
            None
        };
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
        let cursor = match self.hub.with(|state| Self::acceptance_cursor(state, key)) {
            Ok(cursor) => cursor,
            Err(error) => {
                if self.runtime_is_current(key, &runtime)
                    && let Some(turn_id) = session.active_turn_id.as_deref()
                {
                    self.hub.with(|state| {
                        if state.answer_attempt_owns_execution(
                            key,
                            runtime.generation(),
                            &record.id,
                            attempt_id,
                            turn_id,
                        ) {
                            state.retry_request_answer(key, &record.id, attempt_id, &answer);
                        }
                    });
                }
                return Err(error);
            }
        };
        let receipt_extra = match self.deliver_answer(
            key,
            &session,
            runtime.as_ref(),
            &record,
            &answer,
            &payload,
            codex_request_id.as_ref(),
        ) {
            Ok(receipt_extra) => receipt_extra,
            Err(failure) => {
                self.handle_answer_delivery_failure(
                    key, &session, &runtime, &record, &answer, attempt_id, &failure,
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

    #[allow(clippy::too_many_arguments)]
    fn deliver_answer(
        &self,
        key: SessionKey,
        session: &SessionRecord,
        runtime: &AgentRuntime,
        record: &RequestRecord,
        answer: &Answer,
        payload: &Value,
        codex_request_id: Option<&Value>,
    ) -> std::result::Result<serde_json::Map<String, Value>, crate::provider::DeliveryFailure> {
        let mut receipt_extra = serde_json::Map::new();
        test_pause("DLGT_TEST_PAUSE_BEFORE_ANSWER_DELIVERY_MS");
        let provider_delivery = match runtime {
            AgentRuntime::Claude { process, .. } => {
                process.respond_delivery(&record.draft.provider_key, payload)
            }
            AgentRuntime::Acp { control, .. } => control
                .respond_server_request(&record.draft.provider_key, payload)
                .map_err(|error| crate::provider::DeliveryFailure::ambiguous(error.to_string())),
            AgentRuntime::Codex {
                control, thread_id, ..
            } => {
                let Some(id) = codex_request_id else {
                    return Err(crate::provider::DeliveryFailure::not_handed(
                        "Codex request ID is missing",
                    ));
                };
                let reason_delivery = if let Answer::Deny {
                    message: Some(message),
                } = &answer
                    && matches!(
                        &record.draft.provider,
                        ProviderRequest::CodexCommand
                            | ProviderRequest::CodexFileChange
                            | ProviderRequest::CodexPermissions { .. }
                    ) {
                    let provider_turn_id = session.active_turn_id.as_deref().and_then(|id| {
                        self.hub
                            .with(|state| state.get_turn(id)?.provider_turn_id.clone())
                    });
                    Some(match provider_turn_id {
                        Some(turn_id) => control
                            .steer_turn(thread_id, &turn_id, message)
                            .map_err(|error| sanitize_message(&error.to_string())),
                        None => Err("Codex has not acknowledged the active turn".to_owned()),
                    })
                } else {
                    None
                };
                if let Some(reason_delivery) = reason_delivery {
                    receipt_extra.insert(
                        "reason_delivered".to_owned(),
                        json!(reason_delivery.is_ok()),
                    );
                    if let Err(error) = reason_delivery {
                        receipt_extra.insert("reason_error".to_owned(), json!(error));
                    }
                }
                control.respond_delivery(id, payload)
            }
        };
        provider_delivery?;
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
                        record.execution_seq,
                        MessageBody::notice(&text),
                    )
                });
                receipt_extra.insert("notice".to_owned(), json!(text));
            }
        }
        Ok(receipt_extra)
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_answer_delivery_failure(
        &self,
        key: SessionKey,
        session: &SessionRecord,
        runtime: &Arc<AgentRuntime>,
        record: &RequestRecord,
        answer: &Answer,
        attempt_id: u64,
        failure: &crate::provider::DeliveryFailure,
    ) {
        let runtime_is_current = self.sessions.read().is_ok_and(|sessions| {
            sessions
                .get(&key)
                .is_some_and(|current| Arc::ptr_eq(current, runtime))
        });
        let stop = self.hub.with(|state| {
            let owns_execution = runtime_is_current
                && session.active_turn_id.as_deref().is_some_and(|turn_id| {
                    state.answer_attempt_owns_execution(
                        key,
                        runtime.generation(),
                        &record.id,
                        attempt_id,
                        turn_id,
                    )
                });
            if !owns_execution {
                // A replaced provider may report its write failure after the
                // Request was withdrawn for restart. Settle that old attempt
                // without touching the replacement Session or execution.
                state.fail_withdrawn_request_answer(key, &record.id, attempt_id, answer);
                return false;
            }
            let Some(turn_id) = session.active_turn_id.as_deref() else {
                return false;
            };
            match failure.certainty {
                crate::provider::DeliveryCertainty::NotHandedToTransport => {
                    state.retry_request_answer(key, &record.id, attempt_id, answer);
                    false
                }
                crate::provider::DeliveryCertainty::Ambiguous => {
                    let failed = state.fail_request_answer(key, &record.id, attempt_id, answer);
                    if failed {
                        state.fail_execution(
                            turn_id,
                            runtime.generation(),
                            "REQUEST_DELIVERY_FAILED",
                            &sanitize_message(&failure.to_string()),
                        );
                    }
                    failed
                }
            }
        });
        // The provider may have half-read the answer: its process cannot be
        // trusted with the execution any more. Stopping it is I/O, so it
        // happens after the critical section.
        if stop {
            runtime.force_stop();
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
                    record.execution_seq,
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
