use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};

use crate::error::{Code, WithCode, fail};
use crate::messages::{Decider, Decision, MessageBody};
use crate::protocol::SessionRecord;
use crate::providers::{AgentRuntime, sanitize_message};
use crate::requests::{Answer, AnswerClaim, Outcome, ProviderRequest, RequestKind, RequestRecord};
use crate::server::rpc::params_string;
use crate::server::{Daemon, test_pause};

impl Daemon {
    /// Answer a pending Request. Idempotent by Request: the same answer
    /// replays the original receipt, a different one is rejected.
    pub(crate) fn answer_request(&self, params: &Value) -> Result<Value> {
        let (session, runtime) = self.live_session(params_string(params, "session")?)?;
        let request_id = params_string(params, "request")?;
        let answer = Answer::parse(params)?;
        let record = self
            .lock_store()?
            .request(&session.id, request_id)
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
        let (claim, waited) = self.claim_request_answer(&session.id, &record, &answer)?;
        if let AnswerClaim::Replay(resolution) = claim {
            // Build the receipt while a waiter still pins the Request against
            // retention trimming, then release it.
            let receipt = self.answer_receipt(&session.id, &record, resolution.outcome, None, None);
            if let Some(attempt_id) = waited {
                self.lock_store()?
                    .release_answer_waiter(&session.id, &record.id, attempt_id);
            }
            return receipt;
        }
        let AnswerClaim::Started(attempt_id) = claim else {
            fail!(RequestFailed, "answer attempt could not be claimed");
        };
        let cursor = match self
            .lock_store()
            .and_then(|store| Self::acceptance_cursor(&store, &session.id))
        {
            Ok(cursor) => cursor,
            Err(error) => {
                if self.runtime_is_current(&session.id, &runtime)
                    && let Some(turn_id) = session.active_turn_id.as_deref()
                    && let Ok(store) = self.lock_store()
                    && store.answer_attempt_owns_execution(
                        &session.id,
                        runtime.generation(),
                        &record.id,
                        attempt_id,
                        turn_id,
                    )
                {
                    store.retry_request_answer(&session.id, &record.id, attempt_id, &answer);
                }
                self.submission_changed.notify_all();
                return Err(error);
            }
        };
        let receipt_extra = match self.deliver_answer(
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
                    &session, &runtime, &record, &answer, attempt_id, &failure,
                );
                fail!(
                    RequestDeliveryFailed,
                    "delivery failed for Request {}",
                    record.id
                );
            }
        };
        self.finish_answer(
            &session,
            &record,
            &answer,
            attempt_id,
            outcome,
            &receipt_extra,
        )?;
        self.submission_changed.notify_all();
        // The delivery's own fields, not a re-read: retention may already
        // have trimmed this Request from the table.
        self.answer_receipt(
            &session.id,
            &record,
            outcome,
            Some(cursor),
            Some(&receipt_extra),
        )
    }

    fn claim_request_answer(
        &self,
        session_id: &str,
        record: &RequestRecord,
        answer: &Answer,
    ) -> Result<(AnswerClaim, Option<u64>)> {
        let mut store = self.lock_store()?;
        let claim = store
            .begin_request_answer(session_id, &record.id, answer)
            .with_context(|| format!("Session {session_id} has no Request {}", record.id))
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
            AnswerClaim::Waiting(attempt_id) => loop {
                match store.answer_attempt_status(session_id, &record.id, attempt_id) {
                    Some((crate::requests::AnswerAttemptState::Sending, _)) => {
                        let (guard, timeout) = self
                            .submission_changed
                            .wait_timeout(store, Duration::from_mins(1))
                            .map_err(|_| anyhow!("session store lock poisoned"))?;
                        store = guard;
                        if timeout.timed_out()
                            && store
                                .answer_attempt_status(session_id, &record.id, attempt_id)
                                .is_some_and(|(state, _)| {
                                    state == crate::requests::AnswerAttemptState::Sending
                                })
                        {
                            store.release_answer_waiter(session_id, &record.id, attempt_id);
                            fail!(
                                RequestBusy,
                                "answer delivery is still in progress for {}",
                                record.id
                            );
                        }
                    }
                    Some((crate::requests::AnswerAttemptState::Delivered, Some(resolution))) => {
                        return Ok((AnswerClaim::Replay(resolution), Some(attempt_id)));
                    }
                    Some((
                        crate::requests::AnswerAttemptState::Retryable
                        | crate::requests::AnswerAttemptState::Failed,
                        _,
                    )) => {
                        store.release_answer_waiter(session_id, &record.id, attempt_id);
                        fail!(
                            RequestDeliveryFailed,
                            "answer attempt failed for Request {}",
                            record.id
                        );
                    }
                    _ => {
                        store.release_answer_waiter(session_id, &record.id, attempt_id);
                        fail!(
                            RequestFailed,
                            "answer attempt disappeared for {}",
                            record.id
                        );
                    }
                }
            },
        }
    }

    fn answer_receipt(
        &self,
        session_id: &str,
        record: &RequestRecord,
        outcome: Outcome,
        cursor: Option<String>,
        delivered: Option<&serde_json::Map<String, Value>>,
    ) -> Result<Value> {
        let current = self.resolve_session(session_id)?;
        let mut latest = self
            .lock_store()?
            .request(session_id, &record.id)
            .unwrap_or(record.clone());
        if let Some(delivered) = delivered {
            latest.answer_receipt = Some(Value::Object(delivered.clone()));
        }
        let mut value = json!({
            "session": self.public_session(&current)?,
            "request": {"id": record.id, "resolution": outcome.as_str()},
        });
        if let Some(extra) = latest.answer_receipt
            && let Some(object) = extra.as_object()
        {
            for (key, field) in object {
                value["request"][key] = field.clone();
            }
        }
        if let Some(cursor) = cursor {
            value["cursor"] = json!(cursor);
        } else {
            value["replayed"] = json!(true);
        }
        Ok(value)
    }

    fn deliver_answer(
        &self,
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
                    let provider_turn_id = session
                        .active_turn_id
                        .as_deref()
                        .and_then(|id| self.lock_store().ok()?.get_turn(id))
                        .and_then(|turn| turn.provider_turn_id);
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
                if let Ok(store) = self.lock_store() {
                    store.append_execution_message(
                        &session.id,
                        record.execution_seq,
                        MessageBody::notice(&text),
                    );
                }
                receipt_extra.insert("notice".to_owned(), json!(text));
            }
        }
        Ok(receipt_extra)
    }

    fn handle_answer_delivery_failure(
        &self,
        session: &SessionRecord,
        runtime: &Arc<AgentRuntime>,
        record: &RequestRecord,
        answer: &Answer,
        attempt_id: u64,
        failure: &crate::provider::DeliveryFailure,
    ) {
        let runtime_is_current = self.sessions.read().is_ok_and(|sessions| {
            sessions
                .get(&session.id)
                .is_some_and(|current| Arc::ptr_eq(current, runtime))
        });
        if let Ok(store) = self.lock_store() {
            let owns_execution = runtime_is_current
                && session.active_turn_id.as_deref().is_some_and(|turn_id| {
                    store.answer_attempt_owns_execution(
                        &session.id,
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
                store.fail_withdrawn_request_answer(&session.id, &record.id, attempt_id, answer);
            } else if let Some(turn_id) = session.active_turn_id.as_deref() {
                match failure.certainty {
                    crate::provider::DeliveryCertainty::NotHandedToTransport => {
                        store.retry_request_answer(&session.id, &record.id, attempt_id, answer);
                    }
                    crate::provider::DeliveryCertainty::Ambiguous => {
                        if store.fail_request_answer(&session.id, &record.id, attempt_id, answer) {
                            store.fail_execution(
                                turn_id,
                                runtime.generation(),
                                "REQUEST_DELIVERY_FAILED",
                                &sanitize_message(&failure.to_string()),
                            );
                            runtime.force_stop();
                        }
                    }
                }
            }
        }
        self.submission_changed.notify_all();
    }

    fn finish_answer(
        &self,
        session: &SessionRecord,
        record: &RequestRecord,
        answer: &Answer,
        attempt_id: u64,
        outcome: Outcome,
        receipt_extra: &serde_json::Map<String, Value>,
    ) -> Result<()> {
        let extra = Value::Object(receipt_extra.clone());
        test_pause("DLGT_TEST_PAUSE_BEFORE_ANSWER_RECEIPT_MS");
        {
            let store = self.lock_store()?;
            if !store.finish_request_answer(
                &session.id,
                &record.id,
                attempt_id,
                answer,
                outcome,
                extra,
            ) {
                fail!(
                    RequestResolved,
                    "Request {} was withdrawn before delivery completed",
                    record.id
                );
            }
            if record.draft.kind == RequestKind::Approval {
                store.append_execution_message(
                    &session.id,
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
        }
        Ok(())
    }
}
