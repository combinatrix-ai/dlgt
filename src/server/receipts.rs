#![expect(
    clippy::disallowed_methods,
    reason = "a receipt reservation spans a whole RPC, provider I/O included, so it cannot live in the Hub"
)]

use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;

use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};

use super::Daemon;
use crate::cursor;
use crate::error::{Code, WithCode, fail};
use crate::state::{SessionKey, State};

/// Acceptance receipts retained per daemon, evicted first-in-first-out.
const REQUEST_RECEIPT_LIMIT: usize = 1024;

impl Daemon {
    /// Run `accept` and position an observation cursor immediately before
    /// what it accepted. Only an acceptance that succeeds mints the cursor: a
    /// refused one must not cost the Session a retained position.
    pub(crate) fn accept_with_cursor<T>(
        state: &mut State,
        key: SessionKey,
        accept: impl FnOnce(&mut State) -> Result<T>,
    ) -> Result<(T, String)> {
        if state.session(key).is_none() {
            fail!(NotFound, "session not found");
        }
        let mut cursor = cursor::Cursor::new();
        cursor.e = state.latest_event_seq();
        cursor.set_session(cursor::SessionCursor {
            m: state.message_head(key),
            x: state.latest_result_seq(key),
            px: None,
            po: 0,
        });
        let accepted = accept(state)?;
        // `current_key` resolves every forward, so storing under it in the
        // same critical section cannot be refused.
        let scope = state.current_key(key);
        let position = state.reserve_cursor(scope);
        state.store_cursor(scope, position, cursor)?;
        Ok((accepted, position.to_string()))
    }

    /// Run an acceptance exactly once per caller-supplied request ID.
    pub(super) fn accept_once(
        &self,
        params: &Value,
        run: impl FnOnce(&Value) -> Result<Value>,
    ) -> Result<Value> {
        let Some(request_id) = params.get("request_id").and_then(Value::as_str) else {
            return run(params);
        };
        let mut receipt = self
            .receipts
            .accept_once(request_id, request_digest(params), || run(params))?;
        self.hub
            .with(|state| refresh_submission_receipt(state, &mut receipt));
        Ok(receipt)
    }
}

/// A replayed pending receipt follows the live turn and becomes confirmed
/// once the provider acknowledgement arrives. The execution itself is never
/// submitted twice.
fn refresh_submission_receipt(state: &State, receipt: &mut Value) {
    // Confirmation is monotonic. A retained receipt can outlive its turn, so
    // missing live evidence must never downgrade a previously confirmed one.
    if receipt.get("submission").and_then(Value::as_str) != Some("pending") {
        return;
    }
    let Some(session_id) = receipt
        .get("session")
        .and_then(|session| session.get("id"))
        .and_then(Value::as_str)
    else {
        return;
    };
    let Some(execution_seq) = receipt.get("execution_seq").and_then(Value::as_i64) else {
        return;
    };
    if state
        .resolve(session_id)
        .and_then(|key| state.execution(key, execution_seq))
        .is_none_or(|execution| execution.started_at_ms().is_none())
    {
        return;
    }
    receipt["submission"] = json!("confirmed");
    if let Some(object) = receipt.as_object_mut() {
        object.remove("hint");
        object.remove("action");
    }
}

struct Receipt {
    id: String,
    digest: u128,
    value: Value,
}

#[derive(Default)]
struct ReceiptState {
    completed: VecDeque<Receipt>,
    /// Acceptances currently running, so a concurrent duplicate waits for the
    /// winner instead of launching a second Session.
    inflight: HashMap<String, u128>,
}

#[derive(Default)]
pub(super) struct ReceiptLedger {
    state: Mutex<ReceiptState>,
    settled: std::sync::Condvar,
}

impl ReceiptLedger {
    /// Run `run` at most once for `(request_id, digest)`.
    ///
    /// A retry with the same payload replays the original receipt. A
    /// concurrent duplicate blocks until the winner settles and then replays
    /// its receipt, so two racing calls can never create two Sessions. The
    /// same ID with a different payload is rejected against both a stored and
    /// an in-flight acceptance.
    fn accept_once(
        &self,
        request_id: &str,
        digest: u128,
        run: impl FnOnce() -> Result<Value>,
    ) -> Result<Value> {
        self.accept_once_with_wait_hook(request_id, digest, || {}, run)
    }

    fn accept_once_with_wait_hook(
        &self,
        request_id: &str,
        digest: u128,
        mut on_wait: impl FnMut(),
        run: impl FnOnce() -> Result<Value>,
    ) -> Result<Value> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| anyhow!("request receipt lock poisoned"))?;
        loop {
            if let Some(receipt) = state
                .completed
                .iter()
                .find(|receipt| receipt.id == request_id)
            {
                if receipt.digest != digest {
                    fail!(
                        InvalidArgument,
                        "invalid request_id reuse: {request_id:?} already accepted a different payload"
                    );
                }
                let mut replay = receipt.value.clone();
                replay["replayed"] = json!(true);
                return Ok(replay);
            }
            match state.inflight.get(request_id) {
                Some(&reserved) if reserved != digest => {
                    fail!(
                        InvalidArgument,
                        "invalid request_id reuse: {request_id:?} is already accepting a different payload"
                    );
                }
                Some(_) => {
                    on_wait();
                    state = self
                        .settled
                        .wait(state)
                        .map_err(|_| anyhow!("request receipt lock poisoned"))?;
                }
                None => {
                    state.inflight.insert(request_id.to_owned(), digest);
                    break;
                }
            }
        }
        drop(state);

        let mut reservation = ReceiptReservation {
            ledger: self,
            request_id,
            digest,
            receipt: None,
        };
        let result = run();
        reservation.receipt = result.as_ref().ok().cloned();
        drop(reservation);
        result
    }
}

/// An acceptance in flight. Dropping it settles the reservation, also when
/// the acceptance unwinds, so a duplicate never waits for a winner that is
/// gone.
struct ReceiptReservation<'a> {
    ledger: &'a ReceiptLedger,
    request_id: &'a str,
    digest: u128,
    /// The receipt to replay, once the acceptance succeeded.
    receipt: Option<Value>,
}

impl Drop for ReceiptReservation<'_> {
    fn drop(&mut self) {
        // Settle even a poisoned ledger: a reservation left behind would make
        // every retry of this request_id wait forever.
        let mut state = self
            .ledger
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.inflight.remove(self.request_id);
        if let Some(value) = self.receipt.take() {
            state.completed.push_back(Receipt {
                id: self.request_id.to_owned(),
                digest: self.digest,
                value,
            });
            while state.completed.len() > REQUEST_RECEIPT_LIMIT {
                state.completed.pop_front();
            }
        }
        drop(state);
        // A failed or abandoned acceptance leaves no receipt, so a waiter
        // retries it.
        self.ledger.settled.notify_all();
    }
}

/// Identity of an acceptance payload: the prompt and every launch option that
/// changes what the Session does, excluding per-invocation noise such as the
/// environment snapshot, terminal size, and correlation ID.
/// Every acceptance carries an idempotency key.
///
/// A key that only shows up on the retry is useless: the first attempt has
/// already created a Session by then. Requiring it up front is what makes a
/// lost acceptance response recoverable at all.
pub(super) fn validate_request_id(params: &Value) -> Result<()> {
    let request_id = params
        .get("request_id")
        .and_then(Value::as_str)
        .filter(|request_id| !request_id.is_empty())
        .context("missing request_id: every acceptance must carry an idempotency key")
        .code(Code::InvalidArgument)?;
    if request_id.len() > crate::protocol::MAX_ACCEPTANCE_REQUEST_ID_LEN {
        fail!(
            InvalidArgument,
            "invalid request_id: must be at most {} bytes",
            crate::protocol::MAX_ACCEPTANCE_REQUEST_ID_LEN
        );
    }
    Ok(())
}

fn request_digest(params: &Value) -> u128 {
    const VOLATILE: [&str; 3] = ["environment", "correlation_id", "request_id"];
    let mut canonical = params.clone();
    if let Some(object) = canonical.as_object_mut() {
        for key in VOLATILE {
            object.remove(key);
        }
    }
    // serde_json orders object keys, so the canonical form is stable.
    fnv1a128(
        serde_json::to_string(&canonical)
            .unwrap_or_default()
            .as_bytes(),
    )
}

fn fnv1a128(bytes: &[u8]) -> u128 {
    const OFFSET: u128 = 144_066_263_297_769_815_596_495_629_667_062_367_629;
    const PRIME: u128 = 309_485_009_821_345_068_724_781_371;
    let mut hash = OFFSET;
    for byte in bytes {
        hash ^= u128::from(*byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::sync::{Arc, mpsc};
    use std::time::Duration;

    use serde_json::json;

    use super::{ReceiptLedger, refresh_submission_receipt};
    use crate::cursor::MAX_SESSION_CURSORS;
    use crate::protocol::SessionState;
    use crate::server::Daemon;
    use crate::server::rpc::classify_error;
    use crate::server::tests::ready_store;
    use crate::state::State;

    #[test]
    fn pending_submission_receipt_upgrades_across_session_rekey() {
        let mut store = ready_store("claude");
        store
            .insert_turn("turn_1", store.key("claude:thread-1"))
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        assert!(store.mark_turn_started(store.exec("turn_1"), Some("provider-turn")));
        let key = store.key("claude:thread-1");
        let generation = store.lease(key);
        store
            .bind_session_id(generation, "claude:thread-2")
            .unwrap_or_else(|error| panic!("failed to rekey session: {error}"));
        let mut receipt = json!({
            "session": {"id": "claude:thread-1"},
            "execution_seq": 1,
            "submission": "pending",
            "hint": "wait",
            "action": "fetch"
        });

        refresh_submission_receipt(&store, &mut receipt);

        assert_eq!(receipt["submission"], "confirmed");
        assert!(receipt.get("hint").is_none());
        assert!(receipt.get("action").is_none());
    }

    #[test]
    fn a_refused_acceptance_never_costs_a_retained_cursor() {
        let mut store = ready_store("claude");
        let key = store.key("claude:thread-1");
        let replaced = store.lease(key);
        assert!(
            store
                .begin_session_restart(replaced, "claude:thread-1")
                .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
        );
        store.exited(replaced, "replaced");
        assert!(store.start_restarted_session(replaced).is_some());
        assert!(store.set_session_state(key, SessionState::Idle));
        let mint = |store: &mut State| {
            let ((), cursor) = Daemon::accept_with_cursor(store, key, |_| Ok(()))
                .unwrap_or_else(|error| panic!("failed to mint a cursor: {error}"));
            cursor
        };
        let oldest = mint(&mut store);
        for _ in 1..MAX_SESSION_CURSORS {
            mint(&mut store);
        }

        let refused = Daemon::accept_with_cursor(&mut store, key, |state| {
            state.submit_turn(replaced, "turn_stale", false)
        })
        .err()
        .unwrap_or_else(|| panic!("the replaced generation accepted a prompt"));

        assert_eq!(classify_error(&refused), "SESSION_UNAVAILABLE");
        assert!(
            store.resolve_cursor(key, &oldest).is_ok(),
            "a refused acceptance evicted the oldest retained cursor"
        );
    }

    #[test]
    fn confirmed_submission_receipt_never_downgrades_when_turn_is_gone() {
        let store = ready_store("claude");
        let mut receipt = json!({
            "session": {"id": "claude:thread-1"},
            "execution_seq": 99,
            "submission": "confirmed"
        });

        refresh_submission_receipt(&store, &mut receipt);

        assert_eq!(receipt["submission"], "confirmed");
    }

    #[test]
    fn concurrent_acceptances_with_one_request_id_run_exactly_once() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;

        let ledger = Arc::new(ReceiptLedger::default());
        let runs = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(std::sync::Barrier::new(4));
        let handles = (0..4)
            .map(|_| {
                let ledger = Arc::clone(&ledger);
                let runs = Arc::clone(&runs);
                let started = Arc::clone(&started);
                std::thread::spawn(move || {
                    started.wait();
                    ledger.accept_once("retry-1", 42, || {
                        // Hold the acceptance open long enough that every
                        // other thread must observe the reservation.
                        std::thread::sleep(Duration::from_millis(50));
                        let seq = runs.fetch_add(1, Ordering::SeqCst) + 1;
                        Ok(json!({"session": {"id": "claude:x"}, "execution_seq": seq}))
                    })
                })
            })
            .collect::<Vec<_>>();

        let mut replayed = 0;
        for handle in handles {
            let value = handle
                .join()
                .unwrap_or_else(|_| panic!("acceptance thread panicked"))
                .unwrap_or_else(|error| panic!("acceptance failed: {error}"));
            assert_eq!(value["execution_seq"], 1, "a duplicate acceptance ran");
            if value["replayed"] == json!(true) {
                replayed += 1;
            }
        }
        assert_eq!(runs.load(Ordering::SeqCst), 1, "the acceptance ran twice");
        assert_eq!(replayed, 3, "duplicates must be marked as replays");

        let mismatch = ledger
            .accept_once("retry-1", 43, || Ok(json!({})))
            .err()
            .unwrap_or_else(|| panic!("a different payload was accepted"));
        assert!(mismatch.to_string().contains("invalid request_id reuse"));
        assert_eq!(classify_error(&mismatch), "INVALID_ARGUMENT");
    }

    #[test]
    fn a_panicking_acceptance_releases_the_duplicate_waiting_on_it() {
        let ledger = Arc::new(ReceiptLedger::default());
        let (running, winner_running) = mpsc::channel();
        let (crash, crash_now) = mpsc::channel::<()>();
        let winner = {
            let ledger = Arc::clone(&ledger);
            std::thread::spawn(move || {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    ledger.accept_once("retry-3", 9, || {
                        let _ = running.send(());
                        let _ = crash_now.recv();
                        panic!("acceptance panicked mid-launch");
                    })
                }))
            })
        };
        winner_running
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| panic!("the first acceptance never ran"));

        let (waiting, duplicate_waiting) = mpsc::channel();
        let (settled, duplicate_settled) = mpsc::channel();
        {
            let ledger = Arc::clone(&ledger);
            std::thread::spawn(move || {
                let _ = settled.send(ledger.accept_once_with_wait_hook(
                    "retry-3",
                    9,
                    || {
                        let _ = waiting.send(());
                    },
                    || Ok(json!({"ok": true})),
                ));
            });
        }
        // `on_wait` fires under the ledger lock right before `settled.wait`,
        // so `ReceiptReservation::drop` cannot lock the ledger and notify
        // until the duplicate has atomically entered the condvar wait.
        duplicate_waiting
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| panic!("the duplicate never waited on the in-flight reservation"));
        assert!(
            duplicate_settled.try_recv().is_err(),
            "the duplicate ran while the first acceptance was in flight"
        );

        drop(crash);
        let unwound = winner
            .join()
            .unwrap_or_else(|_| panic!("the panic escaped catch_unwind"));
        assert!(unwound.is_err(), "the panic must still reach the caller");
        let value = duplicate_settled
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| panic!("the waiting duplicate never woke after the panic"))
            .unwrap_or_else(|error| panic!("the duplicate acceptance failed: {error}"));
        assert_eq!(
            value,
            json!({"ok": true}),
            "a panicked acceptance leaves no receipt to replay"
        );
    }

    #[test]
    fn a_failed_acceptance_leaves_no_receipt_and_can_be_retried() {
        let ledger = ReceiptLedger::default();
        assert!(
            ledger
                .accept_once("retry-2", 7, || Err(anyhow::anyhow!("launch failed")))
                .is_err()
        );
        let value = ledger
            .accept_once("retry-2", 7, || Ok(json!({"ok": true})))
            .unwrap_or_else(|error| panic!("retry after failure failed: {error}"));
        assert!(value.get("replayed").is_none());
    }
}
