mod cut;
mod exec;
mod ids;
mod lease;
mod requests;
mod result;
mod runtime;

use std::collections::{BTreeMap, HashMap, VecDeque};
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use serde_json::{Value, json};

use crate::cursor::CursorTable;
use crate::error::fail;
use crate::lifecycle::{Effect, Event, Lifecycle, Outcome as RunOutcome, Refusal};
use crate::messages::MessageLog;
use crate::protocol::{
    Approvals, ApprovalsMode, Auth, EventRecord, SessionMeta, SessionRecord, SessionState,
    TurnState,
};
use crate::requests::RequestTable;
pub use exec::ExecView;
use exec::ExecutionEntry;
use ids::IdIndex;
pub use ids::{BindError, SessionKey};
pub use lease::{ExecLease, GenLease};
use result::Ending;
pub use result::FrozenResult;
pub use runtime::LiveRuntime;
use runtime::Runtime;

/// The only owner of Session facts. Every read and change happens inside
/// one `with` closure, so a critical section cannot span I/O by accident, a
/// panic inside it aborts the daemon instead of leaving a half-applied change
/// for other threads, and waiters wake exactly when something they can
/// observe changed.
pub struct Hub {
    state: Mutex<State>,
    changed: Condvar,
    /// Threads asleep until the next change.
    #[cfg(test)]
    sleeping: AtomicUsize,
}

impl Hub {
    pub fn new(state: State) -> Self {
        Self {
            state: Mutex::new(state),
            changed: Condvar::new(),
            #[cfg(test)]
            sleeping: AtomicUsize::new(0),
        }
    }

    pub fn with<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        let mut state = self.lock();
        let version = state.version;
        let result = {
            let _abort = AbortOnUnwind::arm();
            f(&mut state)
        };
        let changed = state.version != version;
        let retired = state.take_retired();
        drop(state);
        if changed {
            self.changed.notify_all();
        }
        // The last handle to a provider process stops its process group and
        // writes to the Reaper as it drops: I/O that must not hold the lock.
        drop(retired);
        result
    }

    /// Wait until `ready` finds what it is waiting for, or `deadline` passes.
    /// `ready` runs again after every observable change. It only reads: a
    /// caller that acts on what it found does so in a later `with`, which
    /// must check again.
    pub fn wait_until<R>(
        &self,
        deadline: Instant,
        mut ready: impl FnMut(&State) -> Option<R>,
    ) -> Option<R> {
        let mut state = self.lock();
        loop {
            let found = check(&state, &mut ready);
            if found.is_some() {
                return found;
            }
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return None;
            }
            state = self.sleep(state, Some(timeout));
        }
    }

    /// Wait with no deadline until `ready` finds what it is waiting for, for
    /// work that outlives the caller that started it. `ready` must also find
    /// whatever ends the work early, such as shutdown.
    pub fn wait<R>(&self, mut ready: impl FnMut(&State) -> Option<R>) -> R {
        let mut state = self.lock();
        loop {
            if let Some(found) = check(&state, &mut ready) {
                return found;
            }
            state = self.sleep(state, None);
        }
    }

    /// Release the lock until the next change is noted or `timeout` passes.
    fn sleep<'a>(
        &self,
        state: MutexGuard<'a, State>,
        timeout: Option<Duration>,
    ) -> MutexGuard<'a, State> {
        #[cfg(test)]
        self.sleeping.fetch_add(1, Ordering::SeqCst);
        let state = match timeout {
            Some(timeout) => match self.changed.wait_timeout(state, timeout) {
                Ok((state, _)) => state,
                Err(_) => std::process::abort(),
            },
            None => self
                .changed
                .wait(state)
                .unwrap_or_else(|_| std::process::abort()),
        };
        #[cfg(test)]
        self.sleeping.fetch_sub(1, Ordering::SeqCst);
        state
    }

    /// Return once a thread sleeps until the next change. The next `with`
    /// takes the lock only after that thread released it to sleep, so a
    /// change it commits reaches the sleeper only by waking it.
    #[cfg(test)]
    pub fn await_sleeper(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.sleeping.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "no thread waited for a change");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Whether no thread holds the lock: provider writes must happen outside
    /// every critical section.
    #[cfg(test)]
    #[expect(
        clippy::disallowed_methods,
        reason = "the Hub is the one owner of Session state"
    )]
    pub fn is_free(&self) -> bool {
        self.state.try_lock().is_ok()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the Hub is the one owner of Session state"
    )]
    fn lock(&self) -> MutexGuard<'_, State> {
        // A panic inside a critical section aborts before the guard unlocks,
        // so a poisoned lock means the process is already going down.
        self.state.lock().unwrap_or_else(|_| std::process::abort())
    }
}

/// Run a waiter's check of the state, which aborts like a critical section
/// if it panics.
fn check<R>(state: &State, ready: &mut impl FnMut(&State) -> Option<R>) -> Option<R> {
    let _abort = AbortOnUnwind::arm();
    ready(state)
}

/// Aborts the daemon when a panic unwinds out of a critical section: the
/// change it was making may be half-applied, and the Reaper collects the
/// providers once the daemon is gone. A section entered while the thread is
/// already unwinding stays unarmed; a second panic there aborts regardless.
struct AbortOnUnwind {
    armed: bool,
}

impl AbortOnUnwind {
    fn arm() -> Self {
        Self {
            armed: !std::thread::panicking(),
        }
    }
}

impl Drop for AbortOnUnwind {
    fn drop(&mut self) {
        if self.armed && std::thread::panicking() {
            std::process::abort();
        }
    }
}

/// Lifecycle events retained per daemon before the oldest are evicted.
const EVENT_RETENTION: usize = 50_000;
/// Terminal results retained per Session.
const RESULT_RETENTION: usize = 128;
/// Retained result bodies per Session.
const RESULT_BODY_RETENTION: usize = 16 * 1024 * 1024;

#[derive(Default)]
pub struct State {
    slots: HashMap<SessionKey, SessionSlot>,
    ids: IdIndex,
    /// Provider conversations a launch is resuming, to that launch.
    provider_reservations: HashMap<String, SessionKey>,
    events: VecDeque<EventRecord>,
    /// Highest lifecycle sequence already evicted by retention.
    evicted_event_seq: i64,
    messages: HashMap<SessionKey, MessageLog>,
    requests: HashMap<SessionKey, RequestTable>,
    steer_attempts: HashMap<String, SteerAttempt>,
    /// Observation positions and the watermarks behind them. Held here so
    /// minting a position is atomic with the state capture it describes.
    cursors: CursorTable<SessionKey>,
    next_event_seq: i64,
    /// Names this daemon process, so a position minted by an earlier daemon
    /// is told apart from one of this daemon.
    instance_id: String,
    /// Advances with every change a reader or waiter can observe.
    version: u64,
    shutting_down: bool,
    /// Provider runtimes that left their Session, for `Hub::with` to drop
    /// once the lock is released.
    retired: Vec<Runtime>,
}

struct SessionSlot {
    meta: SessionMeta,
    /// Whether this Session has bound a provider-qualified public ID.
    /// Unpublished launches carry temporary `internal:` IDs that are never
    /// shown publicly or resolved by alias, even if a configured ACP harness
    /// happens to be named `internal`.
    published: bool,
    /// The authority for this Session's phase, active execution, and owning
    /// provider generation.
    lifecycle: Lifecycle,
    /// Every execution retention keeps, by sequence: the running one, if
    /// any, and the frozen results.
    executions: BTreeMap<i64, ExecutionEntry>,
    /// Highest execution sequence whose result retention evicted.
    evicted_result_seq: i64,
    /// Highest lifecycle event sequence recorded for this Session, including
    /// hidden diagnostics.
    latest_event_seq: i64,
    /// When the provider last emitted any event.
    last_provider_event_ms: Option<i64>,
    /// Diagnostics retained when the Session failed before it became ready.
    launch_failure: Option<Value>,
    /// The `State::version` of this Session's latest observable change.
    changed_at: u64,
    /// The provider process of the generation that owns this Session, from
    /// the start of its launch until it exits.
    runtime: Option<Runtime>,
}

impl SessionSlot {
    fn record(&self) -> SessionRecord {
        SessionRecord {
            meta: self.meta.clone(),
            state: self.state(),
            active_turn_id: self.active_turn_id().map(str::to_owned),
        }
    }

    const fn state(&self) -> SessionState {
        self.lifecycle.public_state()
    }

    fn active_turn_id(&self) -> Option<&str> {
        self.lifecycle
            .active()
            .map(|execution| execution.turn_id.as_str())
    }
}

/// A steer written to the provider for the execution its lease names.
#[derive(Clone, Copy)]
struct SteerAttempt {
    lease: ExecLease,
}

struct FinishTurn<'a> {
    provider_turn_id: Option<&'a str>,
    state: TurnState,
    final_message: Option<String>,
    recovered: bool,
    error: Option<Value>,
}

pub struct NewSession<'a> {
    pub id: &'a str,
    pub alias: &'a str,
    pub title: &'a str,
    pub agent: &'a str,
    pub cwd: &'a str,
    pub model: Option<&'a str>,
    pub effort: Option<&'a str>,
    pub harness_options: &'a [String],
    pub approvals: ApprovalsMode,
}

impl State {
    pub fn new(instance_id: String) -> Self {
        Self {
            instance_id,
            ..Self::default()
        }
    }

    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub const fn shutting_down(&self) -> bool {
        self.shutting_down
    }

    pub fn begin_shutdown(&mut self) {
        if !self.shutting_down {
            self.shutting_down = true;
            self.version += 1;
        }
    }

    fn slot(&self, key: SessionKey) -> Option<&SessionSlot> {
        self.slots.get(&self.ids.current(key))
    }

    fn slot_mut(&mut self, key: SessionKey) -> Option<&mut SessionSlot> {
        let key = self.ids.current(key);
        self.slots.get_mut(&key)
    }

    /// Note an observable change to the Session `key` names.
    fn changed(&mut self, key: SessionKey) {
        self.version += 1;
        let version = self.version;
        if let Some(slot) = self.slot_mut(key) {
            slot.changed_at = version;
        }
    }

    /// The `version` of the latest observable change to the Session `key`
    /// names, or `None` once that Session is gone.
    pub fn changed_at(&self, key: SessionKey) -> Option<u64> {
        self.slot(key).map(|slot| slot.changed_at)
    }

    /// Add a `starting` Session, and lease its first generation to the
    /// launch that inserts it.
    pub fn insert_session(&mut self, session: &NewSession<'_>) -> Result<GenLease> {
        if self
            .slots
            .values()
            .any(|existing| existing.meta.alias == session.alias && !existing.state().is_terminal())
        {
            fail!(AliasInUse, "active session alias already exists");
        }
        let key = self.issue_key(session.id)?;
        let now = now_ms();
        let lifecycle = Lifecycle::new();
        let lease = GenLease {
            key,
            generation: lifecycle.generation(),
        };
        self.slots.insert(
            key,
            SessionSlot {
                meta: SessionMeta {
                    id: session.id.to_owned(),
                    alias: session.alias.to_owned(),
                    title: session.title.to_owned(),
                    agent: session.agent.to_owned(),
                    cwd: session.cwd.to_owned(),
                    model: session.model.map(str::to_owned),
                    effort: session.effort.map(str::to_owned),
                    harness_options: session.harness_options.to_vec(),
                    approvals: Approvals::new(session.approvals),
                    auth: None,
                    auth_env: Vec::new(),
                    home: None,
                    harness_spec: None,
                    agent_info: None,
                    resolved_model: None,
                    created_at_ms: now,
                    updated_at_ms: now,
                },
                published: !session.id.starts_with("internal:"),
                lifecycle,
                executions: BTreeMap::new(),
                evicted_result_seq: 0,
                latest_event_seq: 0,
                last_provider_event_ms: None,
                launch_failure: None,
                changed_at: 0,
                runtime: None,
            },
        );
        self.changed(key);
        Ok(lease)
    }

    /// The lease of the generation that owns the Session `key` names now:
    /// what an operation takes as it begins, before any I/O.
    pub fn gen_lease(&self, key: SessionKey) -> Option<GenLease> {
        let key = self.ids.current(key);
        let slot = self.slots.get(&key)?;
        Some(GenLease {
            key,
            generation: slot.lifecycle.generation(),
        })
    }

    /// Whether the generation `lease` names still owns its Session.
    pub fn is_current(&self, lease: GenLease) -> bool {
        self.slot(lease.key)
            .is_some_and(|slot| slot.lifecycle.generation() == lease.generation)
    }

    /// The provider process of `lease` exists.
    fn spawned(&mut self, lease: GenLease) -> bool {
        self.transition(lease, &Event::Spawned, None).is_ok()
    }

    /// The provider process of `lease` is ready for prompts.
    fn ready(&mut self, lease: GenLease) -> bool {
        let ready = self.transition(lease, &Event::Ready, None).is_ok();
        if ready && let Some(slot) = self.slot_mut(lease.key) {
            // A launch that succeeded replaces any earlier launch's diagnostics.
            slot.launch_failure = None;
        }
        ready
    }

    /// The provider process of `lease` exited. An execution it was running
    /// gets a result carrying `reason`, and the process leaves the Session.
    pub fn exited(&mut self, lease: GenLease, reason: &str) {
        let _ = self.transition(lease, &Event::Exited, Some(("provider_exit", reason)));
        self.retire_runtime(lease);
    }

    /// The provider or its transport failed for `lease`. An active execution
    /// gets a failed result carrying `code` and `message`.
    pub fn fail_session(&mut self, lease: GenLease, code: &str, message: &str) -> bool {
        self.transition(lease, &Event::Fail { seq: None }, Some((code, message)))
            .is_ok()
    }

    pub fn begin_stop(&mut self, lease: GenLease, force: bool) -> Result<(), Refusal> {
        self.transition(lease, &Event::Stop { force }, None)
    }

    /// Give up a restart whose replacement never launched.
    pub fn abandon_restart(&mut self, lease: GenLease) {
        let _ = self.transition(lease, &Event::RestartTimeout, None);
    }

    pub fn lifecycle(&self, key: SessionKey) -> Option<&Lifecycle> {
        self.slot(key).map(|slot| &slot.lifecycle)
    }

    /// The lease of the Session's current generation, which a test knows
    /// exists.
    #[cfg(test)]
    pub fn lease(&self, key: SessionKey) -> GenLease {
        self.gen_lease(key)
            .unwrap_or_else(|| panic!("no Session has key {key:?}"))
    }

    #[cfg(test)]
    pub fn set_session_running(&mut self, key: SessionKey) -> bool {
        self.spawned(self.lease(key))
    }

    /// Test shorthand for the transitions the old state setter covered.
    #[cfg(test)]
    pub fn set_session_state(&mut self, key: SessionKey, state: SessionState) -> bool {
        match state {
            SessionState::Idle => self.ready(self.lease(key)),
            SessionState::Busy => self
                .lifecycle(key)
                .is_some_and(|lifecycle| lifecycle.active().is_some()),
            other => panic!("tests drive {other:?} through lifecycle events"),
        }
    }

    #[cfg(test)]
    pub fn set_session_stopped(&mut self, key: SessionKey) {
        let lease = self.lease(key);
        let _ = self.begin_stop(lease, false);
        self.exited(lease, "stopped");
    }

    #[cfg(test)]
    pub fn set_session_failed(&mut self, key: SessionKey) {
        self.fail_session(self.lease(key), "test", "test failure");
    }

    #[cfg(test)]
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Apply one lifecycle event of the generation `lease` names and carry
    /// out its effects. Nothing changes when the lifecycle refuses the event,
    /// as it refuses every event of a generation that no longer owns the
    /// Session. `detail` names the error code and message for an execution
    /// this event terminalizes.
    fn transition(
        &mut self,
        lease: GenLease,
        event: &Event<'_>,
        detail: Option<(&str, &str)>,
    ) -> Result<(), Refusal> {
        let key = self.ids.current(lease.key);
        let Some(slot) = self.slots.get_mut(&key) else {
            return Err(Refusal::Stale);
        };
        let effects = slot.lifecycle.apply(lease.generation, event)?;
        slot.meta.updated_at_ms = now_ms();
        self.changed(key);
        let mut records = Vec::new();
        for effect in effects {
            match effect {
                Effect::Record { kind, turn_id } => records.push((kind, turn_id)),
                Effect::CloseRequests => self.close_requests(key),
                Effect::EndTurn {
                    turn_id,
                    outcome,
                    reason,
                } => self.end_turn(key, &turn_id, outcome, reason, detail),
            }
        }
        self.withhold_ended_answers(key);
        self.enforce_result_retention(key);
        for (kind, turn_id) in records {
            self.record_event(Some(key), turn_id.as_deref(), kind);
        }
        Ok(())
    }

    /// Claim a restart for the generation and public ID the caller observed.
    /// A restart that another one already completed meanwhile is refused,
    /// and so is one across a rotation: it would resume the provider
    /// conversation the Session rotated away from.
    pub fn begin_session_restart(&mut self, lease: GenLease, expected_id: &str) -> Result<bool> {
        let key = self.ids.current(lease.key);
        let Some(slot) = self
            .slots
            .get(&key)
            .filter(|slot| slot.meta.id == expected_id)
        else {
            return Ok(false);
        };
        let alias = &slot.meta.alias;
        if self.slots.iter().any(|(candidate_key, candidate)| {
            *candidate_key != key
                && candidate.meta.alias == *alias
                && !candidate.state().is_terminal()
        }) {
            fail!(AliasInUse, "active session alias already exists");
        }
        Ok(self.transition(lease, &Event::Restart, None).is_ok())
    }

    /// Launch the replacement once the old process is gone, and lease the
    /// replacement's generation to the restart that launches it.
    pub fn start_restarted_session(&mut self, lease: GenLease) -> Option<GenLease> {
        self.transition(lease, &Event::RestartLaunch, None).ok()?;
        self.gen_lease(lease.key)
    }

    /// Keep the diagnostics of a launch that failed, only while that launch's
    /// generation still owns the Session.
    pub fn set_launch_failure(&mut self, lease: GenLease, failure: Value) {
        if self.is_current(lease)
            && let Some(slot) = self.slot_mut(lease.key)
        {
            slot.launch_failure = Some(failure);
        }
    }

    pub fn launch_failure(&self, key: SessionKey) -> Option<&Value> {
        self.slot(key).and_then(|slot| slot.launch_failure.as_ref())
    }

    /// Note that the provider emitted something, for `quiet_for_ms`. Not an
    /// observable change: waiters must not wake for it.
    pub fn touch_provider(&mut self, key: SessionKey) {
        if let Some(slot) = self.slot_mut(key) {
            slot.last_provider_event_ms = Some(now_ms());
        }
    }

    pub fn last_provider_event_ms(&self, key: SessionKey) -> Option<i64> {
        self.slot(key).and_then(|slot| slot.last_provider_event_ms)
    }

    /// Change one piece of the metadata of the Session the generation `lease`
    /// names, while that generation owns it: what a launch or a process
    /// reports describes its own generation only. The change is noted only
    /// when the value differs. Returns whether it did.
    fn set_meta<T: PartialEq>(
        &mut self,
        lease: GenLease,
        field: impl FnOnce(&mut SessionMeta) -> &mut T,
        value: T,
    ) -> bool {
        if !self.is_current(lease) {
            return false;
        }
        let Some(slot) = self.slot_mut(lease.key) else {
            return false;
        };
        let current = field(&mut slot.meta);
        if *current == value {
            return false;
        }
        *current = value;
        self.changed(lease.key);
        true
    }

    /// Record the mode the process of the generation `lease` names says it
    /// runs, when it differs from the one the Session asked for.
    pub fn set_effective_approvals(
        &mut self,
        lease: GenLease,
        effective: ApprovalsMode,
        reason: &str,
    ) -> bool {
        if !self.is_current(lease) {
            return false;
        }
        let Some(slot) = self.slot_mut(lease.key) else {
            return false;
        };
        let approvals = &mut slot.meta.approvals;
        if approvals.effective == effective {
            return false;
        }
        approvals.effective = effective;
        approvals.reason = (effective != approvals.requested).then(|| reason.to_owned());
        slot.meta.updated_at_ms = now_ms();
        self.changed(lease.key);
        true
    }

    /// Returns whether the reported authentication is new information.
    pub fn set_auth(&mut self, lease: GenLease, auth: Auth) -> bool {
        self.set_meta(lease, |meta| &mut meta.auth, Some(auth))
    }

    pub fn set_auth_env(&mut self, lease: GenLease, names: Vec<String>) {
        self.set_meta(lease, |meta| &mut meta.auth_env, names);
    }

    pub fn set_home(&mut self, lease: GenLease, home: Option<String>) {
        self.set_meta(lease, |meta| &mut meta.home, home);
    }

    pub fn set_harness_spec(
        &mut self,
        lease: GenLease,
        spec: Option<crate::protocol::HarnessSpec>,
    ) {
        self.set_meta(lease, |meta| &mut meta.harness_spec, spec);
    }

    pub fn set_agent_info(&mut self, lease: GenLease, info: Option<Value>) {
        self.set_meta(lease, |meta| &mut meta.agent_info, info);
    }

    pub fn set_resolved_model(&mut self, lease: GenLease, model: &str) {
        self.set_meta(
            lease,
            |meta| &mut meta.resolved_model,
            Some(model.to_owned()),
        );
    }

    /// Replace the launch selection a restart or resume reuses.
    pub fn set_requested_approvals(&mut self, lease: GenLease, requested: ApprovalsMode) {
        self.set_meta(lease, |meta| &mut meta.approvals, Approvals::new(requested));
    }

    // Usage and denials are published with an execution's result, so
    // recording them while it runs is not an observable change. A report
    // that arrives after the result froze, such as usage after a cancel,
    // finds no running execution to land on.

    pub fn set_turn_usage(&mut self, lease: ExecLease, usage: Value) {
        if let Some(running) = self.running_mut(lease) {
            running.usage = Some(usage);
        }
    }

    /// Raise an execution's denial count to what the provider itself counted.
    pub fn raise_denied_requests(&mut self, lease: ExecLease, count: u32) {
        if let Some(running) = self.running_mut(lease) {
            running.raise_provider_denials(count);
        }
    }

    /// Evict the oldest retained results once a Session exceeds either bound.
    /// Eviction is recorded so a cursor that predates it reports a gap instead
    /// of silently skipping a result.
    fn enforce_result_retention(&mut self, key: SessionKey) {
        let Some(slot) = self.slot_mut(key) else {
            return;
        };
        let results = slot
            .results()
            .map(|result| {
                (
                    result.execution_seq(),
                    result.final_message().map_or(0, str::len),
                )
            })
            .collect::<Vec<_>>();
        let mut bytes = results.iter().map(|(_, len)| *len).sum::<usize>();
        let mut index = 0;
        while index + 1 < results.len()
            && (results.len() - index > RESULT_RETENTION || bytes > RESULT_BODY_RETENTION)
        {
            let (seq, len) = results[index];
            slot.executions.remove(&seq);
            bytes = bytes.saturating_sub(len);
            slot.evicted_result_seq = slot.evicted_result_seq.max(seq);
            index += 1;
        }
        if index > 0 {
            self.changed(key);
        }
    }

    fn close_requests(&mut self, key: SessionKey) {
        if let Some(table) = self.requests.get_mut(&key) {
            table.cancel(|_| true);
        }
    }

    /// Withhold each answer still on its way to an execution that no longer
    /// runs: the provider's request ended with its turn or its process. A
    /// cancel alone withholds nothing, since the provider still waits for
    /// those answers until the canceled execution ends.
    fn withhold_ended_answers(&self, key: SessionKey) {
        let running = self.slots.get(&key).and_then(|slot| {
            let execution = slot.lifecycle.active()?;
            Some((slot.lifecycle.generation(), execution.seq))
        });
        if let Some(table) = self.requests.get(&key) {
            table.withhold_answers(|record| {
                record.execution().is_some_and(|execution| {
                    running != Some((execution.owner.generation, execution.seq))
                })
            });
        }
    }

    /// Give an execution whose process is going away its terminal result.
    fn end_turn(
        &mut self,
        key: SessionKey,
        turn_id: &str,
        outcome: RunOutcome,
        reason: &str,
        detail: Option<(&str, &str)>,
    ) {
        let Some((seq, entry)) = self
            .slot_mut(key)
            .and_then(|slot| slot.execution_named_mut(turn_id))
        else {
            return;
        };
        let (code, message) = detail.unwrap_or(match reason {
            "session_restarted" => (
                "interrupted",
                "session restarted before execution completed",
            ),
            "session_stopped" => ("interrupted", "session stopped before execution completed"),
            "provider_exited" => (
                "provider_exited",
                "the provider process exited before execution completed",
            ),
            _ => (
                "provider_error",
                "the provider failed before execution completed",
            ),
        });
        let status = match outcome {
            RunOutcome::Completed => TurnState::Completed,
            RunOutcome::Failed => TurnState::Failed,
            RunOutcome::Interrupted => TurnState::Interrupted,
        };
        entry.freeze(
            seq,
            Ending {
                error: Some(json!({"code": code, "message": message})),
                ..Ending::bare(status)
            },
        );
    }
}

pub fn now_ms() -> i64 {
    let milliseconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0_u128, |duration| duration.as_millis());
    i64::try_from(milliseconds).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests;
