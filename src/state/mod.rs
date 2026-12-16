mod cut;
mod exec;
mod ids;
mod requests;
mod runtime;

use std::collections::{HashMap, VecDeque};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use serde_json::{Value, json};

use crate::cursor::CursorTable;
use crate::error::fail;
use crate::lifecycle::{Effect, Event, Generation, Lifecycle, Outcome as RunOutcome, Refusal};
use crate::messages::MessageLog;
use crate::protocol::{
    Approvals, ApprovalsMode, Auth, EventRecord, SessionMeta, SessionRecord, SessionState,
    TurnRecord, TurnState,
};
use crate::requests::RequestTable;
use ids::IdIndex;
pub use ids::{BindError, SessionKey};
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
}

impl Hub {
    pub fn new(state: State) -> Self {
        Self {
            state: Mutex::new(state),
            changed: Condvar::new(),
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
            let found = {
                let _abort = AbortOnUnwind::arm();
                ready(&state)
            };
            if found.is_some() {
                return found;
            }
            let timeout = deadline.saturating_duration_since(Instant::now());
            if timeout.is_zero() {
                return None;
            }
            state = match self.changed.wait_timeout(state, timeout) {
                Ok((state, _)) => state,
                Err(_) => std::process::abort(),
            };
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
    turns: HashMap<String, TurnRecord>,
    events: VecDeque<EventRecord>,
    /// Highest lifecycle sequence already evicted by retention.
    evicted_event_seq: i64,
    /// Highest execution sequence whose result was evicted, per Session.
    evicted_result_seq: HashMap<SessionKey, i64>,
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
    /// When the provider last emitted any event.
    last_provider_event_ms: Option<i64>,
    /// Diagnostics retained when the Session failed before it became ready.
    launch_failure: Option<Value>,
    /// The `State::version` of this Session's latest observable change.
    #[allow(dead_code, reason = "a per-Session change wait reads it")]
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

#[derive(Clone)]
struct SteerAttempt {
    session: SessionKey,
    runtime_generation: u64,
    turn_id: String,
    execution_seq: i64,
}

struct FinishTurn<'a> {
    id: &'a str,
    provider_turn_id: Option<&'a str>,
    state: TurnState,
    final_message: Option<&'a str>,
    recovered: bool,
    error: Option<&'a Value>,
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

    /// Whether `turn` belongs to the Session `key`, including a turn its
    /// launch accepted before it resumed a retained Session.
    fn owns(&self, key: SessionKey, turn: &TurnRecord) -> bool {
        self.ids.current(turn.session) == self.ids.current(key)
    }

    /// Note an observable change to the Session `key` names.
    fn changed(&mut self, key: SessionKey) {
        self.version += 1;
        let version = self.version;
        if let Some(slot) = self.slot_mut(key) {
            slot.changed_at = version;
        }
    }

    pub fn insert_session(&mut self, session: &NewSession<'_>) -> Result<SessionKey> {
        if self
            .slots
            .values()
            .any(|existing| existing.meta.alias == session.alias && !existing.state().is_terminal())
        {
            fail!(AliasInUse, "active session alias already exists");
        }
        let key = self.issue_key(session.id)?;
        let now = now_ms();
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
                lifecycle: Lifecycle::new(),
                last_provider_event_ms: None,
                launch_failure: None,
                changed_at: 0,
                runtime: None,
            },
        );
        self.changed(key);
        Ok(key)
    }

    /// The provider process for `generation` exists.
    pub fn spawned(&mut self, key: SessionKey, generation: Generation) -> bool {
        self.transition(key, generation, &Event::Spawned, None)
            .is_ok()
    }

    /// The provider process for `generation` is ready for prompts.
    pub fn ready(&mut self, key: SessionKey, generation: Generation) -> bool {
        let ready = self
            .transition(key, generation, &Event::Ready, None)
            .is_ok();
        if ready && let Some(slot) = self.slot_mut(key) {
            // A launch that succeeded replaces any earlier launch's diagnostics.
            slot.launch_failure = None;
        }
        ready
    }

    /// The provider process for `generation` exited. An execution it was
    /// running gets a result carrying `reason`, and the process leaves the
    /// Session.
    pub fn exited(&mut self, key: SessionKey, generation: Generation, reason: &str) {
        let _ = self.transition(
            key,
            generation,
            &Event::Exited,
            Some(("provider_exit", reason)),
        );
        self.retire_runtime(key, generation);
    }

    /// The provider or its transport failed for `generation`. An active
    /// execution gets a failed result carrying `code` and `message`.
    pub fn fail_session(
        &mut self,
        key: SessionKey,
        generation: Generation,
        code: &str,
        message: &str,
    ) -> bool {
        self.transition(
            key,
            generation,
            &Event::Fail { seq: None },
            Some((code, message)),
        )
        .is_ok()
    }

    pub fn begin_stop(
        &mut self,
        key: SessionKey,
        generation: Generation,
        force: bool,
    ) -> Result<(), Refusal> {
        self.transition(key, generation, &Event::Stop { force }, None)
    }

    /// Give up a restart whose replacement never launched.
    pub fn abandon_restart(&mut self, key: SessionKey, generation: Generation) {
        let _ = self.transition(key, generation, &Event::RestartTimeout, None);
    }

    pub fn lifecycle(&self, key: SessionKey) -> Option<&Lifecycle> {
        self.slot(key).map(|slot| &slot.lifecycle)
    }

    #[cfg(test)]
    pub fn set_session_running(&mut self, key: SessionKey) -> bool {
        let generation = self.runtime_generation(key).unwrap_or_default();
        self.spawned(key, generation)
    }

    /// Test shorthand for the transitions the old state setter covered.
    #[cfg(test)]
    pub fn set_session_state(&mut self, key: SessionKey, state: SessionState) -> bool {
        let generation = self.runtime_generation(key).unwrap_or_default();
        match state {
            SessionState::Idle => self.ready(key, generation),
            SessionState::Busy => self
                .lifecycle(key)
                .is_some_and(|lifecycle| lifecycle.active().is_some()),
            other => panic!("tests drive {other:?} through lifecycle events"),
        }
    }

    #[cfg(test)]
    pub fn set_session_stopped(&mut self, key: SessionKey) {
        let generation = self.runtime_generation(key).unwrap_or_default();
        let _ = self.begin_stop(key, generation, false);
        self.exited(key, generation, "stopped");
    }

    #[cfg(test)]
    pub fn set_session_failed(&mut self, key: SessionKey) {
        let generation = self.runtime_generation(key).unwrap_or_default();
        self.fail_session(key, generation, "test", "test failure");
    }

    #[cfg(test)]
    pub fn version(&self) -> u64 {
        self.version
    }

    #[cfg(test)]
    pub fn changed_at(&self, key: SessionKey) -> Option<u64> {
        self.slot(key).map(|slot| slot.changed_at)
    }

    /// Apply one lifecycle event and carry out its effects. Nothing changes
    /// when the lifecycle refuses the event. `detail` names the error code and
    /// message for an execution this event terminalizes.
    fn transition(
        &mut self,
        key: SessionKey,
        generation: Generation,
        event: &Event<'_>,
        detail: Option<(&str, &str)>,
    ) -> Result<(), Refusal> {
        let key = self.ids.current(key);
        let Some(slot) = self.slots.get_mut(&key) else {
            return Err(Refusal::Stale);
        };
        let effects = slot.lifecycle.apply(generation, event)?;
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
                } => self.end_turn(&turn_id, outcome, reason, detail),
            }
        }
        self.enforce_result_retention(key);
        for (kind, turn_id) in records {
            self.record_event(Some(key), turn_id.as_deref(), kind);
        }
        Ok(())
    }

    /// Apply an execution-scoped event for the execution `turn_id` names. Its
    /// execution sequence decides ownership, so the current generation is
    /// used: a turn of a replaced generation never matches the active one.
    fn transition_turn(
        &mut self,
        turn_id: &str,
        event: impl FnOnce(i64) -> Event<'static>,
        detail: Option<(&str, &str)>,
    ) -> Result<(), Refusal> {
        let turn = self.turns.get(turn_id).ok_or(Refusal::Stale)?;
        let slot = self.slot(turn.session).ok_or(Refusal::Stale)?;
        let (key, generation, seq) = (
            turn.session,
            slot.lifecycle.generation(),
            turn.execution_seq,
        );
        self.transition(key, generation, &event(seq), detail)
    }

    pub fn runtime_generation(&self, key: SessionKey) -> Option<u64> {
        self.slot(key).map(|slot| slot.lifecycle.generation())
    }

    pub fn runtime_generation_is_current(&self, key: SessionKey, generation: u64) -> bool {
        self.runtime_generation(key) == Some(generation)
    }

    /// Claim a restart for the runtime generation and public ID the caller
    /// observed. A restart that another one already completed meanwhile is
    /// refused, and so is one across a rotation: it would resume the
    /// provider conversation the Session rotated away from.
    pub fn begin_session_restart(
        &mut self,
        key: SessionKey,
        expected_generation: u64,
        expected_id: &str,
    ) -> Result<bool> {
        let key = self.ids.current(key);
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
        Ok(self
            .transition(key, expected_generation, &Event::Restart, None)
            .is_ok())
    }

    /// Launch the replacement under the next generation once the old process
    /// is gone.
    pub fn start_restarted_session(&mut self, key: SessionKey, generation: Generation) -> bool {
        self.transition(key, generation, &Event::RestartLaunch, None)
            .is_ok()
    }

    /// Keep the diagnostics of a launch that failed, only while that launch's
    /// generation still owns the Session.
    pub fn set_launch_failure(&mut self, key: SessionKey, generation: Generation, failure: Value) {
        if let Some(slot) = self.slot_mut(key)
            && slot.lifecycle.generation() == generation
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

    /// Change one piece of the Session's metadata, noting the change only
    /// when the value differs. Returns whether it did.
    fn set_meta<T: PartialEq>(
        &mut self,
        key: SessionKey,
        field: impl FnOnce(&mut SessionMeta) -> &mut T,
        value: T,
    ) -> bool {
        let Some(slot) = self.slot_mut(key) else {
            return false;
        };
        let current = field(&mut slot.meta);
        if *current == value {
            return false;
        }
        *current = value;
        self.changed(key);
        true
    }

    /// Record the mode the provider says it runs, when it differs from the
    /// one the Session asked for.
    pub fn set_effective_approvals(
        &mut self,
        key: SessionKey,
        effective: ApprovalsMode,
        reason: &str,
    ) -> bool {
        let Some(slot) = self.slot_mut(key) else {
            return false;
        };
        let approvals = &mut slot.meta.approvals;
        if approvals.effective == effective {
            return false;
        }
        approvals.effective = effective;
        approvals.reason = (effective != approvals.requested).then(|| reason.to_owned());
        slot.meta.updated_at_ms = now_ms();
        self.changed(key);
        true
    }

    /// Returns whether the reported authentication is new information.
    pub fn set_auth(&mut self, key: SessionKey, auth: Auth) -> bool {
        self.set_meta(key, |meta| &mut meta.auth, Some(auth))
    }

    pub fn set_auth_env(&mut self, key: SessionKey, names: Vec<String>) {
        self.set_meta(key, |meta| &mut meta.auth_env, names);
    }

    pub fn set_home(&mut self, key: SessionKey, home: Option<String>) {
        self.set_meta(key, |meta| &mut meta.home, home);
    }

    pub fn set_harness_spec(
        &mut self,
        key: SessionKey,
        spec: Option<crate::protocol::HarnessSpec>,
    ) {
        self.set_meta(key, |meta| &mut meta.harness_spec, spec);
    }

    pub fn set_agent_info(&mut self, key: SessionKey, info: Option<Value>) {
        self.set_meta(key, |meta| &mut meta.agent_info, info);
    }

    pub fn set_resolved_model(&mut self, key: SessionKey, model: &str) {
        self.set_meta(key, |meta| &mut meta.resolved_model, Some(model.to_owned()));
    }

    /// Replace the launch selection a restart or resume reuses.
    pub fn set_requested_approvals(&mut self, key: SessionKey, requested: ApprovalsMode) {
        self.set_meta(key, |meta| &mut meta.approvals, Approvals::new(requested));
    }

    // A published result never changes. Reports that arrive after an
    // execution became terminal (late usage, late denials, a late start
    // acknowledgement for a canceled execution) are not applied to it. An
    // execution's usage and denials are published with its result, so
    // recording them early is not an observable change.

    pub fn set_turn_usage(&mut self, id: &str, usage: Value) {
        if let Some(turn) = self.turns.get_mut(id)
            && !turn.state.is_terminal()
        {
            turn.usage = Some(usage);
        }
    }

    /// Raise an execution's denial count to what the provider itself counted.
    pub fn raise_denied_requests(&mut self, id: &str, count: u32) {
        if let Some(turn) = self.turns.get_mut(id)
            && !turn.state.is_terminal()
        {
            turn.provider_denials = turn.provider_denials.max(count);
            turn.denied_requests = turn
                .denied_requests
                .max(turn.recorded_denials.max(turn.provider_denials));
        }
    }

    /// Evict the oldest retained results once a Session exceeds either bound.
    /// Eviction is recorded so a cursor that predates it reports a gap instead
    /// of silently skipping a result.
    fn enforce_result_retention(&mut self, key: SessionKey) {
        let mut terminal = self
            .turns
            .values()
            .filter(|turn| self.owns(key, turn) && turn.state.is_terminal())
            .map(|turn| {
                (
                    turn.execution_seq,
                    turn.id.clone(),
                    turn.final_message.as_ref().map_or(0, String::len),
                )
            })
            .collect::<Vec<_>>();
        terminal.sort_by_key(|(seq, _, _)| *seq);
        let mut bytes = terminal.iter().map(|(_, _, len)| *len).sum::<usize>();
        let mut index = 0;
        while index + 1 < terminal.len()
            && (terminal.len() - index > RESULT_RETENTION || bytes > RESULT_BODY_RETENTION)
        {
            let (seq, id, len) = &terminal[index];
            self.turns.remove(id);
            bytes = bytes.saturating_sub(*len);
            let floor = self.evicted_result_seq.entry(key).or_default();
            *floor = (*floor).max(*seq);
            index += 1;
        }
        if index > 0 {
            self.changed(key);
        }
    }

    fn close_requests(&mut self, key: SessionKey) {
        if let Some(table) = self.requests.get_mut(&key) {
            table.cancel(None);
        }
    }

    /// Give an execution whose process is going away its terminal result.
    fn end_turn(
        &mut self,
        turn_id: &str,
        outcome: RunOutcome,
        reason: &str,
        detail: Option<(&str, &str)>,
    ) {
        let Some(turn) = self.turns.get_mut(turn_id) else {
            return;
        };
        // A published result never changes: a canceled execution stays
        // canceled even if its provider fails afterwards.
        if !turn.state.is_active() {
            return;
        }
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
        turn.state = match outcome {
            RunOutcome::Completed => TurnState::Completed,
            RunOutcome::Failed => TurnState::Failed,
            RunOutcome::Interrupted => TurnState::Interrupted,
        };
        turn.error = Some(json!({"code": code, "message": message}));
        turn.completed_at_ms = Some(now_ms());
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
