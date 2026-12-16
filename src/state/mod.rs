mod cut;
mod exec;
mod ids;
mod requests;

use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use serde_json::{Value, json};

use crate::cursor::CursorTable;
use crate::error::fail;
use crate::lifecycle::{
    Effect, Event, Generation, Lifecycle, Outcome as RunOutcome, Phase, Refusal,
};
use crate::messages::MessageLog;
use crate::protocol::{
    Approvals, ApprovalsMode, Auth, EventRecord, SessionRecord, SessionState, TurnRecord, TurnState,
};
use crate::requests::RequestTable;
use ids::IdIndex;
pub use ids::{BindError, SessionKey};

pub struct Store {
    state: RefCell<MemoryState>,
}

/// Lifecycle events retained per daemon before the oldest are evicted.
const EVENT_RETENTION: usize = 50_000;
/// Terminal results retained per Session.
const RESULT_RETENTION: usize = 128;
/// Retained result bodies per Session.
const RESULT_BODY_RETENTION: usize = 16 * 1024 * 1024;

#[derive(Default)]
struct MemoryState {
    sessions: HashMap<SessionKey, StoredSession>,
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
}

impl MemoryState {
    fn session(&self, key: SessionKey) -> Option<&StoredSession> {
        self.sessions.get(&self.ids.current(key))
    }

    fn session_mut(&mut self, key: SessionKey) -> Option<&mut StoredSession> {
        let key = self.ids.current(key);
        self.sessions.get_mut(&key)
    }

    /// Whether `turn` belongs to the Session `key`, including a turn its
    /// launch accepted before it resumed a retained Session.
    fn owns(&self, key: SessionKey, turn: &TurnRecord) -> bool {
        self.ids.current(turn.session) == self.ids.current(key)
    }
}

struct StoredSession {
    record: SessionRecord,
    /// Whether this Session has bound a provider-qualified public ID.
    /// Unpublished launches carry temporary `internal:` IDs that are never
    /// shown publicly or resolved by alias, even if a configured ACP harness
    /// happens to be named `internal`.
    published: bool,
    /// The authority for this Session's phase and owning provider
    /// generation; `record.state` and `record.active_turn_id` mirror it.
    lifecycle: Lifecycle,
    /// When the provider last emitted any event.
    last_provider_event_ms: Option<i64>,
    /// Diagnostics retained when the Session failed before it became ready.
    launch_failure: Option<Value>,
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

impl Store {
    pub fn new() -> Self {
        Self {
            state: RefCell::new(MemoryState::default()),
        }
    }

    pub fn insert_session(&self, session: &NewSession<'_>) -> Result<SessionKey> {
        let mut state = self.state.borrow_mut();
        if state.sessions.values().any(|existing| {
            existing.record.alias == session.alias && !existing.record.state.is_terminal()
        }) {
            fail!(AliasInUse, "active session alias already exists");
        }
        let key = state.issue_key(session.id)?;
        let now = now_ms();
        state.sessions.insert(
            key,
            StoredSession {
                record: SessionRecord {
                    id: session.id.to_owned(),
                    alias: session.alias.to_owned(),
                    title: session.title.to_owned(),
                    agent: session.agent.to_owned(),
                    cwd: session.cwd.to_owned(),
                    state: SessionState::Starting,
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
                    active_turn_id: None,
                    pid: None,
                    created_at_ms: now,
                    updated_at_ms: now,
                },
                published: !session.id.starts_with("internal:"),
                lifecycle: Lifecycle::new(),
                last_provider_event_ms: None,
                launch_failure: None,
            },
        );
        Ok(key)
    }

    /// The provider process for `generation` exists.
    pub fn spawned(&self, key: SessionKey, generation: Generation, pid: Option<u32>) -> bool {
        if self
            .transition(key, generation, &Event::Spawned, None)
            .is_err()
        {
            return false;
        }
        if let Some(session) = self.state.borrow_mut().session_mut(key) {
            session.record.pid = pid;
        }
        true
    }

    /// The provider process for `generation` is ready for prompts.
    pub fn ready(&self, key: SessionKey, generation: Generation) -> bool {
        let ready = self
            .transition(key, generation, &Event::Ready, None)
            .is_ok();
        if ready && let Some(session) = self.state.borrow_mut().session_mut(key) {
            // A launch that succeeded replaces any earlier launch's diagnostics.
            session.launch_failure = None;
        }
        ready
    }

    /// The provider process for `generation` exited. An execution it was
    /// running gets a result carrying `reason`.
    pub fn exited(&self, key: SessionKey, generation: Generation, reason: &str) {
        let _ = self.transition(
            key,
            generation,
            &Event::Exited,
            Some(("provider_exit", reason)),
        );
    }

    /// The provider or its transport failed for `generation`. An active
    /// execution gets a failed result carrying `code` and `message`.
    pub fn fail_session(
        &self,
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
        &self,
        key: SessionKey,
        generation: Generation,
        force: bool,
    ) -> Result<(), Refusal> {
        self.transition(key, generation, &Event::Stop { force }, None)
    }

    /// Give up a restart whose replacement never launched.
    pub fn abandon_restart(&self, key: SessionKey, generation: Generation) {
        let _ = self.transition(key, generation, &Event::RestartTimeout, None);
    }

    pub fn lifecycle(&self, key: SessionKey) -> Option<Lifecycle> {
        self.state
            .borrow()
            .session(key)
            .map(|session| session.lifecycle.clone())
    }

    #[cfg(test)]
    pub fn set_session_running(&self, key: SessionKey, pid: Option<u32>) -> bool {
        let generation = self.runtime_generation(key).unwrap_or_default();
        self.spawned(key, generation, pid)
    }

    /// Test shorthand for the transitions the old state setter covered.
    #[cfg(test)]
    pub fn set_session_state(&self, key: SessionKey, state: SessionState) -> bool {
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
    pub fn set_session_stopped(&self, key: SessionKey) {
        let generation = self.runtime_generation(key).unwrap_or_default();
        let _ = self.begin_stop(key, generation, false);
        self.exited(key, generation, "stopped");
    }

    #[cfg(test)]
    pub fn set_session_failed(&self, key: SessionKey) {
        let generation = self.runtime_generation(key).unwrap_or_default();
        self.fail_session(key, generation, "test", "test failure");
    }

    /// Apply one lifecycle event and carry out its effects. Nothing changes
    /// when the lifecycle refuses the event. `detail` names the error code and
    /// message for an execution this event terminalizes.
    fn transition(
        &self,
        key: SessionKey,
        generation: Generation,
        event: &Event<'_>,
        detail: Option<(&str, &str)>,
    ) -> Result<(), Refusal> {
        let records = {
            let mut state = self.state.borrow_mut();
            let key = state.ids.current(key);
            let Some(session) = state.sessions.get_mut(&key) else {
                return Err(Refusal::Stale);
            };
            let effects = session.lifecycle.apply(generation, event)?;
            session.record.state = session.lifecycle.public_state();
            session.record.active_turn_id = session
                .lifecycle
                .active()
                .map(|execution| execution.turn_id.clone());
            if matches!(
                session.lifecycle.phase(),
                Phase::Stopped | Phase::Failed | Phase::Starting { spawned: false }
            ) {
                session.record.pid = None;
            }
            session.record.updated_at_ms = now_ms();
            let mut records = Vec::new();
            for effect in effects {
                match effect {
                    Effect::Record { kind, turn_id } => records.push((kind, turn_id)),
                    Effect::CloseRequests => close_requests(&mut state, key),
                    Effect::EndTurn {
                        turn_id,
                        outcome,
                        reason,
                    } => end_turn(&mut state, &turn_id, outcome, reason, detail),
                }
            }
            enforce_result_retention(&mut state, key);
            records
        };
        for (kind, turn_id) in records {
            self.record_event(Some(key), turn_id.as_deref(), kind);
        }
        Ok(())
    }

    /// Apply an execution-scoped event for the execution `turn_id` names. Its
    /// execution sequence decides ownership, so the current generation is
    /// used: a turn of a replaced generation never matches the active one.
    fn transition_turn(
        &self,
        turn_id: &str,
        event: impl FnOnce(i64) -> Event<'static>,
        detail: Option<(&str, &str)>,
    ) -> Result<(), Refusal> {
        let (key, generation, seq) = {
            let state = self.state.borrow();
            let turn = state.turns.get(turn_id).ok_or(Refusal::Stale)?;
            let session = state.session(turn.session).ok_or(Refusal::Stale)?;
            (
                turn.session,
                session.lifecycle.generation(),
                turn.execution_seq,
            )
        };
        self.transition(key, generation, &event(seq), detail)
    }

    pub fn runtime_generation(&self, key: SessionKey) -> Option<u64> {
        self.state
            .borrow()
            .session(key)
            .map(|session| session.lifecycle.generation())
    }

    pub fn runtime_generation_is_current(&self, key: SessionKey, generation: u64) -> bool {
        self.runtime_generation(key) == Some(generation)
    }

    /// Claim a restart for the runtime generation and public ID the caller
    /// observed. A restart that another one already completed meanwhile is
    /// refused, and so is one across a rotation: it would resume the
    /// provider conversation the Session rotated away from.
    pub fn begin_session_restart(
        &self,
        key: SessionKey,
        expected_generation: u64,
        expected_id: &str,
    ) -> Result<bool> {
        {
            let state = self.state.borrow();
            let key = state.ids.current(key);
            let Some(session) = state
                .sessions
                .get(&key)
                .filter(|session| session.record.id == expected_id)
            else {
                return Ok(false);
            };
            let alias = &session.record.alias;
            if state.sessions.iter().any(|(candidate_key, candidate)| {
                *candidate_key != key
                    && candidate.record.alias == *alias
                    && !candidate.record.state.is_terminal()
            }) {
                fail!(AliasInUse, "active session alias already exists");
            }
        }
        Ok(self
            .transition(key, expected_generation, &Event::Restart, None)
            .is_ok())
    }

    /// Launch the replacement under the next generation once the old process
    /// is gone.
    pub fn start_restarted_session(&self, key: SessionKey, generation: Generation) -> bool {
        self.transition(key, generation, &Event::RestartLaunch, None)
            .is_ok()
    }

    /// Keep the diagnostics of a launch that failed, only while that launch's
    /// generation still owns the Session.
    pub fn set_launch_failure(&self, key: SessionKey, generation: Generation, failure: Value) {
        if let Some(session) = self.state.borrow_mut().session_mut(key)
            && session.lifecycle.generation() == generation
        {
            session.launch_failure = Some(failure);
        }
    }

    pub fn launch_failure(&self, key: SessionKey) -> Option<Value> {
        self.state
            .borrow()
            .session(key)
            .and_then(|session| session.launch_failure.clone())
    }

    /// Note that the provider emitted something, for `quiet_for_ms`.
    pub fn touch_provider(&self, key: SessionKey) {
        if let Some(session) = self.state.borrow_mut().session_mut(key) {
            session.last_provider_event_ms = Some(now_ms());
        }
    }

    pub fn last_provider_event_ms(&self, key: SessionKey) -> Option<i64> {
        self.state
            .borrow()
            .session(key)
            .and_then(|session| session.last_provider_event_ms)
    }

    /// Record the mode the provider says it runs, when it differs from the
    /// one the Session asked for.
    pub fn set_effective_approvals(
        &self,
        key: SessionKey,
        effective: ApprovalsMode,
        reason: &str,
    ) -> bool {
        let mut state = self.state.borrow_mut();
        let Some(session) = state.session_mut(key) else {
            return false;
        };
        let approvals = &mut session.record.approvals;
        if approvals.effective == effective {
            return false;
        }
        approvals.effective = effective;
        approvals.reason = (effective != approvals.requested).then(|| reason.to_owned());
        session.record.updated_at_ms = now_ms();
        true
    }

    /// Returns whether the reported authentication is new information.
    pub fn set_auth(&self, key: SessionKey, auth: Auth) -> bool {
        let mut state = self.state.borrow_mut();
        let Some(session) = state.session_mut(key) else {
            return false;
        };
        let changed = session.record.auth != Some(auth);
        session.record.auth = Some(auth);
        changed
    }

    pub fn set_auth_env(&self, key: SessionKey, names: Vec<String>) {
        if let Some(session) = self.state.borrow_mut().session_mut(key) {
            session.record.auth_env = names;
        }
    }

    pub fn set_home(&self, key: SessionKey, home: Option<String>) {
        if let Some(session) = self.state.borrow_mut().session_mut(key) {
            session.record.home = home;
        }
    }

    pub fn set_harness_spec(&self, key: SessionKey, spec: Option<crate::protocol::HarnessSpec>) {
        if let Some(session) = self.state.borrow_mut().session_mut(key) {
            session.record.harness_spec = spec;
        }
    }

    pub fn set_agent_info(&self, key: SessionKey, info: Option<Value>) {
        if let Some(session) = self.state.borrow_mut().session_mut(key) {
            session.record.agent_info = info;
        }
    }

    pub fn set_resolved_model(&self, key: SessionKey, model: &str) {
        if let Some(session) = self.state.borrow_mut().session_mut(key) {
            session.record.resolved_model = Some(model.to_owned());
        }
    }

    /// Replace the launch selection a restart or resume reuses.
    pub fn set_requested_approvals(&self, key: SessionKey, requested: ApprovalsMode) {
        if let Some(session) = self.state.borrow_mut().session_mut(key) {
            session.record.approvals = Approvals::new(requested);
        }
    }

    // A published result never changes. Reports that arrive after an
    // execution became terminal (late usage, late denials, a late start
    // acknowledgement for a canceled execution) are not applied to it.

    pub fn set_turn_usage(&self, id: &str, usage: Value) {
        if let Some(turn) = self.state.borrow_mut().turns.get_mut(id)
            && !turn.state.is_terminal()
        {
            turn.usage = Some(usage);
        }
    }

    /// Raise an execution's denial count to what the provider itself counted.
    pub fn raise_denied_requests(&self, id: &str, count: u32) {
        if let Some(turn) = self.state.borrow_mut().turns.get_mut(id)
            && !turn.state.is_terminal()
        {
            turn.provider_denials = turn.provider_denials.max(count);
            turn.denied_requests = turn
                .denied_requests
                .max(turn.recorded_denials.max(turn.provider_denials));
        }
    }
}

/// Evict the oldest retained results once a Session exceeds either bound.
/// Eviction is recorded so a cursor that predates it reports a gap instead of
/// silently skipping a result.
fn enforce_result_retention(state: &mut MemoryState, key: SessionKey) {
    let mut terminal = state
        .turns
        .values()
        .filter(|turn| state.owns(key, turn) && turn.state.is_terminal())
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
        state.turns.remove(id);
        bytes = bytes.saturating_sub(*len);
        let floor = state.evicted_result_seq.entry(key).or_default();
        *floor = (*floor).max(*seq);
        index += 1;
    }
}

fn close_requests(state: &mut MemoryState, key: SessionKey) {
    if let Some(table) = state.requests.get_mut(&key) {
        table.cancel(None);
    }
}

/// Give an execution whose process is going away its terminal result.
fn end_turn(
    state: &mut MemoryState,
    turn_id: &str,
    outcome: RunOutcome,
    reason: &str,
    detail: Option<(&str, &str)>,
) {
    let Some(turn) = state.turns.get_mut(turn_id) else {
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

pub fn now_ms() -> i64 {
    let milliseconds = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0_u128, |duration| duration.as_millis());
    i64::try_from(milliseconds).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests;
