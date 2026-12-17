use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;

use super::{
    BindError, EVENT_RETENTION, ExecLease, ExecView, FrozenResult, GenLease, Hub, NewSession,
    SessionKey, State,
};
use crate::cursor::Cursor;
use crate::error::{Code, code_of};
use crate::messages::{Decider, Decision, MessageBody};
use crate::protocol::{ApprovalsMode, Auth, SessionState, TurnState};
use crate::providers::ProviderProjection;
use crate::providers::claude::ClaudeTurns;
use crate::requests::{
    Answer, AnswerClaim, DeliveryGate, Outcome, ProviderRequest, RESOLVED_RETENTION, RequestDraft,
    RequestKind, RequestRecord,
};

fn ready_store() -> State {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@worker",
            title: "worker",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    assert!(store.set_session_running(store.key("codex:thread-1")));
    assert!(store.set_session_state(store.key("codex:thread-1"), SessionState::Idle));
    store
}

fn mark_ready(store: &mut State, selector: &str) {
    let key = store.key(selector);
    assert!(store.set_session_running(key));
    assert!(store.set_session_state(key, SessionState::Idle));
}

/// Publish `id` for the Session `selector` names, as its own generation.
fn bind(store: &mut State, selector: &str, id: &str) -> SessionKey {
    let lease = store.lease(store.key(selector));
    store
        .bind_session_id(lease, id)
        .unwrap_or_else(|error| panic!("failed to bind {id}: {error}"))
        .key()
}

fn insert(store: &mut State, id: &str, alias: &str) -> SessionKey {
    insert_lease(store, id, alias).key()
}

/// Insert a Session and keep the lease of the generation that launches it.
fn insert_lease(store: &mut State, id: &str, alias: &str) -> GenLease {
    store
        .insert_session(&NewSession {
            id,
            alias,
            title: "worker",
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert {id}: {error}"))
}

/// Run one execution of the Session `key` names to a completed result.
fn complete(store: &mut State, key: SessionKey, turn_id: &str) {
    store
        .insert_turn(turn_id, key)
        .unwrap_or_else(|error| panic!("failed to insert {turn_id}: {error}"));
    assert!(store.mark_turn_started(store.exec(turn_id), Some(turn_id)));
    assert!(
        store
            .complete_turn_if_matching(
                store.exec(turn_id),
                Some(turn_id),
                Some("done".to_owned()),
                false
            )
            .unwrap_or_else(|error| panic!("failed to complete {turn_id}: {error}"))
    );
}

/// The execution the Session `key` names is running now.
fn running(store: &State, key: SessionKey) -> ExecLease {
    store
        .active_execution(store.lease(key))
        .unwrap_or_else(|| panic!("no execution is running"))
}

fn execution_seqs(store: &State, key: SessionKey, after: i64) -> Vec<i64> {
    store
        .results_after(key, after, 16)
        .0
        .iter()
        .map(|result| result.execution_seq())
        .collect()
}

/// The result the execution named `id` published, as the Session stores it.
fn result_of(store: &State, id: &str) -> Arc<FrozenResult> {
    store
        .get_turn(id)
        .and_then(ExecView::result)
        .cloned()
        .unwrap_or_else(|| panic!("{id} has no result"))
}

#[test]
fn retains_the_requested_approvals_mode() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "claude:thread-1",
            alias: "@worker",
            title: "worker",
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Ask,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    let session = store
        .get_session("claude:thread-1")
        .unwrap_or_else(|| panic!("session missing"));
    assert_eq!(session.approvals.requested, ApprovalsMode::Ask);
    assert_eq!(session.approvals.effective, ApprovalsMode::Ask);
    assert!(session.approvals.reason.is_none());
}

#[test]
fn stale_delivery_failure_cannot_fail_a_replaced_execution() {
    let mut store = ready_store();
    let first = store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert first turn: {error}"));
    assert!(store.mark_turn_started(store.exec("turn_1"), Some("provider-1")));
    assert!(
        store
            .complete_turn_if_matching(
                store.exec("turn_1"),
                Some("provider-1"),
                Some("done".to_owned()),
                false
            )
            .unwrap_or_else(|error| panic!("failed to complete first turn: {error}"))
    );
    assert!(
        store
            .begin_session_restart(store.lease(store.key("codex:thread-1")), "codex:thread-1",)
            .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
    );
    let old_generation = store.lease(store.key("codex:thread-1"));
    store.exited(old_generation, "replaced");
    assert!(store.start_restarted_session(old_generation).is_some());
    mark_ready(&mut store, "codex:thread-1");
    store
        .insert_turn("turn_2", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert second turn: {error}"));
    assert!(store.mark_turn_started(store.exec("turn_2"), Some("provider-2")));
    assert!(store.set_session_state(store.key("codex:thread-1"), SessionState::Busy));

    // A stale delivery callback may mutate only while its generation and
    // execution still own the Session.
    if store.execution_is_current(first) {
        store.set_session_failed(store.key("codex:thread-1"));
    }

    assert!(store.execution_is_current(store.exec("turn_2")));

    assert_eq!(
        store
            .get_session("codex:thread-1")
            .map(|session| session.state),
        Some(SessionState::Busy),
        "a stale callback changed the newer execution"
    );
    assert_eq!(
        store.get_turn("turn_2").map(ExecView::state),
        Some(TurnState::Running)
    );
}

#[test]
fn retains_session_turn_and_event() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@test",
            title: "test",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "codex:thread-1");
    let turn = store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert_eq!(
        store.execution_of(turn).map(ExecView::state),
        Some(TurnState::Submitted)
    );
    let next_seq = store.latest_event_seq() + 1;
    assert_eq!(
        store.record_event(
            Some(store.key("codex:thread-1")),
            Some("turn_1"),
            "turn.submitted"
        ),
        next_seq
    );
}

#[test]
fn a_provider_reported_cancel_ends_the_execution_as_canceled() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "agy:conversation-1",
            alias: "@test",
            title: "test",
            agent: "agy",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "agy:conversation-1");
    store
        .insert_turn("turn_1", store.key("agy:conversation-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started(store.exec("turn_1"), None));

    let finished = store
        .finish_turn_if_matching(store.exec("turn_1"), None, TurnState::Canceled, None, None)
        .unwrap_or_else(|error| panic!("canceled provider finish was refused: {error}"));
    assert!(finished);
    assert_eq!(
        store
            .get_turn("turn_1")
            .unwrap_or_else(|| panic!("turn missing"))
            .state(),
        TurnState::Canceled
    );
    assert_eq!(
        store
            .get_session("agy:conversation-1")
            .unwrap_or_else(|| panic!("session missing"))
            .state,
        SessionState::Idle
    );
}

#[test]
fn an_active_state_is_not_a_provider_finish_state() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@test",
            title: "test",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "codex:thread-1");
    store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started(store.exec("turn_1"), Some("provider-turn")));

    let error = store
        .finish_turn_if_matching(
            store.exec("turn_1"),
            Some("provider-turn"),
            TurnState::Running,
            None,
            None,
        )
        .err()
        .unwrap_or_else(|| panic!("an active state was accepted as a finish"));
    assert_eq!(error.to_string(), "invalid terminal turn state \"running\"");
    assert_eq!(
        store
            .get_turn("turn_1")
            .unwrap_or_else(|| panic!("turn missing"))
            .state(),
        TurnState::Running
    );
}

#[test]
fn unscoped_event_reads_include_session_events() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    let (all_before, session_before) = (
        store.read_events(None, 0).len(),
        store.read_events(Some(key), 0).len(),
    );
    store.record_event(Some(key), None, "session.started");
    store.record_event(None, None, "runtime.started");

    assert_eq!(store.read_events(None, 0).len(), all_before + 2);
    assert_eq!(store.read_events(Some(key), 0).len(), session_before + 1);
}

#[test]
fn a_running_execution_never_hides_the_previous_result() {
    let mut store = ready_store();
    store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started(store.exec("turn_1"), Some("p1")));
    assert!(
        store
            .complete_turn_if_matching(
                store.exec("turn_1"),
                Some("p1"),
                Some("first-answer".to_owned()),
                false
            )
            .unwrap_or_else(|error| panic!("failed to complete turn: {error}"))
    );
    store
        .insert_turn("turn_2", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started(store.exec("turn_2"), Some("p2")));

    assert_eq!(
        store.latest_execution_seq(store.key("codex:thread-1")),
        Some(2)
    );
    let retained = store
        .latest_result(store.key("codex:thread-1"))
        .unwrap_or_else(|| panic!("the previous result was hidden by the active turn"));
    assert_eq!(retained.execution_seq(), 1);
    assert_eq!(retained.final_message(), Some("first-answer"));
}

#[test]
fn retained_events_are_never_rewritten_by_a_rekey() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "internal:LAUNCH01",
            alias: "@worker",
            title: "worker",
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    let launch = store.key("internal:LAUNCH01");
    store.record_event(Some(launch), None, "session.created");
    let before = store.read_events(None, 0);

    bind(&mut store, "internal:LAUNCH01", "claude:provider-1");
    store.record_event(Some(launch), None, "session.created");

    let after = store.read_events(None, 0);
    assert_eq!(
        after[0].session_id, before[0].session_id,
        "a retained event was rewritten"
    );
    assert_eq!(after[0].session, Some(launch));
    assert_eq!(after[1].session_id.as_deref(), Some("claude:provider-1"));
    assert_eq!(after.len(), 2);
}

#[test]
fn a_rotation_reaches_its_session_only_while_its_generation_owns_it() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "claude:first",
            alias: "@worker",
            title: "worker",
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "claude:first");
    // What a provider callback captures when its process starts.
    let key = store.key("claude:first");
    let first = store.lease(key);
    let id = |store: &State| store.session(key).map(|session| session.meta.id);

    let rotated = store
        .bind_session_id(first, "claude:second")
        .unwrap_or_else(|error| panic!("the owning generation could not rotate: {error}"));
    assert_eq!(rotated.key(), key, "a rotation moved the Session");
    assert_eq!(id(&store).as_deref(), Some("claude:second"));
    assert_eq!(store.resolve("claude:first"), Some(key));
    assert_eq!(store.resolve("claude:second"), Some(key));

    assert!(
        store
            .begin_session_restart(first, "claude:second")
            .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
    );
    store.exited(first, "restarted");
    let second = store
        .start_restarted_session(first)
        .unwrap_or_else(|| panic!("the restart did not launch"));
    assert_eq!(store.lease(key), second);
    assert_ne!(second, first);

    assert!(
        store.bind_session_id(first, "claude:stale").is_err(),
        "a replaced process renamed its replacement"
    );
    assert_eq!(id(&store).as_deref(), Some("claude:second"));
    assert_eq!(store.resolve("claude:stale"), None);
    assert_eq!(
        store
            .bind_session_id(second, "claude:third")
            .ok()
            .map(GenLease::key),
        Some(key)
    );
    assert_eq!(id(&store).as_deref(), Some("claude:third"));
    assert_eq!(store.resolve("claude:third"), Some(key));
}

#[test]
fn a_restart_cannot_claim_a_session_that_rotated_after_it_was_observed() {
    let mut store = State::default();
    let key = insert(&mut store, "claude:first", "@worker");
    mark_ready(&mut store, "claude:first");
    // What a restart observes before it claims the Session.
    let generation = store.lease(key);
    bind(&mut store, "claude:first", "claude:second");

    assert_eq!(
        store.begin_session_restart(generation, "claude:first").ok(),
        Some(false),
        "a restart claimed the conversation the Session rotated away from"
    );
    assert_eq!(
        store.session(key).map(|session| session.state),
        Some(SessionState::Idle)
    );
    assert_eq!(
        store
            .begin_session_restart(generation, "claude:second")
            .ok(),
        Some(true)
    );
}

#[test]
fn retained_events_survive_result_eviction_and_rekey_unchanged() {
    let mut store = ready_store();
    store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started(store.exec("turn_1"), Some("provider-turn")));
    assert!(
        store
            .complete_turn_if_matching(
                store.exec("turn_1"),
                Some("provider-turn"),
                Some("done".to_owned()),
                false
            )
            .unwrap_or_else(|error| panic!("failed to complete turn: {error}"))
    );
    let key = store.key("codex:thread-1");
    let before = store
        .read_events(Some(key), 0)
        .into_iter()
        .filter(|event| event.kind == "turn.completed")
        .collect::<Vec<_>>();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].execution_seq, Some(1));
    assert_eq!(before[0].result_status, Some(TurnState::Completed));

    // The turn the event described is gone, and the public ID rotated.
    store.evict_turn_for_test("turn_1");
    bind(&mut store, "codex:thread-1", "codex:thread-2");

    let after = store
        .read_events(Some(key), 0)
        .into_iter()
        .filter(|event| event.kind == "turn.completed")
        .collect::<Vec<_>>();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].execution_seq, Some(1));
    assert_eq!(after[0].result_status, Some(TurnState::Completed));
    assert_eq!(after[0].session_id.as_deref(), Some("codex:thread-1"));
    assert_eq!(
        store.resolve("codex:thread-1"),
        Some(key),
        "the pre-rekey ID must keep addressing the same logical Session"
    );
}

#[test]
fn provider_retry_events_keep_only_the_attempt_number() {
    let mut store = ready_store();
    store.record_provider_retry_event(Some(store.key("codex:thread-1")), None, 3);

    let event = store
        .read_events(None, 0)
        .pop()
        .unwrap_or_else(|| panic!("retry event missing"));
    assert_eq!(event.retry_attempt, Some(3));
    assert_eq!(event.kind, "provider.error.retrying");
}

#[test]
fn stopped_session_releases_its_alias() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:old-session",
            alias: "@worker",
            title: "worker",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "codex:old-session");
    store.set_session_stopped(store.key("codex:old-session"));
    store
        .insert_session(&NewSession {
            id: "codex:new-session",
            alias: "@worker",
            title: "worker",
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to reuse alias: {error}"));
    let archived = store
        .get_session("codex:old-session")
        .unwrap_or_else(|| panic!("old session missing"));
    assert_eq!(archived.alias, "@worker");
    assert_eq!(
        store
            .get_session("@worker")
            .unwrap_or_else(|| panic!("new session missing"))
            .id,
        "codex:new-session"
    );
}

#[test]
fn terminal_session_can_restart_without_losing_identity() {
    let mut store = State::default();
    let harness_options = vec!["permission-mode=auto".to_owned()];
    store
        .insert_session(&NewSession {
            id: "claude:provider-thread",
            alias: "@worker",
            title: "worker",
            agent: "claude",
            cwd: "/tmp",
            model: Some("gpt-test"),
            effort: Some("high"),
            harness_options: &harness_options,
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "claude:provider-thread");
    store.set_session_stopped(store.key("claude:provider-thread"));

    assert!(
        store
            .begin_session_restart(
                store.lease(store.key("claude:provider-thread")),
                "claude:provider-thread",
            )
            .unwrap_or_else(|error| panic!("failed to restart session: {error}"))
    );
    let session = store
        .get_session("claude:provider-thread")
        .unwrap_or_else(|| panic!("session missing"));
    assert_eq!(session.state, SessionState::Restarting);
    assert_eq!(session.id, "claude:provider-thread");
    assert_eq!(session.alias, "@worker");
    assert_eq!(session.harness_options, harness_options);
    assert!(
        !store
            .begin_session_restart(
                store.lease(store.key("claude:provider-thread")),
                "claude:provider-thread",
            )
            .unwrap_or(false)
    );
    assert!(
        store
            .start_restarted_session(store.lease(store.key("claude:provider-thread")))
            .is_some()
    );
    assert_eq!(
        store
            .get_session("claude:provider-thread")
            .unwrap_or_else(|| panic!("restarted session missing"))
            .state,
        SessionState::Starting
    );
}

#[test]
fn terminal_session_cannot_restart_after_its_alias_is_reused() {
    let mut store = State::default();
    for id in ["codex:old-session", "codex:new-session"] {
        store
            .insert_session(&NewSession {
                id,
                alias: "@worker",
                title: "worker",
                agent: "claude",
                cwd: "/tmp",
                model: None,
                effort: None,
                harness_options: &[],
                approvals: ApprovalsMode::Auto,
            })
            .unwrap_or_else(|error| panic!("failed to insert {id}: {error}"));
        mark_ready(&mut store, id);
        if id == "codex:old-session" {
            store.set_session_stopped(store.key(id));
        }
    }
    let error = store
        .begin_session_restart(
            store.lease(store.key("codex:old-session")),
            "codex:old-session",
        )
        .err()
        .unwrap_or_else(|| panic!("alias-conflicting restart unexpectedly succeeded"));
    assert!(
        error
            .to_string()
            .contains("active session alias already exists")
    );
}

#[test]
fn active_session_can_enter_restart_without_releasing_its_alias() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@worker",
            title: "worker",
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "codex:thread-1");

    assert!(
        store
            .begin_session_restart(store.lease(store.key("codex:thread-1")), "codex:thread-1",)
            .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
    );
    assert_eq!(
        store
            .get_session("@worker")
            .unwrap_or_else(|| panic!("reserved alias missing"))
            .state,
        SessionState::Restarting
    );
    assert!(!store.set_session_state(store.key("codex:thread-1"), SessionState::Idle));
    assert_eq!(
        store
            .get_session("codex:thread-1")
            .unwrap_or_else(|| panic!("restarting session missing"))
            .state,
        SessionState::Restarting
    );
    assert!(
        store
            .insert_session(&NewSession {
                id: "codex:session-2",
                alias: "@worker",
                title: "other",
                agent: "codex",
                cwd: "/tmp",
                model: None,
                effort: None,
                harness_options: &[],
                approvals: ApprovalsMode::Auto,
            })
            .is_err()
    );
}

#[test]
fn process_exit_interrupts_active_turn() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@worker",
            title: "worker",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "codex:thread-1");
    store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    let generation = store.lease(store.key("codex:thread-1"));
    store.exited(generation, "agent exited");
    let result = result_of(&store, "turn_1");
    assert_eq!(result.status(), TurnState::Failed);
    assert_eq!(
        result.error().map(|error| error["message"].as_str()),
        Some(Some("agent exited"))
    );
}

#[test]
fn a_terminal_result_ignores_every_late_report() {
    let mut store = ready_store();
    store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    let generation = store.lease(store.key("codex:thread-1"));
    assert!(store.cancel_execution(store.exec("turn_1"), 1));
    let published = result_of(&store, "turn_1");

    store.set_turn_usage(
        store.exec("turn_1"),
        serde_json::json!({"output_tokens": 9}),
    );
    store.raise_denied_requests(store.exec("turn_1"), 3);
    store.mark_turn_started(store.exec("turn_1"), Some("provider-late"));
    store.append_execution_message(
        store.key("codex:thread-1"),
        Some(1),
        MessageBody::approval(
            Decision::Denied,
            Decider::Caller,
            None,
            Some("r1"),
            "Bash",
            "x",
        ),
    );
    let completed = store
        .complete_turn_if_matching(
            store.exec("turn_1"),
            None,
            Some("late answer".to_owned()),
            false,
        )
        .unwrap_or_else(|error| panic!("late completion was refused: {error}"));
    assert!(!completed, "a late completion replaced the canceled result");
    store.exited(generation, "late exit");

    let stored = result_of(&store, "turn_1");
    assert!(
        Arc::ptr_eq(&published, &stored),
        "the published result was replaced"
    );
    assert_eq!(stored.status(), TurnState::Canceled);
    assert_eq!(stored.final_message(), None);
    assert_eq!(stored.usage(), None);
    assert_eq!(stored.denied_requests(), 0);
    assert_eq!(stored.error(), None);
    // The cancel still reaches the provider turn the late acknowledgement
    // named.
    assert_eq!(
        store
            .get_turn("turn_1")
            .and_then(ExecView::provider_turn_id),
        Some("provider-late")
    );
}

/// Run one execution of the Session `key` to completion with `body`.
fn complete_with(store: &mut State, key: SessionKey, id: &str, body: &str) {
    let execution = store
        .insert_turn(id, key)
        .unwrap_or_else(|error| panic!("failed to submit {id}: {error}"));
    let completed = store
        .complete_turn_if_matching(execution, None, Some(body.to_owned()), false)
        .unwrap_or_else(|error| panic!("failed to complete {id}: {error}"));
    assert!(completed, "{id} did not complete");
}

/// Every retained result's execution sequence, oldest first.
fn retained_seqs(store: &State, key: SessionKey) -> Vec<i64> {
    store
        .results_after(key, 0, usize::MAX)
        .0
        .iter()
        .map(|result| result.execution_seq())
        .collect()
}

#[test]
fn result_retention_keeps_the_newest_128_results_and_publishes_the_eviction() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    for seq in 1..=127 {
        complete_with(&mut store, key, &format!("turn_{seq}"), "answer");
    }
    let version = store.version();
    complete_with(&mut store, key, "turn_128", "answer");
    let without_eviction = store.version() - version;
    assert_eq!(retained_seqs(&store, key), (1..=128).collect::<Vec<_>>());
    assert_eq!(store.evicted_result_seq(key), 0);

    let version = store.version();
    complete_with(&mut store, key, "turn_129", "answer");
    assert_eq!(
        store.version() - version,
        without_eviction + 1,
        "an eviction is an observable change of its own"
    );
    assert_eq!(store.changed_at(key), Some(store.version()));
    assert_eq!(retained_seqs(&store, key), (2..=129).collect::<Vec<_>>());
    assert_eq!(store.evicted_result_seq(key), 1);

    // A running execution has no result to count or to evict.
    let running = store
        .insert_turn("turn_130", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_130: {error}"));
    assert_eq!(running.seq(), 130);
    assert_eq!(retained_seqs(&store, key), (2..=129).collect::<Vec<_>>());
    assert_eq!(store.latest_result_seq(key), 129);
    assert_eq!(store.latest_execution_seq(key), Some(130));
}

#[test]
fn a_cancel_applies_result_retention_as_it_freezes_the_result() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    for seq in 1..=128 {
        complete_with(&mut store, key, &format!("turn_{seq}"), "answer");
    }
    let canceled = store
        .insert_turn("turn_129", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_129: {error}"));
    let version = store.version();

    assert!(store.cancel_execution(canceled, 1));

    assert_eq!(
        state(&store),
        SessionState::Quiescing,
        "the cancel is still settling"
    );
    assert_eq!(retained_seqs(&store, key), (2..=129).collect::<Vec<_>>());
    assert_eq!(store.evicted_result_seq(key), 1);
    assert_eq!(store.changed_at(key), Some(store.version()));
    assert!(store.version() > version);
}

#[test]
fn result_retention_bounds_result_bodies_but_keeps_the_latest_result() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    let eight_mib = "x".repeat(8 * 1024 * 1024);
    complete_with(&mut store, key, "turn_1", &eight_mib);
    complete_with(&mut store, key, "turn_2", &eight_mib);
    assert_eq!(
        retained_seqs(&store, key),
        [1, 2],
        "16 MiB of bodies is within the bound"
    );
    complete_with(&mut store, key, "turn_3", "x");
    assert_eq!(
        retained_seqs(&store, key),
        [2, 3],
        "one byte past 16 MiB of bodies exceeds the bound"
    );
    assert_eq!(store.evicted_result_seq(key), 1);
    complete_with(&mut store, key, "turn_4", &"x".repeat(17 * 1024 * 1024));
    assert_eq!(
        retained_seqs(&store, key),
        [4],
        "the latest result stays even when it alone exceeds the bound"
    );
    assert_eq!(store.evicted_result_seq(key), 3);
}

#[test]
fn a_resumed_session_keeps_its_results_and_their_eviction_floor() {
    let mut store = State::default();
    let retained = insert(&mut store, "claude:retained", "@worker");
    mark_ready(&mut store, "claude:retained");
    for seq in 1..=129 {
        complete_with(&mut store, retained, &format!("turn_{seq}"), "answer");
    }
    store.set_session_stopped(retained);
    let launch = insert(&mut store, "internal:LAUNCH01", "@worker");
    mark_ready(&mut store, "internal:LAUNCH01");
    assert!(store.reserve_provider_session("claude:retained", launch));
    assert_eq!(
        bind(&mut store, "internal:LAUNCH01", "claude:retained"),
        retained
    );

    assert_eq!(
        retained_seqs(&store, retained),
        (2..=129).collect::<Vec<_>>()
    );
    assert_eq!(store.evicted_result_seq(retained), 1);
    let next = store
        .insert_turn("turn_next", retained)
        .unwrap_or_else(|error| panic!("failed to submit to the resumed Session: {error}"));
    assert_eq!(
        next.seq(),
        130,
        "the resumed Session continues its numbering"
    );
}

#[test]
fn readers_share_the_stored_result_instead_of_copying_its_body() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    complete_with(&mut store, key, "turn_1", "first answer");
    complete_with(&mut store, key, "turn_2", &"x".repeat(1024 * 1024));
    let stored = result_of(&store, "turn_2");

    let (page, more) = store.results_after(key, 1, 1);
    let [paged] = page.as_slice() else {
        panic!("results after turn_1 were {} results", page.len());
    };
    assert!(Arc::ptr_eq(&stored, paged));
    assert!(!more);
    assert!(
        store.results_after(key, 0, 1).1,
        "a page that stops short does not say more results follow"
    );
    let latest = store
        .latest_result(key)
        .unwrap_or_else(|| panic!("no latest result"));
    assert!(Arc::ptr_eq(&stored, &latest));
}

#[test]
fn a_result_takes_the_body_error_and_usage_it_ends_with_instead_of_copying_them() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    let completed = store
        .insert_turn("turn_1", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_1: {error}"));
    let usage = json!({"model": "model-with-a-name", "input_tokens": 10});
    let usage_at = usage["model"].as_str().map(str::as_ptr);
    store.set_turn_usage(completed, usage);
    let body = "x".repeat(1024 * 1024);
    let body_at = body.as_ptr();
    assert!(
        store
            .complete_turn_if_matching(completed, None, Some(body), false)
            .unwrap_or_else(|error| panic!("failed to complete turn_1: {error}"))
    );
    let failed = store
        .insert_turn("turn_2", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
    let error = json!({"code": "provider_error", "message": "the provider failed"});
    let error_at = error["message"].as_str().map(str::as_ptr);
    assert!(
        store
            .finish_turn_if_matching(failed, None, TurnState::Failed, None, Some(error))
            .unwrap_or_else(|error| panic!("failed to fail turn_2: {error}"))
    );

    let result = result_of(&store, "turn_1");
    assert_eq!(result.final_message().map(str::as_ptr), Some(body_at));
    assert_eq!(
        result
            .usage()
            .and_then(|usage| usage["model"].as_str())
            .map(str::as_ptr),
        usage_at
    );
    assert_eq!(
        result_of(&store, "turn_2")
            .error()
            .and_then(|error| error["message"].as_str())
            .map(str::as_ptr),
        error_at
    );
}

#[test]
fn a_replaced_generation_reaches_nothing_its_successor_owns() {
    let mut store = State::default();
    let key = insert(&mut store, "claude:s1", "@s1");
    mark_ready(&mut store, "claude:s1");
    let old = store.lease(key);
    store.attach_projection(old, ProviderProjection::Claude(ClaudeTurns::default()));
    // The provider never acknowledged the execution the old generation
    // canceled.
    let canceled = store
        .insert_turn("turn_1", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_1: {error}"));
    assert!(store.cancel_execution(canceled, 0));
    assert!(store.settle_canceled_turn(canceled, None));
    assert!(
        store
            .begin_session_restart(old, "claude:s1")
            .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
    );
    store.exited(old, "replaced");
    let new = store
        .start_restarted_session(old)
        .unwrap_or_else(|| panic!("the replacement did not launch"));
    store.attach_projection(new, ProviderProjection::Claude(ClaudeTurns::default()));
    mark_ready(&mut store, "claude:s1");
    let running = store
        .insert_turn("turn_2", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
    let version = store.version();

    assert!(!store.mark_turn_started(canceled, Some("provider-late")));
    store.set_launch_failure(old, json!({"error": "late"}));
    store.attach_projection(old, ProviderProjection::Claude(ClaudeTurns::default()));
    assert!(store.projection(old).is_none());
    assert!(!store.fail_session(old, "late", "late failure"));
    store.exited(old, "late exit");
    let stale = ExecLease {
        owner: old,
        seq: running.seq(),
    };
    assert!(!store.execution_owns_session(stale));

    assert_eq!(
        store.version(),
        version,
        "the replaced generation changed the Session"
    );
    assert!(store.launch_failure(key).is_none());
    assert!(
        store.projection(new).is_some(),
        "the replaced generation displaced the projection"
    );
    assert!(store.execution_owns_session(running));
    assert_eq!(
        store.get_turn("turn_2").map(ExecView::state),
        Some(TurnState::Submitted)
    );
    assert_eq!(
        store
            .get_turn("turn_1")
            .and_then(ExecView::provider_turn_id),
        None
    );
}

#[test]
fn reports_for_a_finished_execution_never_reach_the_next_one() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    complete_with(&mut store, key, "turn_1", "first answer");
    let first = store.exec("turn_1");
    let second = store
        .insert_turn("turn_2", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
    let version = store.version();

    // A cancel that lost the race to the first execution's completion still
    // sees that execution finished once the next one runs.
    assert!(store.cancel_execution_complete(first));
    assert!(!store.execution_owns_session(first));
    store.set_turn_usage(first, json!({"output_tokens": 9}));
    store.raise_denied_requests(first, 3);
    assert!(!store.mark_turn_started(first, Some("provider-1")));
    assert_eq!(
        store.version(),
        version,
        "a late report for turn_1 changed the Session"
    );
    assert_eq!(
        store.get_turn("turn_2").map(ExecView::state),
        Some(TurnState::Submitted)
    );

    assert!(store.mark_turn_started(second, Some("provider-2")));
    let started = store.get_turn("turn_2").and_then(ExecView::started_at_ms);
    let version = store.version();
    assert!(
        !store.mark_turn_started(second, Some("provider-2")),
        "an execution was acknowledged twice"
    );
    assert_eq!(store.version(), version);
    assert_eq!(
        store.get_turn("turn_2").and_then(ExecView::started_at_ms),
        started
    );
    assert!(
        store
            .complete_turn_if_matching(
                second,
                Some("provider-2"),
                Some("second answer".to_owned()),
                false
            )
            .unwrap_or_else(|error| panic!("failed to complete turn_2: {error}"))
    );
    let result = result_of(&store, "turn_2");
    assert_eq!(result.usage(), None);
    assert_eq!(result.denied_requests(), 0);
}

#[test]
fn a_cancel_completes_only_once_its_control_and_the_provider_settle() {
    let mut store = busy_store();
    let execution = store.exec("turn_1");
    assert!(store.cancel_execution(execution, 1));
    let version = store.version();
    assert!(
        !store.cancel_execution(execution, 1),
        "an execution was canceled twice"
    );
    assert_eq!(store.version(), version);
    assert!(store.cancel_controls_pending(execution));

    assert!(
        !store.settle_canceled_turn(execution, None),
        "the cancel settled while its control was still out"
    );
    assert!(!store.cancel_execution_complete(execution));
    assert!(store.finish_cancel_control(execution));
    assert!(!store.cancel_controls_pending(execution));
    assert!(store.cancel_execution_complete(execution));
    assert_eq!(state(&store), SessionState::Idle);
}

#[test]
fn a_repeated_start_of_a_canceled_execution_publishes_nothing() {
    let mut store = busy_store();
    let execution = store.exec("turn_1");
    assert!(store.cancel_execution(execution, 1));
    let version = store.version();
    assert!(store.mark_turn_started(execution, Some("provider-turn")));
    assert!(
        store.version() > version,
        "the provider turn the canceled execution ran as went unseen"
    );

    let version = store.version();
    assert!(store.mark_turn_started(execution, Some("provider-turn")));
    assert!(store.mark_turn_started(execution, None));
    assert_eq!(store.version(), version, "a repeated start changed nothing");
    assert_eq!(
        store
            .get_turn("turn_1")
            .and_then(ExecView::provider_turn_id),
        Some("provider-turn")
    );
}

#[test]
fn a_steer_settles_only_for_the_execution_it_was_written_to() {
    let mut store = busy_store();
    let key = store.key("codex:thread-1");
    let first = store.exec("turn_1");
    assert!(store.begin_steer_attempt(first, "steer-1", "also check b"));
    assert!(
        store
            .complete_turn_if_matching(first, None, Some("done".to_owned()), false)
            .unwrap_or_else(|error| panic!("failed to complete turn_1: {error}"))
    );
    let second = store
        .insert_turn("turn_2", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
    let version = store.version();

    // The provider reads the steer only once the next execution runs.
    assert!(!store.finish_steer_attempt(second, "steer-1", "also check b", true));
    assert_eq!(store.version(), version);
}

#[test]
fn an_answer_attempt_belongs_to_the_execution_that_opened_its_request() {
    let mut store = busy_store();
    let key = store.key("codex:thread-1");
    let first = store.exec("turn_1");
    let request = store
        .open_request(first, approval_draft("p1"))
        .unwrap_or_else(|| panic!("request was not opened"));
    let Some(AnswerClaim::Started(attempt)) =
        store.begin_request_answer(key, &request, &Answer::Allow)
    else {
        panic!("answer was not started");
    };
    // The execution finishes while the answer is still being sent.
    assert!(
        store
            .complete_turn_if_matching(first, None, Some("done".to_owned()), false)
            .unwrap_or_else(|error| panic!("failed to complete turn_1: {error}"))
    );
    let second = store
        .insert_turn("turn_2", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));

    assert!(!store.answer_attempt_owns_execution(first, &request, attempt));
    assert!(!store.answer_attempt_owns_execution(second, &request, attempt));
}

#[test]
fn an_answer_started_before_a_rotation_commits_after_it() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    store
        .insert_turn("turn_1", key)
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    let request_id = store
        .open_request(running(&store, key), approval_draft("provider-1"))
        .unwrap_or_else(|| panic!("request was not opened"));
    let Some(crate::requests::AnswerClaim::Started(attempt)) =
        store.begin_request_answer(key, &request_id, &Answer::Allow)
    else {
        panic!("answer was not started");
    };
    bind(&mut store, "codex:thread-1", "codex:thread-2");
    assert!(store.finish_request_answer(
        key,
        &request_id,
        attempt,
        &Answer::Allow,
        Outcome::Allowed,
        serde_json::json!({}),
    ));
    assert!(store.open_requests(store.key("codex:thread-2")).is_empty());
}

#[test]
fn only_one_turn_can_claim_a_session() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@worker",
            title: "worker",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "codex:thread-1");
    store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert first turn: {error}"));
    assert!(
        store
            .insert_turn("turn_2", store.key("codex:thread-1"))
            .is_err()
    );
    assert!(
        store.get_turn("turn_2").is_none(),
        "a refused prompt left an execution behind"
    );
    assert_eq!(
        store.latest_execution_seq(store.key("codex:thread-1")),
        Some(1)
    );
}

#[test]
fn claude_cannot_claim_a_turn_before_session_start() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "claude:session",
            alias: "@claude",
            title: "claude",
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    assert!(store.set_session_running(store.key("claude:session")));

    assert!(
        store
            .insert_turn("turn_1", store.key("claude:session"))
            .is_err()
    );
}

#[test]
fn stop_must_match_a_running_provider_turn() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@worker",
            title: "worker",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "codex:thread-1");
    store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started(store.exec("turn_1"), Some("provider-1")));
    assert!(
        !store
            .complete_turn_if_matching(
                store.exec("turn_1"),
                Some("provider-2"),
                Some("wrong".to_owned()),
                false
            )
            .unwrap_or_else(|error| panic!("failed to reject stop: {error}"))
    );
    assert!(
        store
            .complete_turn_if_matching(
                store.exec("turn_1"),
                Some("provider-1"),
                Some("done".to_owned()),
                false
            )
            .unwrap_or_else(|error| panic!("failed to complete turn: {error}"))
    );
}

#[test]
fn late_cancel_cannot_clear_a_newer_active_turn() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@worker",
            title: "worker",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "codex:thread-1");
    store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert first turn: {error}"));
    assert!(store.mark_turn_started(store.exec("turn_1"), None));
    assert!(
        store
            .complete_turn_if_matching(store.exec("turn_1"), None, Some("done".to_owned()), false)
            .unwrap_or_else(|error| panic!("failed to complete first turn: {error}"))
    );
    store
        .insert_turn("turn_2", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert second turn: {error}"));
    assert!(!store.cancel_turn(store.exec("turn_1")));
    let session = store
        .get_session("codex:thread-1")
        .unwrap_or_else(|| panic!("session missing"));
    assert_eq!(session.active_turn_id.as_deref(), Some("turn_2"));
}

#[test]
fn active_cancel_waits_for_provider_quiescence() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@worker",
            title: "worker",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    mark_ready(&mut store, "codex:thread-1");
    store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started(store.exec("turn_1"), Some("provider-turn")));
    store.set_session_state(store.key("codex:thread-1"), SessionState::Busy);
    assert!(store.cancel_turn(store.exec("turn_1")));
    let session = store
        .get_session("codex:thread-1")
        .unwrap_or_else(|| panic!("session missing"));
    assert_eq!(session.state, SessionState::Quiescing);
    assert_eq!(session.active_turn_id.as_deref(), Some("turn_1"));
    assert!(store.settle_canceled_turn(store.exec("turn_1"), Some("provider-turn")));
    let session = store
        .get_session("codex:thread-1")
        .unwrap_or_else(|| panic!("settled session missing"));
    assert_eq!(session.state, SessionState::Idle);
    assert!(session.active_turn_id.is_none());
}

#[test]
fn terminal_session_cannot_be_resurrected() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@worker",
            title: "worker",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    store.set_session_stopped(store.key("codex:thread-1"));
    assert!(!store.set_session_state(store.key("codex:thread-1"), SessionState::Idle));
    let session = store
        .get_session("codex:thread-1")
        .unwrap_or_else(|| panic!("session missing"));
    assert_eq!(session.state, SessionState::Stopped);
}

#[test]
fn provider_qualified_lookup_and_reservation_are_agent_scoped() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:shared-id",
            alias: "@codex",
            title: "codex",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert session: {error}"));
    assert_eq!(
        store
            .get_session("codex:shared-id")
            .map(|session| session.meta.id),
        Some("codex:shared-id".to_owned())
    );
    let launch = store
        .insert_session(&NewSession {
            id: "internal:LAUNCH01",
            alias: "@launch",
            title: "launch",
            agent: "claude",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert launch: {error}"))
        .key();
    assert!(!store.reserve_provider_session("codex:shared-id", launch));
    assert!(store.reserve_provider_session("claude:shared-id", launch));
    store.release_provider_session("claude:shared-id", launch);
}

#[test]
#[allow(clippy::too_many_lines)]
fn launch_id_rekeys_every_retained_session_record() {
    let mut store = State::default();
    store
        .insert_session(&NewSession {
            id: "codex:thread-1",
            alias: "@worker",
            title: "old generation",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert old Session: {error}"));
    mark_ready(&mut store, "codex:thread-1");
    store.append_message(store.key("codex:thread-1"), MessageBody::notice("old"));
    store.set_session_stopped(store.key("codex:thread-1"));

    store
        .insert_session(&NewSession {
            id: "internal:ABC12345",
            alias: "@worker",
            title: "new generation",
            agent: "codex",
            cwd: "/tmp",
            model: None,
            effort: None,
            harness_options: &[],
            approvals: ApprovalsMode::Auto,
        })
        .unwrap_or_else(|error| panic!("failed to insert launch Session: {error}"));
    mark_ready(&mut store, "internal:ABC12345");
    let turn = store
        .insert_turn("turn_rekey", store.key("internal:ABC12345"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    store.record_event(
        Some(store.key("internal:ABC12345")),
        Some("turn_rekey"),
        "turn.submitted",
    );
    store.append_message(store.key("internal:ABC12345"), MessageBody::notice("new"));

    let retained = store.key("codex:thread-1");
    let launch = store.key("internal:ABC12345");
    assert!(store.reserve_provider_session("codex:thread-1", launch));
    assert_eq!(
        bind(&mut store, "internal:ABC12345", "codex:thread-1"),
        retained
    );

    assert!(store.get_session("internal:ABC12345").is_none());
    assert_eq!(store.list_sessions().len(), 1);
    assert_eq!(
        store.execution(retained, turn.seq()).map(ExecView::turn_id),
        Some("turn_rekey")
    );
    // The launch event keeps the identity it was written with; the
    // canonical timeline is recorded after binding.
    let launch_events = store.read_events(Some(retained), 0).len();
    store.record_event(Some(launch), None, "session.created");
    assert_eq!(
        store.read_events(Some(retained), 0).len(),
        launch_events + 1
    );
    let messages = store.messages_after(retained, 0, 64).messages;
    assert_eq!(
        messages
            .iter()
            .map(|message| (message.seq, message.execution_seq, message.body.clone()))
            .collect::<Vec<_>>(),
        [
            (1, None, MessageBody::notice("old")),
            (2, Some(1), MessageBody::notice("new")),
        ],
        "the resumed Session continues one message history"
    );
}

#[test]
fn a_position_reserved_by_a_launch_never_replaces_the_resumed_sessions_position() {
    let mut store = State::default();
    let retained = insert(&mut store, "claude:retained", "@worker");
    mark_ready(&mut store, "claude:retained");
    let first = store.reserve_cursor(retained);
    store
        .store_cursor(retained, first, Cursor::new())
        .unwrap_or_else(|error| panic!("failed to store position {first}: {error}"));
    complete(&mut store, retained, "turn_1");
    complete(&mut store, retained, "turn_2");
    store.set_session_stopped(retained);

    let launch = insert(&mut store, "internal:LAUNCH01", "@worker");
    mark_ready(&mut store, "internal:LAUNCH01");
    // A fetch that addressed the launch reserved a position in its numbering.
    let reserved = store.reserve_cursor(launch);
    assert_eq!(
        reserved, first,
        "both Sessions number their positions from 1"
    );
    assert!(store.reserve_provider_session("claude:retained", launch));
    assert_eq!(
        bind(&mut store, "internal:LAUNCH01", "claude:retained"),
        retained
    );
    let mut launch_cut = Cursor::new();
    launch_cut.p.x = 2;
    let refused = store
        .store_cursor(launch, reserved, launch_cut)
        .err()
        .unwrap_or_else(|| panic!("the launch's position was stored under the retained Session"));
    assert_eq!(code_of(&refused), Some(Code::NotFound));

    let replayed = store
        .resolve_cursor(retained, &first.to_string())
        .unwrap_or_else(|error| panic!("position {first} is gone: {error}"));
    assert_eq!(
        execution_seqs(&store, retained, replayed.p.x),
        [1, 2],
        "replaying the retained Session's first position lost its results"
    );
}

#[test]
fn an_id_a_session_rotated_away_from_never_names_another_session() {
    let mut store = State::default();
    let first = insert(&mut store, "claude:A", "@first");
    mark_ready(&mut store, "claude:A");
    bind(&mut store, "claude:A", "claude:B");
    let other = insert(&mut store, "claude:C", "@other");
    mark_ready(&mut store, "claude:C");
    let generation = store.lease(other);

    assert!(
        matches!(
            store.bind_session_id(generation, "claude:A"),
            Err(BindError::Conflict(_))
        ),
        "another Session rotated to an ID the daemon already published"
    );
    assert!(
        store
            .insert_session(&NewSession {
                id: "claude:A",
                alias: "@new",
                title: "new",
                agent: "claude",
                cwd: "/tmp",
                model: None,
                effort: None,
                harness_options: &[],
                approvals: ApprovalsMode::Auto,
            })
            .is_err(),
        "a new Session started out with an ID the daemon already published"
    );
    assert_eq!(store.resolve("claude:A"), Some(first));
    assert_eq!(
        store
            .session(other)
            .map(|session| session.meta.id)
            .as_deref(),
        Some("claude:C")
    );
    assert_eq!(
        bind(&mut store, "claude:B", "claude:A"),
        first,
        "the Session an ID names can rotate back to it"
    );
}

#[test]
fn a_published_session_never_merges_into_a_stopped_one() {
    let mut store = State::default();
    let stopped = insert(&mut store, "claude:A", "@stopped");
    mark_ready(&mut store, "claude:A");
    complete(&mut store, stopped, "turn_a");
    store.set_session_stopped(stopped);
    let live = insert(&mut store, "claude:B", "@live");
    mark_ready(&mut store, "claude:B");
    complete(&mut store, live, "turn_b");
    let generation = store.lease(live);

    assert!(
        store.bind_session_id(generation, "claude:A").is_err(),
        "a published Session merged into a stopped one"
    );
    assert_eq!(execution_seqs(&store, stopped, 0), [1]);
    assert_eq!(execution_seqs(&store, live, 0), [1]);
    assert_eq!(store.resolve("claude:B"), Some(live));
}

#[test]
fn an_ended_session_never_binds_a_late_rotation() {
    let mut store = State::default();
    let retained = insert(&mut store, "claude:A", "@worker");
    mark_ready(&mut store, "claude:A");
    let generation = store.lease(retained);
    store.set_session_stopped(retained);
    assert!(
        store.bind_session_id(generation, "claude:B").is_err(),
        "a stopped Session took a rotation from its ended generation"
    );
    assert_eq!(
        store
            .session(retained)
            .map(|session| session.meta.id)
            .as_deref(),
        Some("claude:A")
    );
    assert_eq!(store.resolve("claude:B"), None);

    let launch = insert(&mut store, "internal:LAUNCH01", "@worker");
    let launch_generation = store.lease(launch);
    store.set_session_failed(launch);
    assert!(
        store
            .bind_session_id(launch_generation, "claude:A")
            .is_err(),
        "a failed launch resumed the retained Session"
    );
    assert_eq!(store.resolve("claude:A"), Some(retained));
    assert_eq!(store.resolve("internal:LAUNCH01"), Some(launch));
}

#[test]
fn an_alias_names_a_launch_only_once_it_is_published() {
    let mut store = State::default();
    let retained = insert(&mut store, "claude:A", "@worker");
    mark_ready(&mut store, "claude:A");
    store.set_session_stopped(retained);
    let launch = insert(&mut store, "internal:LAUNCH01", "@worker");
    mark_ready(&mut store, "internal:LAUNCH01");

    assert_eq!(
        store.resolve("@worker"),
        None,
        "an alias named a launch that has no public ID"
    );
    assert_eq!(store.resolve("internal:LAUNCH01"), Some(launch));
    assert!(store.reserve_provider_session("claude:A", launch));
    assert_eq!(bind(&mut store, "internal:LAUNCH01", "claude:A"), retained);
    assert_eq!(store.resolve("@worker"), Some(retained));
}

#[test]
fn a_restarting_or_stopping_session_rejects_old_generation_rotation() {
    let mut store = State::default();
    let key = insert(&mut store, "claude:A", "@worker");
    mark_ready(&mut store, "claude:A");
    let generation = store.lease(key);
    store
        .begin_session_restart(generation, "claude:A")
        .unwrap_or_else(|error| panic!("restart failed: {error}"));

    assert!(
        matches!(
            store.bind_session_id(generation, "claude:B"),
            Err(BindError::Stale(_))
        ),
        "an old generation rotated a Session while it was restarting"
    );
    assert_eq!(
        store.session(key).map(|session| session.meta.id).as_deref(),
        Some("claude:A")
    );
    assert_eq!(store.resolve("claude:B"), None);

    let stopping = insert(&mut store, "claude:C", "@stop");
    mark_ready(&mut store, "claude:C");
    let stop_gen = store.lease(stopping);
    store
        .begin_stop(stop_gen, false)
        .unwrap_or_else(|error| panic!("stop failed: {error:?}"));
    assert!(
        matches!(
            store.bind_session_id(stop_gen, "claude:D"),
            Err(BindError::Stale(_))
        ),
        "a stopping Session accepted a rotation"
    );
    assert_eq!(store.resolve("claude:D"), None);
}

#[test]
fn an_unreserved_launch_never_merges_into_a_stopped_session() {
    let mut store = State::default();
    let stopped_a = insert(&mut store, "claude:A", "@a");
    mark_ready(&mut store, "claude:A");
    complete(&mut store, stopped_a, "turn_a");
    store.set_session_stopped(stopped_a);

    let stopped_b = insert(&mut store, "claude:B", "@b");
    mark_ready(&mut store, "claude:B");
    complete(&mut store, stopped_b, "turn_b");
    store.set_session_stopped(stopped_b);

    // A fresh launch with no provider reservation must not absorb stopped_a.
    let fresh = insert(&mut store, "internal:FRESH01", "@fresh");
    let fresh_gen = store.lease(fresh);
    assert!(
        matches!(
            store.bind_session_id(fresh_gen, "claude:A"),
            Err(BindError::Conflict(_))
        ),
        "an unreserved launch merged into a stopped Session"
    );
    assert_eq!(execution_seqs(&store, stopped_a, 0), [1]);

    // A launch that reserved claude:A must not merge into claude:B.
    let wrong = insert(&mut store, "internal:WRONG01", "@wrong");
    let wrong_gen = store.lease(wrong);
    assert!(store.reserve_provider_session("claude:A", wrong));
    assert!(
        matches!(
            store.bind_session_id(wrong_gen, "claude:B"),
            Err(BindError::Conflict(_))
        ),
        "a launch merged into a stopped Session it did not reserve"
    );
    assert_eq!(execution_seqs(&store, stopped_b, 0), [1]);
}

#[test]
fn a_published_session_from_an_internal_harness_keeps_its_alias_and_events() {
    let mut store = State::default();
    let launch = insert(&mut store, "internal:LAUNCH01", "@worker");
    mark_ready(&mut store, "internal:LAUNCH01");
    assert!(!store.is_published(launch));
    assert_eq!(store.resolve("@worker"), None);

    store.record_event(Some(launch), None, "session.created");
    let pre_bind = store.read_events(Some(launch), 0);
    assert!(
        pre_bind.iter().all(|event| event.session_id.is_none()),
        "pre-bind events leaked an unpublished launch ID"
    );

    assert_eq!(
        bind(&mut store, "internal:LAUNCH01", "internal:acp-1"),
        launch
    );
    assert!(store.is_published(launch));
    assert_eq!(store.resolve("internal:LAUNCH01"), None);
    assert_eq!(store.resolve("internal:acp-1"), Some(launch));
    assert_eq!(store.resolve("@worker"), Some(launch));

    store.record_event(Some(launch), None, "session.created");
    let events = store.read_events(Some(launch), 0);
    assert_eq!(events.len(), pre_bind.len() + 1);
    assert_eq!(
        events.last().and_then(|event| event.session_id.as_deref()),
        Some("internal:acp-1")
    );
}

#[test]
fn a_session_never_binds_an_id_reserved_by_another_launch() {
    let mut store = State::default();
    let reserving = insert(&mut store, "internal:RESUME01", "@resuming");
    assert!(store.reserve_provider_session("claude:external-1", reserving));

    let other = insert(&mut store, "claude:other", "@other");
    mark_ready(&mut store, "claude:other");
    let generation = store.lease(other);

    assert!(
        matches!(
            store.bind_session_id(generation, "claude:external-1"),
            Err(BindError::Conflict(_))
        ),
        "another Session rotated onto an ID reserved by an in-flight resume"
    );
    assert_eq!(store.resolve("claude:external-1"), None);

    let launch_gen = store.lease(reserving);
    assert_eq!(
        store
            .bind_session_id(launch_gen, "claude:external-1")
            .ok()
            .map(GenLease::key),
        Some(reserving),
        "the launch holding the reservation must still bind its own ID"
    );
}

fn approval_draft(provider_key: &str) -> RequestDraft {
    RequestDraft {
        kind: RequestKind::Approval,
        provider_key: provider_key.to_owned(),
        provider: ProviderRequest::CodexCommand,
        tool: "exec".to_owned(),
        summary: "touch a".to_owned(),
        input: serde_json::json!({"command": "touch a"}),
        cwd: None,
        reason: None,
        text: None,
        choices: Vec::new(),
    }
}

fn busy_store() -> State {
    let mut store = ready_store();
    store
        .insert_turn("turn_1", store.key("codex:thread-1"))
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.set_session_state(store.key("codex:thread-1"), SessionState::Busy));
    store
}

fn state(store: &State) -> SessionState {
    store
        .get_session("codex:thread-1")
        .unwrap_or_else(|| panic!("session missing"))
        .state
}

#[test]
fn a_session_is_blocked_exactly_while_a_request_is_pending() {
    let mut store = busy_store();
    let first = store
        .open_request(
            running(&store, store.key("codex:thread-1")),
            approval_draft("p1"),
        )
        .unwrap_or_else(|| panic!("request was not opened"));
    let second = store
        .open_request(
            running(&store, store.key("codex:thread-1")),
            approval_draft("p2"),
        )
        .unwrap_or_else(|| panic!("request was not opened"));
    assert_eq!((first.as_str(), second.as_str()), ("r1", "r2"));
    assert_eq!(
        store
            .request(store.key("codex:thread-1"), &first)
            .and_then(RequestRecord::execution_seq),
        Some(1)
    );
    assert_eq!(state(&store), SessionState::Blocked);

    let allowed = Answer::Allow;
    let Some(crate::requests::AnswerClaim::Started(first_attempt)) =
        store.begin_request_answer(store.key("codex:thread-1"), "r1", &allowed)
    else {
        panic!("first answer attempt did not start");
    };
    assert!(store.finish_request_answer(
        store.key("codex:thread-1"),
        "r1",
        first_attempt,
        &allowed,
        Outcome::Allowed,
        serde_json::json!({"resolution": "allowed"}),
    ));
    assert_eq!(state(&store), SessionState::Blocked, "r2 is still pending");
    assert!(
        !store.finish_request_answer(
            store.key("codex:thread-1"),
            "r1",
            first_attempt,
            &allowed,
            Outcome::Allowed,
            serde_json::json!({"resolution": "allowed"}),
        ),
        "a Request is resolved once"
    );
    let Some(crate::requests::AnswerClaim::Started(second_attempt)) =
        store.begin_request_answer(store.key("codex:thread-1"), "r2", &allowed)
    else {
        panic!("second answer attempt did not start");
    };
    assert!(store.finish_request_answer(
        store.key("codex:thread-1"),
        "r2",
        second_attempt,
        &allowed,
        Outcome::Allowed,
        serde_json::json!({"resolution": "allowed"}),
    ));
    assert_eq!(state(&store), SessionState::Busy);

    let kinds = store
        .read_events(Some(store.key("codex:thread-1")), 0)
        .into_iter()
        .map(|event| event.kind)
        .filter(|kind| matches!(kind.as_str(), "session.blocked" | "session.resumed"))
        .collect::<Vec<_>>();
    assert_eq!(kinds, ["session.blocked", "session.resumed"]);
}

#[test]
fn an_old_generations_request_neither_holds_nor_strands_the_next_execution() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    let old = store.lease(key);
    let first = store
        .insert_turn("turn_1", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_1: {error}"));
    let old_request = store
        .open_request(first, approval_draft("p1"))
        .unwrap_or_else(|| panic!("r1 was not opened"));
    let Some(AnswerClaim::Started(attempt)) =
        store.begin_request_answer(key, &old_request, &Answer::Allow)
    else {
        panic!("the answer to r1 did not start");
    };
    // The answer to r1 is still being written when a restart replaces the
    // provider it was for.
    assert!(
        store
            .begin_session_restart(old, "codex:thread-1")
            .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
    );
    store.exited(old, "replaced");
    let new = store
        .start_restarted_session(old)
        .unwrap_or_else(|| panic!("the replacement did not launch"));
    mark_ready(&mut store, "codex:thread-1");
    let second = store
        .insert_turn("turn_2", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
    store
        .open_request(second, approval_draft("p2"))
        .unwrap_or_else(|| panic!("r2 was not opened"));
    assert_eq!(state(&store), SessionState::Blocked);

    assert_eq!(store.cancel_requests(new, "p2"), 1);
    assert_eq!(
        state(&store),
        SessionState::Busy,
        "the replaced provider's answer held the next execution blocked"
    );

    assert!(store.fail_withdrawn_request_answer(key, &old_request, attempt, &Answer::Allow));
    assert_eq!(state(&store), SessionState::Busy);
    assert!(store.open_requests(key).is_empty());
    assert!(store.begin_steer_attempt(second, "steer-1", "go on"));
}

fn permission_draft(provider_key: &str) -> RequestDraft {
    RequestDraft {
        provider: ProviderRequest::AcpPermission {
            options: json!([{"optionId": "allow", "name": "Allow", "kind": "allow_once"}]),
        },
        ..approval_draft(provider_key)
    }
}

fn start_answer(store: &mut State, key: SessionKey, request: &str) -> u64 {
    let Some(AnswerClaim::Started(attempt)) =
        store.begin_request_answer(key, request, &Answer::Allow)
    else {
        panic!("the answer to {request} did not start");
    };
    attempt
}

fn open_ids(store: &State, key: SessionKey) -> Vec<String> {
    store
        .open_requests(key)
        .into_iter()
        .map(|request| request.id)
        .collect()
}

#[test]
fn reading_a_request_shares_its_answer_and_draft_instead_of_copying_them() {
    let mut store = busy_store();
    let key = store.key("codex:thread-1");
    let execution = running(&store, key);
    let mut draft = approval_draft("7");
    draft.input = json!({"content": "c".repeat(2 * 1024 * 1024)});
    let id = store
        .open_request(execution, draft)
        .unwrap_or_else(|| panic!("r1 was not opened"));
    let reason: Arc<str> = Arc::from("a".repeat(2 * 1024 * 1024));
    let answer = Answer::Deny {
        message: Some(Arc::clone(&reason)),
    };
    assert!(matches!(
        store.begin_request_answer(key, &id, &answer),
        Some(AnswerClaim::Started(_))
    ));
    let reason_of = |record: &RequestRecord| match &record.answer_attempt {
        Some(Answer::Deny {
            message: Some(message),
        }) => Arc::clone(message),
        other => panic!("{id} has no denial in progress: {other:?}"),
    };

    let stored = store
        .request(key, &id)
        .cloned()
        .unwrap_or_else(|| panic!("{id} is gone"));
    let offered = store.open_requests(key);
    assert!(Arc::ptr_eq(&reason_of(&stored), &reason));
    assert!(Arc::ptr_eq(&reason_of(&offered[0]), &reason));
    assert!(Arc::ptr_eq(&stored.draft, &offered[0].draft));
}

#[test]
fn a_withdrawn_request_keeps_its_receipt_but_is_never_offered_or_answered_again() {
    let mut store = busy_store();
    let key = store.key("codex:thread-1");
    let lease = store.lease(key);
    let first = store.exec("turn_1");
    let r1 = store
        .open_request(first, approval_draft("7"))
        .unwrap_or_else(|| panic!("r1 was not opened"));
    let attempt = start_answer(&mut store, key, &r1);
    assert!(store.answer_deliverable(lease, &r1, attempt).is_some());
    assert!(store.answer_deliverable(lease, &r1, attempt + 1).is_none());

    // Codex withdraws r1 before its answer reaches the transport, ends the
    // execution, and asks again under the same request ID in the next one.
    let version = store.version();
    assert_eq!(store.cancel_requests(lease, "7"), 1);
    assert!(store.version() > version, "the withdrawal went unseen");
    assert_eq!(state(&store), SessionState::Busy);
    assert!(
        store
            .complete_turn_if_matching(first, None, Some("done".to_owned()), false)
            .unwrap_or_else(|error| panic!("failed to complete turn_1: {error}"))
    );
    let second = store
        .insert_turn("turn_2", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
    let r2 = store
        .open_request(second, approval_draft("7"))
        .unwrap_or_else(|| panic!("r2 was not opened"));

    assert!(
        store.answer_deliverable(lease, &r1, attempt).is_none(),
        "r1's answer would answer r2"
    );
    assert_eq!(open_ids(&store, key), std::slice::from_ref(&r2));
    assert!(
        store.request(key, &r1).is_some(),
        "r1 is kept for its answer's receipt"
    );

    assert!(store.retry_request_answer(key, &r1, attempt, &Answer::Allow));
    assert_eq!(
        store
            .request(key, &r1)
            .and_then(|request| request.resolution.as_ref())
            .map(|resolution| resolution.outcome),
        Some(Outcome::Canceled)
    );
    assert_eq!(open_ids(&store, key), [r2]);
    assert_eq!(state(&store), SessionState::Blocked, "r1 resumed turn_2");
}

#[test]
fn an_answer_reaches_only_the_process_of_its_requests_generation() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    let old = store.lease(key);
    let first = store
        .insert_turn("turn_1", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_1: {error}"));
    let r1 = store
        .open_request(first, permission_draft("1"))
        .unwrap_or_else(|| panic!("r1 was not opened"));
    let old_attempt = start_answer(&mut store, key, &r1);
    assert!(
        store
            .begin_session_restart(old, "codex:thread-1")
            .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
    );
    store.exited(old, "replaced");
    let new = store
        .start_restarted_session(old)
        .unwrap_or_else(|| panic!("the replacement did not launch"));
    mark_ready(&mut store, "codex:thread-1");
    let second = store
        .insert_turn("turn_2", key)
        .unwrap_or_else(|error| panic!("failed to submit turn_2: {error}"));
    // The replacement numbers its requests afresh.
    let r2 = store
        .open_request(second, permission_draft("1"))
        .unwrap_or_else(|| panic!("r2 was not opened"));
    let new_attempt = start_answer(&mut store, key, &r2);

    assert!(store.answer_deliverable(new, &r1, old_attempt).is_none());
    assert!(store.answer_deliverable(old, &r1, old_attempt).is_none());
    assert!(store.answer_deliverable(old, &r2, new_attempt).is_none());
    assert!(store.answer_deliverable(new, &r2, new_attempt).is_some());
    assert_eq!(
        store.acp_permissions_of(second),
        ["1"],
        "a cancel would answer the replaced process's permission in the replacement"
    );
    assert!(store.acp_permissions_of(first).is_empty());
    assert!(store.withdraw_acp_permissions(old).is_empty());
}

#[test]
fn a_permission_whose_answer_was_handed_over_is_never_cancelled() {
    let mut store = busy_store();
    let key = store.key("codex:thread-1");
    let lease = store.lease(key);
    let execution = running(&store, key);
    let handed = store
        .open_request(execution, permission_draft("1"))
        .unwrap_or_else(|| panic!("r1 was not opened"));
    let sending = store
        .open_request(execution, permission_draft("2"))
        .unwrap_or_else(|| panic!("r2 was not opened"));
    let waiting = store
        .open_request(execution, permission_draft("3"))
        .unwrap_or_else(|| panic!("r3 was not opened"));
    store
        .open_request(execution, approval_draft("4"))
        .unwrap_or_else(|| panic!("r4 was not opened"));
    let handed_attempt = start_answer(&mut store, key, &handed);
    let sending_attempt = start_answer(&mut store, key, &sending);
    assert_eq!(store.acp_permissions_of(execution), ["1", "2", "3"]);

    let version = store.version();
    store.mark_answer_handed(key, &handed, handed_attempt);
    assert_eq!(store.version(), version, "nothing observable changed");
    assert_eq!(store.acp_permissions_of(execution), ["2", "3"]);

    let closed = store
        .withdraw_acp_permissions(lease)
        .into_iter()
        .map(|request| (request.id, request.provider_key))
        .collect::<Vec<_>>();
    assert_eq!(
        closed,
        [(sending.clone(), "2".to_owned()), (waiting, "3".to_owned())]
    );
    assert!(
        store.version() > version,
        "the closed permissions went unseen"
    );
    assert!(store.acp_permissions_of(execution).is_empty());
    assert_eq!(open_ids(&store, key), [handed.clone(), "r4".to_owned()]);
    assert!(
        store
            .answer_deliverable(lease, &sending, sending_attempt)
            .is_none()
    );
    assert!(store.finish_request_answer(
        key,
        &handed,
        handed_attempt,
        &Answer::Allow,
        Outcome::Allowed,
        json!({}),
    ));
}

/// Open a Request on the running execution and hand an answer to it over,
/// as delivery does. Returns the Request, the answer's attempt, and its
/// gate.
fn handed_answer(store: &mut State, draft: RequestDraft) -> (String, u64, DeliveryGate) {
    let key = store.key("codex:thread-1");
    let execution = running(store, key);
    let id = store
        .open_request(execution, draft)
        .unwrap_or_else(|| panic!("the Request was not opened"));
    let attempt = start_answer(store, key, &id);
    let gate = store
        .answer_deliverable(store.lease(key), &id, attempt)
        .unwrap_or_else(|| panic!("the answer to {id} is not deliverable"));
    store.mark_answer_handed(key, &id, attempt);
    (id, attempt, gate)
}

#[test]
fn an_answer_waiting_to_be_written_is_withheld_once_the_provider_withdraws_its_request() {
    let mut store = busy_store();
    let key = store.key("codex:thread-1");
    let execution = running(&store, key);
    let (_, _, withdrawn) = handed_answer(&mut store, approval_draft("7"));
    let (_, _, canceled) = handed_answer(&mut store, approval_draft("8"));
    let (_, _, other) = handed_answer(&mut store, approval_draft("9"));

    assert_eq!(store.cancel_requests(store.lease(key), "7"), 1);
    assert!(
        !withdrawn.is_open(),
        "the answer would reach a request asked again under 7"
    );

    // The provider withdraws a Request a cancel already closed.
    assert!(store.cancel_execution(execution, 1));
    assert!(canceled.is_open());
    assert_eq!(store.cancel_requests(store.lease(key), "8"), 0);
    assert!(!canceled.is_open());
    assert!(
        other.is_open(),
        "only a withdrawn Request's answer is withheld"
    );
}

#[test]
fn a_cancel_leaves_an_answer_on_its_way_until_the_execution_ends() {
    let mut store = busy_store();
    let key = store.key("codex:thread-1");
    let execution = running(&store, key);
    let (_, _, gate) = handed_answer(&mut store, permission_draft("1"));

    assert!(store.cancel_execution(execution, 1));
    assert!(
        gate.is_open(),
        "the provider still waits for the answer it was handed, not for a cancel"
    );

    let _ = store
        .finish_turn_if_matching(execution, None, TurnState::Interrupted, None, None)
        .unwrap_or_else(|error| panic!("failed to finish turn_1: {error}"));
    assert!(store.finish_cancel_control(execution));
    assert!(
        !gate.is_open(),
        "the provider's request ended with its turn"
    );
}

#[test]
fn an_answer_on_its_way_is_withheld_once_its_execution_or_process_ends() {
    type Ending = (&'static str, fn(&mut State));
    let endings: [Ending; 5] = [
        ("completed", |store| {
            let execution = running(store, store.key("codex:thread-1"));
            let completed = store.complete_turn_if_matching(execution, None, None, false);
            assert!(matches!(completed, Ok(true)));
        }),
        ("failed", |store| {
            let execution = running(store, store.key("codex:thread-1"));
            assert!(store.fail_execution(execution, "provider_error", "gone"));
        }),
        ("exited", |store| {
            store.exited(store.lease(store.key("codex:thread-1")), "exited");
        }),
        ("stopped", |store| {
            let lease = store.lease(store.key("codex:thread-1"));
            assert!(store.begin_stop(lease, false).is_ok());
        }),
        ("restarted", |store| {
            let lease = store.lease(store.key("codex:thread-1"));
            assert!(matches!(
                store.begin_session_restart(lease, "codex:thread-1"),
                Ok(true)
            ));
        }),
    ];
    for (ending, end) in endings {
        let mut store = busy_store();
        let (_, _, gate) = handed_answer(&mut store, approval_draft("7"));
        end(&mut store);
        assert!(!gate.is_open(), "{ending}");
    }
}

#[test]
fn an_answer_whose_attempt_settled_is_no_longer_on_its_way() {
    let mut store = busy_store();
    let key = store.key("codex:thread-1");
    let (failed, attempt, gate) = handed_answer(&mut store, approval_draft("7"));
    assert!(store.fail_request_answer(key, &failed, attempt, &Answer::Allow));
    assert!(!gate.is_open());
}

#[test]
fn a_withdrawn_request_whose_answer_never_left_resumes_its_execution() {
    let mut store = busy_store();
    let key = store.key("codex:thread-1");
    let execution = running(&store, key);
    let request = store
        .open_request(execution, approval_draft("p1"))
        .unwrap_or_else(|| panic!("r1 was not opened"));
    let Some(AnswerClaim::Started(attempt)) =
        store.begin_request_answer(key, &request, &Answer::Allow)
    else {
        panic!("the answer to r1 did not start");
    };
    assert_eq!(store.cancel_requests(store.lease(key), "p1"), 1);
    assert!(
        store.open_requests(key).is_empty(),
        "r1 can no longer be answered"
    );
    assert_eq!(
        state(&store),
        SessionState::Busy,
        "nothing is left to answer, though r1's answer is still on its way"
    );

    assert!(store.retry_request_answer(key, &request, attempt, &Answer::Allow));

    assert!(store.open_requests(key).is_empty());
    assert_eq!(state(&store), SessionState::Busy);
}

#[test]
fn an_idle_session_cannot_be_blocked() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    complete(&mut store, key, "turn_1");
    // Only an execution lease can block a Session, and the one left from the
    // finished execution no longer owns it.
    assert!(
        store
            .open_request(store.exec("turn_1"), approval_draft("p1"))
            .is_none()
    );
    assert_eq!(state(&store), SessionState::Idle);
}

#[test]
fn ending_the_execution_closes_its_pending_requests_as_canceled() {
    let mut store = busy_store();
    store.open_request(
        running(&store, store.key("codex:thread-1")),
        approval_draft("p1"),
    );
    assert!(store.cancel_turn(store.exec("turn_1")));
    assert!(store.open_requests(store.key("codex:thread-1")).is_empty());
    assert_eq!(
        store
            .request(store.key("codex:thread-1"), "r1")
            .and_then(|request| request.resolution.as_ref())
            .map(|resolution| resolution.outcome),
        Some(Outcome::Canceled)
    );
    assert_eq!(state(&store), SessionState::Quiescing);
}

#[test]
fn a_refused_approval_is_counted_on_the_running_execution() {
    let mut store = busy_store();
    for decision in [Decision::Approved, Decision::Denied, Decision::TimedOut] {
        store.append_message(
            store.key("codex:thread-1"),
            MessageBody::approval(decision, Decider::ProviderReviewer, None, None, "exec", "x"),
        );
    }
    assert_eq!(
        store.get_turn("turn_1").map(ExecView::denied_requests),
        Some(2)
    );
    store.raise_denied_requests(store.exec("turn_1"), 1);
    assert_eq!(
        store.get_turn("turn_1").map(ExecView::denied_requests),
        Some(2),
        "the provider's own count never lowers what dlgt observed"
    );
    store.raise_denied_requests(store.exec("turn_1"), 3);
    store.raise_denied_requests(store.exec("turn_1"), 1);
    assert_eq!(
        store.get_turn("turn_1").map(ExecView::denied_requests),
        Some(3),
        "a lower count from the provider never lowers its own earlier count"
    );
}

#[test]
fn the_effective_approvals_mode_reports_why_it_differs() {
    let mut store = ready_store();
    assert!(store.set_effective_approvals(
        store.lease(store.key("codex:thread-1")),
        ApprovalsMode::Ask,
        "provider reported permission mode default"
    ));
    let approvals = store
        .get_session("codex:thread-1")
        .unwrap_or_else(|| panic!("session missing"))
        .meta
        .approvals;
    assert_eq!(approvals.requested, ApprovalsMode::Auto);
    assert_eq!(approvals.effective, ApprovalsMode::Ask);
    assert_eq!(
        approvals.reason.as_deref(),
        Some("provider reported permission mode default")
    );
    assert!(store.set_effective_approvals(
        store.lease(store.key("codex:thread-1")),
        ApprovalsMode::Auto,
        "back"
    ));
    assert!(
        store
            .get_session("codex:thread-1")
            .is_some_and(|session| session.approvals.reason.is_none())
    );
    assert!(store.set_auth(store.lease(store.key("codex:thread-1")), Auth::Subscription));
    assert!(!store.set_auth(store.lease(store.key("codex:thread-1")), Auth::Subscription));
}

#[test]
fn what_a_replaced_generation_reports_never_describes_its_replacement() {
    let mut store = ready_store();
    let old = store.lease(store.key("codex:thread-1"));
    assert!(
        store
            .begin_session_restart(old, "codex:thread-1")
            .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
    );
    store.exited(old, "replaced");
    let new = store
        .start_restarted_session(old)
        .unwrap_or_else(|| panic!("the replacement did not launch"));
    assert!(store.set_auth(new, Auth::Subscription));
    store.set_resolved_model(new, "new-model");

    // The replaced process reports late, after its replacement started.
    assert!(!store.set_auth(old, Auth::ApiKey));
    store.set_resolved_model(old, "old-model");
    store.set_agent_info(old, Some(json!({"name": "old-agent"})));
    assert!(!store.set_effective_approvals(old, ApprovalsMode::Bypass, "old process"));

    let session = store
        .get_session("codex:thread-1")
        .unwrap_or_else(|| panic!("session missing"));
    assert_eq!(
        (
            session.auth,
            session.resolved_model.as_deref(),
            session.agent_info.as_ref(),
            session.approvals.effective,
        ),
        (
            Some(Auth::Subscription),
            Some("new-model"),
            None,
            ApprovalsMode::Auto,
        )
    );
}

#[test]
fn only_observable_changes_advance_the_change_stamps() {
    let mut store = ready_store();
    let worker = store.key("codex:thread-1");
    let other = insert(&mut store, "claude:other", "@other");
    let generation = store.lease(worker);
    let version = store.version();
    let other_changed = store.changed_at(other);

    store.touch_provider(worker);
    store.set_launch_failure(generation, json!({"code": "PROVIDER_ERROR"}));
    store.record_event(Some(worker), None, "provider.stop_unmatched");
    assert_eq!(
        store.version(),
        version,
        "provider liveness and diagnostics woke change waiters"
    );

    store
        .insert_turn("turn_1", worker)
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.version() > version);
    assert_eq!(store.changed_at(worker), Some(store.version()));
    assert_eq!(
        store.changed_at(other),
        other_changed,
        "a change to one Session moved another Session's stamp"
    );
}

#[test]
fn an_event_lost_to_retention_is_an_observable_change() {
    let mut store = ready_store();
    let worker = store.key("codex:thread-1");
    let version = store.version();
    for _ in store.read_events(None, 0).len()..EVENT_RETENTION {
        store.record_event(Some(worker), None, "provider.stop_unmatched");
    }
    assert_eq!(store.version(), version, "a diagnostic woke change waiters");

    // The next diagnostic pushes the worker's oldest event out.
    let evicted = store.evicted_event_seq();
    store.record_event(Some(worker), None, "provider.stop_unmatched");
    assert!(store.evicted_event_seq() > evicted);
    assert!(store.version() > version, "an evicted event woke no waiter");
    assert_eq!(store.changed_at(worker), Some(store.version()));
}

fn mint_cursor(store: &mut State, scope: SessionKey) -> u64 {
    let number = store.reserve_cursor(scope);
    store
        .store_cursor(scope, number, Cursor::new())
        .unwrap_or_else(|error| panic!("failed to store position {number}: {error}"));
    number
}

#[test]
fn a_cursor_lost_to_retention_is_an_observable_change() {
    let mut store = ready_store();
    let worker = store.key("codex:thread-1");
    let other = insert(&mut store, "claude:other", "@other");
    let other_changed = store.changed_at(other);
    let version = store.version();

    let first = mint_cursor(&mut store, worker);
    let mut minted = 1;
    while store.resolve_cursor(worker, &first.to_string()).is_ok() {
        assert_eq!(
            store.version(),
            version,
            "minting position {minted} woke change waiters"
        );
        assert!(minted < 10_000, "retention never dropped position {first}");
        mint_cursor(&mut store, worker);
        minted += 1;
    }

    assert!(
        store.version() > version,
        "position {first} expired without waking a waiter"
    );
    assert_eq!(store.changed_at(worker), Some(store.version()));
    assert_eq!(store.changed_at(other), other_changed);
}

#[test]
fn a_request_retention_kept_for_its_waiter_is_dropped_observably() {
    let mut store = busy_store();
    let key = store.key("codex:thread-1");
    // Each Request has a duplicate answer waiting on it, so retention can drop
    // none of them until a waiter leaves.
    let mut awaited = Vec::new();
    for index in 0..=RESOLVED_RETENTION {
        let request_id = store
            .open_request(running(&store, key), approval_draft(&format!("p{index}")))
            .unwrap_or_else(|| panic!("request {index} was not opened"));
        let Some(AnswerClaim::Started(attempt)) =
            store.begin_request_answer(key, &request_id, &Answer::Allow)
        else {
            panic!("answer {index} did not start");
        };
        assert_eq!(
            store.begin_request_answer(key, &request_id, &Answer::Allow),
            Some(AnswerClaim::Waiting(attempt))
        );
        assert!(store.finish_request_answer(
            key,
            &request_id,
            attempt,
            &Answer::Allow,
            Outcome::Allowed,
            json!({}),
        ));
        awaited.push((request_id, attempt));
    }

    let (oldest, attempt) = &awaited[0];
    assert!(store.request(key, oldest).is_some());
    let version = store.version();
    store.release_answer_waiter(key, oldest, *attempt);
    assert!(store.request(key, oldest).is_none());
    assert!(
        store.version() > version,
        "retention dropped {oldest} without waking a waiter"
    );
    assert_eq!(store.changed_at(key), Some(store.version()));

    // Back within retention, the next release drops nothing.
    let version = store.version();
    let (next, attempt) = &awaited[1];
    store.release_answer_waiter(key, next, *attempt);
    assert!(store.request(key, next).is_some());
    assert_eq!(store.version(), version);
}

#[test]
fn every_way_an_answer_fails_applies_request_retention_at_once() {
    type Fail = fn(&mut State, SessionKey, &str, u64, &str) -> bool;
    let ways: [(&str, Fail); 3] = [
        ("an ambiguous delivery", |store, key, id, attempt, _| {
            store.fail_request_answer(key, id, attempt, &Answer::Allow)
        }),
        (
            "a withdrawal before the transport took it",
            |store, key, id, attempt, provider_key| {
                assert_eq!(store.cancel_requests(store.lease(key), provider_key), 1);
                store.retry_request_answer(key, id, attempt, &Answer::Allow)
            },
        ),
        (
            "a withdrawal from a replaced runtime",
            |store, key, id, attempt, provider_key| {
                assert_eq!(store.cancel_requests(store.lease(key), provider_key), 1);
                store.fail_withdrawn_request_answer(key, id, attempt, &Answer::Allow)
            },
        ),
    ];
    for (way, fail) in ways {
        let mut store = busy_store();
        let key = store.key("codex:thread-1");
        let answer = |store: &mut State, index: usize| {
            let request_id = store
                .open_request(running(store, key), approval_draft(&format!("p{index}")))
                .unwrap_or_else(|| panic!("request {index} was not opened"));
            let Some(AnswerClaim::Started(attempt)) =
                store.begin_request_answer(key, &request_id, &Answer::Allow)
            else {
                panic!("answer {index} did not start");
            };
            (request_id, attempt)
        };
        let mut resolved = Vec::new();
        for index in 0..RESOLVED_RETENTION {
            let (id, attempt) = answer(&mut store, index);
            assert!(store.finish_request_answer(
                key,
                &id,
                attempt,
                &Answer::Allow,
                Outcome::Allowed,
                json!({}),
            ));
            resolved.push(id);
        }

        let (failing, attempt) = answer(&mut store, RESOLVED_RETENTION);
        let provider_key = format!("p{RESOLVED_RETENTION}");
        assert!(
            fail(&mut store, key, &failing, attempt, &provider_key),
            "{way}"
        );
        assert!(
            store.request(key, &resolved[0]).is_none(),
            "after {way}, retention left the oldest Request for a later call to drop"
        );

        // A later cancel that closes nothing has nothing to drop, unseen.
        let version = store.version();
        assert_eq!(store.cancel_requests(store.lease(key), "unknown"), 0);
        assert!(store.request(key, &resolved[1]).is_some(), "{way}");
        assert_eq!(store.version(), version, "{way}");
    }
}

#[test]
fn a_waiter_wakes_once_what_it_waits_for_is_committed() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    store
        .insert_turn("turn_1", key)
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    let hub = Hub::new(store);
    let deadline = Instant::now() + Duration::from_secs(5);
    let started = std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            hub.wait_until(deadline, |state| {
                state
                    .get_turn("turn_1")
                    .filter(|turn| turn.state() == TurnState::Running)
                    .map(|turn| turn.provider_turn_id().map(str::to_owned))
            })
        });
        hub.with(|state| state.mark_turn_started(state.exec("turn_1"), Some("provider-turn")));
        waiter
            .join()
            .unwrap_or_else(|_| panic!("the waiter panicked"))
    });
    assert_eq!(started, Some(Some("provider-turn".to_owned())));
}

#[test]
fn a_runtime_leaving_its_session_wakes_waiters_by_itself() {
    let mut store = State::default();
    let key = insert(&mut store, "claude:s1", "@s1");
    mark_ready(&mut store, "claude:s1");
    let generation = store.lease(key);
    store.attach_projection(
        generation,
        ProviderProjection::Claude(ClaudeTurns::default()),
    );
    let hub = Hub::new(store);
    let deadline = Instant::now() + Duration::from_secs(10);
    let (woke, left) = std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            hub.wait_until(deadline, |state| {
                state.projection(generation).is_none().then(Instant::now)
            })
        });
        hub.await_sleeper();
        let (before, after, changed_at, left) = hub.with(|state| {
            let before = state.version();
            // No lifecycle event comes with it.
            state.retire_runtime(generation);
            (
                before,
                state.version(),
                state.changed_at(key),
                Instant::now(),
            )
        });
        assert!(after > before, "the runtime left unnoticed");
        assert_eq!(changed_at, Some(after));
        let woke = waiter
            .join()
            .unwrap_or_else(|_| panic!("the waiter panicked"));
        (woke, left)
    });
    let woke = woke.unwrap_or_else(|| panic!("the waiter never saw the runtime leave"));
    assert!(
        woke.duration_since(left) < Duration::from_secs(5),
        "the waiter slept until its deadline"
    );
}

#[test]
fn a_generation_projection_lives_until_its_process_exits() {
    let mut store = State::default();
    let key = insert(&mut store, "claude:s1", "@s1");
    mark_ready(&mut store, "claude:s1");
    let generation = store.lease(key);
    store.attach_projection(
        generation,
        ProviderProjection::Claude(ClaudeTurns::default()),
    );
    let begin = |store: &mut State, generation: GenLease| {
        let execution = ExecLease {
            owner: generation,
            seq: 1,
        };
        store.with_projection(generation, ProviderProjection::as_claude_mut, |_, turns| {
            turns.begin(execution, "u-prompt");
        })
    };
    let unread = |store: &State| {
        store
            .projection(generation)
            .and_then(ProviderProjection::as_claude)
            .map(|turns| turns.unread().len())
    };

    let other = GenLease {
        key,
        generation: generation.generation + 1,
    };
    assert_eq!(
        begin(&mut store, other),
        None,
        "another generation reached the projection"
    );
    assert_eq!(begin(&mut store, generation), Some(()));
    assert_eq!(unread(&store), Some(1), "the projection left its Session");

    store.exited(generation, "provider exited");
    assert_eq!(unread(&store), None);
    assert_eq!(begin(&mut store, generation), None);
}

#[test]
fn an_unpublished_launch_event_does_not_bump_version() {
    let mut store = State::new("test".to_owned());
    let launch = insert(&mut store, "internal:LAUNCH01", "@worker");
    let before = store.version();
    store.record_event(Some(launch), None, "session.created");
    assert_eq!(
        store.version(),
        before,
        "a pre-bind event hidden from fetch bumped version without eviction"
    );

    bind(&mut store, "internal:LAUNCH01", "claude:published-1");
    let after_bind = store.version();
    store.record_event(Some(launch), None, "session.created");
    assert!(
        store.version() > after_bind,
        "a published event did not advance version"
    );
}
