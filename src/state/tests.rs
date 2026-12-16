use std::time::{Duration, Instant};

use serde_json::json;

use super::{BindError, EVENT_RETENTION, Hub, NewSession, SessionKey, State};
use crate::cursor::Cursor;
use crate::error::{Code, code_of};
use crate::messages::{Decider, Decision, MessageBody};
use crate::protocol::{ApprovalsMode, Auth, SessionState, TurnState};
use crate::providers::ProviderProjection;
use crate::providers::claude::ClaudeTurns;
use crate::requests::{
    Answer, AnswerClaim, Outcome, ProviderRequest, RESOLVED_RETENTION, RequestDraft, RequestKind,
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
    let key = store.key(selector);
    let generation = store.runtime_generation(key).unwrap_or_default();
    store
        .bind_session_id(key, generation, id)
        .unwrap_or_else(|error| panic!("failed to bind {id}: {error}"))
}

fn insert(store: &mut State, id: &str, alias: &str) -> SessionKey {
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
        .insert_turn(turn_id, key, "prompt")
        .unwrap_or_else(|error| panic!("failed to insert {turn_id}: {error}"));
    assert!(store.mark_turn_started(turn_id, Some(turn_id)));
    assert!(
        store
            .complete_turn_if_matching(turn_id, Some(turn_id), Some("done"), false)
            .unwrap_or_else(|error| panic!("failed to complete {turn_id}: {error}"))
    );
}

fn execution_seqs(store: &State, key: SessionKey, after: i64) -> Vec<i64> {
    store
        .results_after(key, after, 16)
        .0
        .iter()
        .map(|turn| turn.execution_seq)
        .collect()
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
        .insert_turn("turn_1", store.key("codex:thread-1"), "first")
        .unwrap_or_else(|error| panic!("failed to insert first turn: {error}"));
    let generation = store
        .runtime_generation(store.key("codex:thread-1"))
        .unwrap_or_else(|| panic!("runtime generation missing"));
    assert!(store.mark_turn_started("turn_1", Some("provider-1")));
    assert!(
        store
            .complete_turn_if_matching("turn_1", Some("provider-1"), Some("done"), false)
            .unwrap_or_else(|error| panic!("failed to complete first turn: {error}"))
    );
    assert!(
        store
            .begin_session_restart(
                store.key("codex:thread-1"),
                store
                    .runtime_generation(store.key("codex:thread-1"))
                    .unwrap_or_default(),
                "codex:thread-1",
            )
            .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
    );
    let old_generation = store
        .runtime_generation(store.key("codex:thread-1"))
        .unwrap_or_default();
    store.exited(store.key("codex:thread-1"), old_generation, "replaced");
    assert!(store.start_restarted_session(store.key("codex:thread-1"), old_generation));
    mark_ready(&mut store, "codex:thread-1");
    store
        .insert_turn("turn_2", store.key("codex:thread-1"), "second")
        .unwrap_or_else(|error| panic!("failed to insert second turn: {error}"));
    assert!(store.mark_turn_started("turn_2", Some("provider-2")));
    assert!(store.set_session_state(store.key("codex:thread-1"), SessionState::Busy));

    // A stale delivery callback may mutate only while its generation and
    // execution still own the Session.
    if store.execution_is_current(
        store.key("codex:thread-1"),
        generation,
        &first.id,
        first.execution_seq,
    ) {
        store.set_session_failed(store.key("codex:thread-1"));
    }

    let current_generation = store
        .runtime_generation(store.key("codex:thread-1"))
        .unwrap_or_else(|| panic!("runtime generation missing after restart"));
    assert!(
        store.execution_is_current(
            store.key("codex:thread-1"),
            current_generation,
            "turn_2",
            store
                .get_turn("turn_2")
                .unwrap_or_else(|| panic!("second turn missing"))
                .execution_seq,
        )
    );

    assert_eq!(
        store
            .get_session("codex:thread-1")
            .map(|session| session.state),
        Some(SessionState::Busy),
        "a stale callback changed the newer execution"
    );
    assert_eq!(
        store.get_turn("turn_2").map(|turn| turn.state),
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
        .insert_turn("turn_1", store.key("codex:thread-1"), "hello")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert_eq!(turn.state, TurnState::Submitted);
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
        .insert_turn("turn_1", store.key("agy:conversation-1"), "hello")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started("turn_1", None));

    let finished = store
        .finish_turn_if_matching("turn_1", None, TurnState::Canceled, None, None)
        .unwrap_or_else(|error| panic!("canceled provider finish was refused: {error}"));
    assert!(finished);
    assert_eq!(
        store
            .get_turn("turn_1")
            .unwrap_or_else(|| panic!("turn missing"))
            .state,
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
        .insert_turn("turn_1", store.key("codex:thread-1"), "hello")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started("turn_1", Some("provider-turn")));

    let error = store
        .finish_turn_if_matching(
            "turn_1",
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
            .state,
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
        .insert_turn("turn_1", store.key("codex:thread-1"), "first")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started("turn_1", Some("p1")));
    assert!(
        store
            .complete_turn_if_matching("turn_1", Some("p1"), Some("first-answer"), false)
            .unwrap_or_else(|error| panic!("failed to complete turn: {error}"))
    );
    store
        .insert_turn("turn_2", store.key("codex:thread-1"), "second")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started("turn_2", Some("p2")));

    assert_eq!(
        store
            .latest_turn(store.key("codex:thread-1"))
            .map(|turn| turn.execution_seq),
        Some(2)
    );
    let retained = store
        .latest_terminal_turn(store.key("codex:thread-1"))
        .unwrap_or_else(|| panic!("the previous result was hidden by the active turn"));
    assert_eq!(retained.execution_seq, 1);
    assert_eq!(retained.final_message.as_deref(), Some("first-answer"));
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
    let first = store.runtime_generation(key).unwrap_or_default();
    let id = |store: &State| store.session(key).map(|session| session.meta.id);

    let rotated = store
        .bind_session_id(key, first, "claude:second")
        .unwrap_or_else(|error| panic!("the owning generation could not rotate: {error}"));
    assert_eq!(rotated, key, "a rotation moved the Session");
    assert_eq!(id(&store).as_deref(), Some("claude:second"));
    assert_eq!(store.resolve("claude:first"), Some(key));
    assert_eq!(store.resolve("claude:second"), Some(key));

    assert!(
        store
            .begin_session_restart(key, first, "claude:second")
            .unwrap_or_else(|error| panic!("failed to begin restart: {error}"))
    );
    store.exited(key, first, "restarted");
    assert!(store.start_restarted_session(key, first));
    let second = store.runtime_generation(key).unwrap_or_default();
    assert_ne!(second, first);

    assert!(
        store.bind_session_id(key, first, "claude:stale").is_err(),
        "a replaced process renamed its replacement"
    );
    assert_eq!(id(&store).as_deref(), Some("claude:second"));
    assert_eq!(store.resolve("claude:stale"), None);
    assert_eq!(
        store.bind_session_id(key, second, "claude:third").ok(),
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
    let generation = store.runtime_generation(key).unwrap_or_default();
    bind(&mut store, "claude:first", "claude:second");

    assert_eq!(
        store
            .begin_session_restart(key, generation, "claude:first")
            .ok(),
        Some(false),
        "a restart claimed the conversation the Session rotated away from"
    );
    assert_eq!(
        store.session(key).map(|session| session.state),
        Some(SessionState::Idle)
    );
    assert_eq!(
        store
            .begin_session_restart(key, generation, "claude:second")
            .ok(),
        Some(true)
    );
}

#[test]
fn retained_events_survive_result_eviction_and_rekey_unchanged() {
    let mut store = ready_store();
    store
        .insert_turn("turn_1", store.key("codex:thread-1"), "hello")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started("turn_1", Some("provider-turn")));
    assert!(
        store
            .complete_turn_if_matching("turn_1", Some("provider-turn"), Some("done"), false)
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
                store.key("claude:provider-thread"),
                store
                    .runtime_generation(store.key("claude:provider-thread"))
                    .unwrap_or_default(),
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
                store.key("claude:provider-thread"),
                store
                    .runtime_generation(store.key("claude:provider-thread"))
                    .unwrap_or_default(),
                "claude:provider-thread",
            )
            .unwrap_or(false)
    );
    assert!(
        store.start_restarted_session(
            store.key("claude:provider-thread"),
            store
                .runtime_generation(store.key("claude:provider-thread"))
                .unwrap_or_default()
        )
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
            store.key("codex:old-session"),
            store
                .runtime_generation(store.key("codex:old-session"))
                .unwrap_or_default(),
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
            .begin_session_restart(
                store.key("codex:thread-1"),
                store
                    .runtime_generation(store.key("codex:thread-1"))
                    .unwrap_or_default(),
                "codex:thread-1",
            )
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
        .insert_turn("turn_1", store.key("codex:thread-1"), "hello")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    let generation = store
        .runtime_generation(store.key("codex:thread-1"))
        .unwrap_or_default();
    store.exited(store.key("codex:thread-1"), generation, "agent exited");
    let turn = store
        .get_turn("turn_1")
        .unwrap_or_else(|| panic!("turn missing"));
    assert_eq!(turn.state, TurnState::Failed);
    assert_eq!(
        turn.error.as_ref().map(|error| error["message"].as_str()),
        Some(Some("agent exited"))
    );
}

#[test]
fn a_terminal_result_ignores_every_late_report() {
    let mut store = ready_store();
    store
        .insert_turn("turn_1", store.key("codex:thread-1"), "hello")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    let generation = store
        .runtime_generation(store.key("codex:thread-1"))
        .unwrap_or_default();
    assert!(
        store
            .cancel_turn_with_controls("turn_1", generation, 1)
            .unwrap_or(false)
    );
    let published = store.get_turn("turn_1").map(|turn| format!("{turn:?}"));

    store.set_turn_usage("turn_1", serde_json::json!({"output_tokens": 9}));
    store.raise_denied_requests("turn_1", 3);
    store.mark_turn_started("turn_1", Some("provider-late"));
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
    store.exited(store.key("codex:thread-1"), generation, "late exit");

    let mut after = store
        .get_turn("turn_1")
        .cloned()
        .unwrap_or_else(|| panic!("turn missing"));
    // The provider's own turn ID is routing data, not part of the result.
    after.provider_turn_id = None;
    assert_eq!(Some(format!("{after:?}")), published);
}

#[test]
fn an_answer_started_before_a_rotation_commits_after_it() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    store
        .insert_turn("turn_1", key, "hello")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    let request_id = store
        .open_request(key, approval_draft("provider-1"))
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
    assert!(
        store
            .pending_requests(store.key("codex:thread-2"))
            .is_empty()
    );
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
        .insert_turn("turn_1", store.key("codex:thread-1"), "first")
        .unwrap_or_else(|error| panic!("failed to insert first turn: {error}"));
    assert!(
        store
            .insert_turn("turn_2", store.key("codex:thread-1"), "second")
            .is_err()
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
            .insert_turn("turn_1", store.key("claude:session"), "first")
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
        .insert_turn("turn_1", store.key("codex:thread-1"), "first")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started("turn_1", Some("provider-1")));
    assert!(
        !store
            .complete_turn_if_matching("turn_1", Some("provider-2"), Some("wrong"), false)
            .unwrap_or_else(|error| panic!("failed to reject stop: {error}"))
    );
    assert!(
        store
            .complete_turn_if_matching("turn_1", Some("provider-1"), Some("done"), false)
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
        .insert_turn("turn_1", store.key("codex:thread-1"), "first")
        .unwrap_or_else(|error| panic!("failed to insert first turn: {error}"));
    assert!(store.mark_turn_started("turn_1", None));
    assert!(
        store
            .complete_turn_if_matching("turn_1", None, Some("done"), false)
            .unwrap_or_else(|error| panic!("failed to complete first turn: {error}"))
    );
    store
        .insert_turn("turn_2", store.key("codex:thread-1"), "second")
        .unwrap_or_else(|error| panic!("failed to insert second turn: {error}"));
    assert!(
        !store
            .cancel_turn("turn_1")
            .unwrap_or_else(|error| panic!("failed to reject late cancel: {error}"))
    );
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
        .insert_turn("turn_1", store.key("codex:thread-1"), "first")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    assert!(store.mark_turn_started("turn_1", Some("provider-turn")));
    store.set_session_state(store.key("codex:thread-1"), SessionState::Busy);
    assert!(
        store
            .cancel_turn("turn_1")
            .unwrap_or_else(|error| panic!("failed to cancel turn: {error}"))
    );
    let session = store
        .get_session("codex:thread-1")
        .unwrap_or_else(|| panic!("session missing"));
    assert_eq!(session.state, SessionState::Quiescing);
    assert_eq!(session.active_turn_id.as_deref(), Some("turn_1"));
    assert!(
        store
            .settle_canceled_turn("turn_1", Some("provider-turn"))
            .unwrap_or_else(|error| panic!("failed to settle canceled turn: {error}"))
    );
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
        .unwrap_or_else(|error| panic!("failed to insert launch: {error}"));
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
        .insert_turn("turn_rekey", store.key("internal:ABC12345"), "hello")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    store.record_event(
        Some(store.key("internal:ABC12345")),
        Some(&turn.id),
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
        store
            .turn_for_execution(retained, turn.execution_seq)
            .map(|turn| turn.id.clone()),
        Some("turn_rekey".to_owned())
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
    let generation = store.runtime_generation(other).unwrap_or_default();

    assert!(
        matches!(
            store.bind_session_id(other, generation, "claude:A"),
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
    let generation = store.runtime_generation(live).unwrap_or_default();

    assert!(
        store.bind_session_id(live, generation, "claude:A").is_err(),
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
    let generation = store.runtime_generation(retained).unwrap_or_default();
    store.set_session_stopped(retained);
    assert!(
        store
            .bind_session_id(retained, generation, "claude:B")
            .is_err(),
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
    let launch_generation = store.runtime_generation(launch).unwrap_or_default();
    store.set_session_failed(launch);
    assert!(
        store
            .bind_session_id(launch, launch_generation, "claude:A")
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
    let generation = store.runtime_generation(key).unwrap_or_default();
    store
        .begin_session_restart(key, generation, "claude:A")
        .unwrap_or_else(|error| panic!("restart failed: {error}"));

    assert!(
        matches!(
            store.bind_session_id(key, generation, "claude:B"),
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
    let stop_gen = store.runtime_generation(stopping).unwrap_or_default();
    store
        .begin_stop(stopping, stop_gen, false)
        .unwrap_or_else(|error| panic!("stop failed: {error:?}"));
    assert!(
        matches!(
            store.bind_session_id(stopping, stop_gen, "claude:D"),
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
    let fresh_gen = store.runtime_generation(fresh).unwrap_or_default();
    assert!(
        matches!(
            store.bind_session_id(fresh, fresh_gen, "claude:A"),
            Err(BindError::Conflict(_))
        ),
        "an unreserved launch merged into a stopped Session"
    );
    assert_eq!(execution_seqs(&store, stopped_a, 0), [1]);

    // A launch that reserved claude:A must not merge into claude:B.
    let wrong = insert(&mut store, "internal:WRONG01", "@wrong");
    let wrong_gen = store.runtime_generation(wrong).unwrap_or_default();
    assert!(store.reserve_provider_session("claude:A", wrong));
    assert!(
        matches!(
            store.bind_session_id(wrong, wrong_gen, "claude:B"),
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
    let generation = store.runtime_generation(other).unwrap_or_default();

    assert!(
        matches!(
            store.bind_session_id(other, generation, "claude:external-1"),
            Err(BindError::Conflict(_))
        ),
        "another Session rotated onto an ID reserved by an in-flight resume"
    );
    assert_eq!(store.resolve("claude:external-1"), None);

    let launch_gen = store.runtime_generation(reserving).unwrap_or_default();
    assert_eq!(
        store
            .bind_session_id(reserving, launch_gen, "claude:external-1")
            .ok(),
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
        .insert_turn("turn_1", store.key("codex:thread-1"), "hello")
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
        .open_request(store.key("codex:thread-1"), approval_draft("p1"))
        .unwrap_or_else(|| panic!("request was not opened"));
    let second = store
        .open_request(store.key("codex:thread-1"), approval_draft("p2"))
        .unwrap_or_else(|| panic!("request was not opened"));
    assert_eq!((first.as_str(), second.as_str()), ("r1", "r2"));
    assert_eq!(
        store
            .request(store.key("codex:thread-1"), &first)
            .and_then(|record| record.execution_seq),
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
fn an_idle_session_cannot_be_blocked() {
    let mut store = ready_store();
    assert!(
        store
            .open_request(store.key("codex:thread-1"), approval_draft("p1"))
            .is_none()
    );
    assert_eq!(state(&store), SessionState::Idle);
}

#[test]
fn ending_the_execution_closes_its_pending_requests_as_canceled() {
    let mut store = busy_store();
    store.open_request(store.key("codex:thread-1"), approval_draft("p1"));
    assert!(
        store
            .cancel_turn("turn_1")
            .unwrap_or_else(|error| panic!("failed to cancel: {error}"))
    );
    assert!(
        store
            .pending_requests(store.key("codex:thread-1"))
            .is_empty()
    );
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
        store.get_turn("turn_1").map(|turn| turn.denied_requests),
        Some(2)
    );
    store.raise_denied_requests("turn_1", 1);
    assert_eq!(
        store.get_turn("turn_1").map(|turn| turn.denied_requests),
        Some(2),
        "the provider's own count never lowers what dlgt observed"
    );
}

#[test]
fn the_effective_approvals_mode_reports_why_it_differs() {
    let mut store = ready_store();
    assert!(store.set_effective_approvals(
        store.key("codex:thread-1"),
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
        store.key("codex:thread-1"),
        ApprovalsMode::Auto,
        "back"
    ));
    assert!(
        store
            .get_session("codex:thread-1")
            .is_some_and(|session| session.approvals.reason.is_none())
    );
    assert!(store.set_auth(store.key("codex:thread-1"), Auth::Subscription));
    assert!(!store.set_auth(store.key("codex:thread-1"), Auth::Subscription));
}

#[test]
fn only_observable_changes_advance_the_change_stamps() {
    let mut store = ready_store();
    let worker = store.key("codex:thread-1");
    let other = insert(&mut store, "claude:other", "@other");
    let generation = store.runtime_generation(worker).unwrap_or_default();
    let version = store.version();
    let other_changed = store.changed_at(other);

    store.touch_provider(worker);
    store.set_launch_failure(worker, generation, json!({"code": "PROVIDER_ERROR"}));
    store.record_event(Some(worker), None, "provider.stop_unmatched");
    assert_eq!(
        store.version(),
        version,
        "provider liveness and diagnostics woke change waiters"
    );

    store
        .insert_turn("turn_1", worker, "prompt")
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
            .open_request(key, approval_draft(&format!("p{index}")))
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
                assert!(store.cancel_requests(key, Some(provider_key)).is_empty());
                store.retry_request_answer(key, id, attempt, &Answer::Allow)
            },
        ),
        (
            "a withdrawal from a replaced runtime",
            |store, key, id, attempt, provider_key| {
                assert!(store.cancel_requests(key, Some(provider_key)).is_empty());
                store.fail_withdrawn_request_answer(key, id, attempt, &Answer::Allow)
            },
        ),
    ];
    for (way, fail) in ways {
        let mut store = busy_store();
        let key = store.key("codex:thread-1");
        let answer = |store: &mut State, index: usize| {
            let request_id = store
                .open_request(key, approval_draft(&format!("p{index}")))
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
        assert!(store.cancel_requests(key, Some("unknown")).is_empty());
        assert!(store.request(key, &resolved[1]).is_some(), "{way}");
        assert_eq!(store.version(), version, "{way}");
    }
}

#[test]
fn a_waiter_wakes_once_what_it_waits_for_is_committed() {
    let mut store = ready_store();
    let key = store.key("codex:thread-1");
    store
        .insert_turn("turn_1", key, "prompt")
        .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
    let hub = Hub::new(store);
    let deadline = Instant::now() + Duration::from_secs(5);
    let started = std::thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            hub.wait_until(deadline, |state| {
                state
                    .get_turn("turn_1")
                    .filter(|turn| turn.state == TurnState::Running)
                    .map(|turn| turn.provider_turn_id.clone())
            })
        });
        hub.with(|state| state.mark_turn_started("turn_1", Some("provider-turn")));
        waiter
            .join()
            .unwrap_or_else(|_| panic!("the waiter panicked"))
    });
    assert_eq!(started, Some(Some("provider-turn".to_owned())));
}

#[test]
fn a_generation_projection_lives_until_its_process_exits() {
    let mut store = State::default();
    let key = insert(&mut store, "claude:s1", "@s1");
    mark_ready(&mut store, "claude:s1");
    let generation = store.runtime_generation(key).unwrap_or_default();
    store.attach_projection(
        key,
        generation,
        ProviderProjection::Claude(ClaudeTurns::default()),
    );
    let begin = |store: &mut State, generation| {
        store.with_projection(
            key,
            generation,
            ProviderProjection::as_claude_mut,
            |_, turns| turns.begin("u-prompt"),
        )
    };
    let unread = |store: &State| {
        store
            .projection(key, generation)
            .and_then(ProviderProjection::as_claude)
            .map(|turns| turns.unread().len())
    };

    assert_eq!(
        begin(&mut store, generation + 1),
        None,
        "another generation reached the projection"
    );
    assert_eq!(begin(&mut store, generation), Some(()));
    assert_eq!(unread(&store), Some(1), "the projection left its Session");

    store.exited(key, generation, "provider exited");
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
