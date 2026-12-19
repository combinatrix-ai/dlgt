mod answer;
pub(crate) mod cancel;
pub(crate) mod launch;
mod models;
mod send;

use std::collections::HashMap;
use std::path::Path;

use anyhow::{Context, Result};
use serde_json::{Value, json};

use crate::config;
use crate::error::{Code, WithCode, fail};
use crate::lifecycle::Lifecycle;
use crate::protocol::{HarnessSpec, SessionRecord, SessionState};
use crate::provider::{Agent, claude_desktop_search_marker};
use crate::providers::AgentRuntime;
use crate::requests::PUBLISHED_REQUEST_LIMIT;
use crate::server::Daemon;
use crate::server::rpc::params_string;
use crate::state::{ExecLease, FrozenResult, LiveRuntime, SessionKey, State, now_ms};

impl Daemon {
    fn public_session(&self, key: SessionKey, session: &SessionRecord) -> Value {
        self.hub
            .with(|state| public_session_locked(state, key, session))
    }

    /// Tell the ACP process of `runtime` that the permissions its
    /// generation still waits on are cancelled. They close first, so an
    /// answer arriving meanwhile never races that reply.
    fn cancel_acp_permissions(&self, runtime: &LiveRuntime) -> Result<()> {
        let AgentRuntime::Acp { control, .. } = runtime.handle.as_ref() else {
            return Ok(());
        };
        let permissions = self
            .hub
            .with(|state| state.withdraw_acp_permissions(runtime.lease));
        for permission in permissions {
            control
                .respond_server_request(
                    &permission.provider_key,
                    &json!({"outcome":{"outcome":"cancelled"}}),
                )
                .with_context(|| {
                    format!("failed to cancel pending ACP permission {}", permission.id)
                })?;
        }
        Ok(())
    }

    pub(crate) fn stop_session(&self, params: &Value) -> Result<Value> {
        let selector = params_string(params, "session")?;
        let (session, runtime) = self
            .hub
            .with(|state| {
                let key = state.resolve(selector)?;
                Some((state.session(key)?, state.live_runtime(key)))
            })
            .with_context(|| format!("session not found: {selector}"))
            .code(Code::NotFound)?;
        let runtime = runtime
            .with_context(|| format!("session is not active: {}", session.id))
            .code(Code::SessionUnavailable)?;
        let force = params
            .get("force")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        self.cancel_acp_permissions(&runtime)?;
        // Stop the generation this request found; a restart in between owns
        // the Session now. A stop already in progress can still be forced.
        self.hub
            .with(|state| state.begin_stop(runtime.lease, force))
            .map_err(|refusal| refusal.into_error(&session.id))?;
        if force {
            runtime.handle.force_stop();
        } else {
            runtime.handle.stop();
        }
        Ok(json!({"stopping": true, "force": force, "session_id": session.id}))
    }

    /// Resolve a selector to a Session whose provider process is live, and
    /// take the leases an operation on it carries across its I/O.
    fn live_session(&self, selector: &str) -> Result<LiveSession> {
        let found = self.hub.with(|state| {
            let key = state.resolve(selector)?;
            let session = state.session(key)?;
            let runtime = state.live_runtime(key);
            let execution = runtime
                .as_ref()
                .and_then(|runtime| state.active_execution(runtime.lease));
            Some((key, session, runtime, execution))
        });
        let Some((key, session, runtime, execution)) = found else {
            fail!(
                SessionNotRunning,
                "no live Session matches {selector}; retry with --resume using the same Session ID"
            );
        };
        let runtime = live_runtime(&session, runtime)?;
        Ok(LiveSession {
            key,
            session,
            runtime,
            execution,
        })
    }

    pub(crate) fn read_session(&self, params: &Value) -> Result<Value> {
        let (key, session) = self.resolve_session(params_string(params, "session")?)?;
        let (latest_seq, result, launch_failure, requests, published, public) =
            self.hub.with(|state| {
                (
                    state.latest_execution_seq(key),
                    // A running execution must not hide the answer to the
                    // previous one.
                    state.latest_result(key),
                    (session.state == SessionState::Failed)
                        .then(|| state.launch_failure(key).cloned())
                        .flatten(),
                    state.open_requests(key),
                    state.is_published(key),
                    public_session_locked(state, key, &session),
                )
            });
        let mut value = json!({
            "session": public,
            "requests": requests
                .iter()
                .take(PUBLISHED_REQUEST_LIMIT)
                .map(crate::requests::RequestRecord::public)
                .collect::<Vec<_>>(),
            "result": result.as_deref().map(public_result),
            "execution_seq": latest_seq,
        });
        if published && provider_id_from_session(&session).is_some() {
            value["resume_command"] = json!(resume_command(&session));
        }
        if let Some(launch_failure) = launch_failure {
            value["launch_failure"] = launch_failure;
        }
        Ok(value)
    }
}

/// A Session as an operation found it when it began, all in one critical
/// section: its record, the lease of the generation that owns it with that
/// generation's ready process, and the lease of the execution it runs. The
/// operation carries these leases across its I/O instead of finding the
/// Session again.
struct LiveSession {
    key: SessionKey,
    session: SessionRecord,
    runtime: LiveRuntime,
    execution: Option<ExecLease>,
}

/// The provider process of a Session that can take work.
fn live_runtime(session: &SessionRecord, runtime: Option<LiveRuntime>) -> Result<LiveRuntime> {
    match runtime {
        Some(runtime)
            if !matches!(
                session.state,
                SessionState::Stopped
                    | SessionState::Failed
                    | SessionState::Starting
                    | SessionState::Stopping
            ) =>
        {
            Ok(runtime)
        }
        _ => fail!(
            SessionNotRunning,
            "Session {} is not running; retry with --resume using the same Session ID",
            session.id
        ),
    }
}

fn launch_environment(params: &Value) -> Result<HashMap<String, String>> {
    params
        .get("environment")
        .and_then(Value::as_object)
        .context("missing launch environment snapshot")
        .code(Code::InvalidArgument)?
        .iter()
        .map(|(key, value)| {
            value
                .as_str()
                .map(|value| (key.clone(), value.to_owned()))
                .with_context(|| format!("environment value for {key:?} must be a string"))
                .code(Code::InvalidArgument)
        })
        .collect()
}

pub(crate) fn valid_provider_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || "-_.".contains(ch))
}

/// The ACP Harness description the client resolved, for an ACP Harness only.
fn harness_spec_param(agent: &Agent, params: &Value) -> Result<Option<HarnessSpec>> {
    let spec = params.get("harness_spec").filter(|spec| !spec.is_null());
    if !agent.is_acp() {
        if spec.is_some() {
            fail!(
                InvalidArgument,
                "harness_spec is only valid for ACP Harnesses"
            );
        }
        return Ok(None);
    }
    let spec: HarnessSpec = spec
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .ok()
        .flatten()
        .with_context(|| format!("ACP Harness {:?} needs a harness_spec", agent.as_str()))
        .code(Code::InvalidArgument)?;
    if spec.command.first().is_none_or(String::is_empty) {
        fail!(InvalidArgument, "harness_spec.command must name a program");
    }
    Ok(Some(spec))
}

/// The provider's own command for opening the Session's conversation by
/// hand, when the Harness has one.
pub(crate) fn resume_command(session: &SessionRecord) -> Option<String> {
    let provider_id = provider_id_from_session(session)?;
    let agent = Agent::parse(&session.agent).ok()?;
    // The standalone agy CLI does not accept ACP's --gemini-dir.
    if session.home.is_some()
        && session
            .harness_spec
            .as_ref()
            .is_some_and(|spec| is_builtin_agy(&session.agent, spec))
    {
        return None;
    }
    let command = agent
        .resume_command(provider_id)
        .or_else(|| session.harness_spec.as_ref()?.resume_command(provider_id))?;
    if let (Some(home), Some(home_env)) = (
        session.home.as_deref(),
        home_env_for_session(&agent, session.harness_spec.as_ref()),
    ) {
        return Some(format!(
            "{home_env}={} {command}",
            crate::provider::shell_quote(home)
        ));
    }
    Some(command)
}

// Keep the stored command unchanged so restart can replace or reset the home.
pub(crate) fn acp_launch_spec(
    harness: &str,
    spec: &HarnessSpec,
    home: Option<&str>,
    environment: &mut HashMap<String, String>,
) -> HarnessSpec {
    let mut launch = spec.clone();
    if let Some(path) = home.filter(|_| is_builtin_agy(harness, spec)) {
        launch
            .command
            .extend(["--gemini-dir".to_owned(), path.to_owned()]);
        // agy's OS keychain entry is shared across Gemini directories.
        environment.insert(
            "AGY_CLI_FORCE_FILE_TOKEN_STORAGE".to_owned(),
            "1".to_owned(),
        );
    }
    launch
}

fn is_builtin_agy(harness: &str, spec: &HarnessSpec) -> bool {
    harness == "agy"
        && spec.command == ["agy", "acp"]
        && spec.home_env.as_deref() == Some("GEMINI_HOME")
}

pub(crate) fn login_hint(harness: &str, spec: &HarnessSpec, home: Option<&str>) -> Option<String> {
    let login = spec.login.as_deref()?;
    if let Some(path) = home.filter(|_| is_builtin_agy(harness, spec) && login == "agy acp --login")
    {
        let path = crate::provider::shell_quote(path);
        return Some(format!(
            "GEMINI_HOME={path} AGY_CLI_FORCE_FILE_TOKEN_STORAGE=1 agy acp --gemini-dir {path} --login"
        ));
    }
    Some(login.to_owned())
}

fn home_env_for_session<'a>(
    agent: &Agent,
    harness_spec: Option<&'a HarnessSpec>,
) -> Option<&'a str> {
    agent
        .home_env()
        .or_else(|| harness_spec.and_then(|spec| spec.home_env.as_deref()))
}

fn home_param(
    params: &Value,
    agent: &Agent,
    harness_spec: Option<&HarnessSpec>,
) -> Result<Option<config::HomeSetting>> {
    match params.get("home") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => {
            if home_env_for_session(agent, harness_spec).is_none() {
                fail!(
                    Unsupported,
                    "Harness {:?} has no home_env and does not support --home",
                    agent.as_str()
                );
            }
            Ok(Some(config::HomeSetting::parse(value)?))
        }
        Some(_) => fail!(InvalidArgument, "home must be a string"),
    }
}

fn apply_home_to_environment(
    home: Option<&config::HomeSetting>,
    home_env: Option<&str>,
    environment: &mut HashMap<String, String>,
    cwd: &Path,
) -> Result<Option<String>> {
    let Some(home) = home else {
        return Ok(None);
    };
    let Some(home_key) = home_env else {
        return Ok(None);
    };
    match home {
        config::HomeSetting::Default => {
            environment.remove(home_key);
            Ok(None)
        }
        config::HomeSetting::Path(raw) => {
            let client_home = environment.get("HOME").map(String::as_str);
            let expanded = config::expand_home_path(raw, client_home, Some(cwd))?;
            environment.insert(home_key.to_owned(), expanded.clone());
            Ok(Some(expanded))
        }
    }
}

/// The approvals part of a Session snapshot. An ACP Harness without an
/// approvals mapping runs under the agent's own configuration.
fn public_approvals(session: &SessionRecord) -> Value {
    match &session.harness_spec {
        Some(spec) if spec.approvals.is_empty() => {
            json!({"requested": null, "effective": "agent_default"})
        }
        _ => json!(session.approvals),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BusyMetrics {
    busy_for_ms: u64,
    quiet_for_ms: u64,
}

fn clamp_busy_metrics(busy_for_ms: u64, last_event_age_ms: Option<u64>) -> BusyMetrics {
    BusyMetrics {
        busy_for_ms,
        // No provider event means no evidence of activity during this busy
        // interval, so report the whole interval as quiet. If the last event
        // predates the turn, min() removes that prior-idle time.
        quiet_for_ms: last_event_age_ms.map_or(busy_for_ms, |age| age.min(busy_for_ms)),
    }
}

fn busy_metrics(state: &State, key: SessionKey, session: &SessionRecord) -> Option<BusyMetrics> {
    if session.state != SessionState::Busy {
        return None;
    }
    let now = now_ms();
    let age = |since: i64| u64::try_from(now.saturating_sub(since)).unwrap_or(0);
    // A turn is reserved before provider execution starts. Use that creation
    // timestamp rather than the provider's started_at timestamp so the
    // reported age cannot jump backwards while a provider binds.
    let busy_for_ms = state
        .lifecycle(key)
        .and_then(Lifecycle::active)
        .and_then(|active| state.execution(key, active.seq))
        .map_or(0, |execution| age(execution.created_at_ms()));
    Some(clamp_busy_metrics(
        busy_for_ms,
        state.last_provider_event_ms(key).map(age),
    ))
}

/// Current `(busy_for_ms, quiet_for_ms)` for a Busy Session inside an existing
/// Hub critical section.
pub(crate) fn busy_ages_locked(state: &State, key: SessionKey) -> Option<(u64, u64)> {
    let session = state.session(key)?;
    busy_metrics(state, key, &session).map(|metrics| (metrics.busy_for_ms, metrics.quiet_for_ms))
}

/// Build the public snapshot inside a critical section the caller already
/// holds, so a composite reader takes one cut.
pub(crate) fn public_session_locked(
    state: &State,
    key: SessionKey,
    session: &SessionRecord,
) -> Value {
    public_session_with_metrics(session, busy_metrics(state, key, session))
}

#[cfg(test)]
pub(crate) fn public_session(session: &SessionRecord) -> Value {
    public_session_with_metrics(session, None)
}

fn public_session_with_metrics(
    session: &SessionRecord,
    busy_metrics: Option<BusyMetrics>,
) -> Value {
    let mut value = json!({
        "id": session.id,
        "alias": session.alias,
        "title": session.title,
        "harness": session.agent,
        "cwd": session.cwd,
        "state": session.state.public_name(),
        "model": session.model,
        "effort": session.effort,
        "approvals": public_approvals(session),
        "created_at_ms": session.created_at_ms,
        "updated_at_ms": session.updated_at_ms,
    });
    let Some(object) = value.as_object_mut() else {
        return value;
    };
    if let Some(auth) = session.auth {
        object.insert("auth".to_owned(), json!(auth));
    }
    object.insert("auth_env".to_owned(), json!(session.auth_env));
    if let Some(home) = &session.home {
        object.insert("home".to_owned(), json!(home));
    }
    if let Some(command) = session
        .harness_spec
        .as_ref()
        .and_then(|spec| spec.command.first())
    {
        object.insert("command".to_owned(), json!(command));
    }
    if let Some(agent_info) = &session.agent_info {
        object.insert("agent_info".to_owned(), agent_info.clone());
    }
    if let Some(model) = &session.resolved_model {
        object.insert("resolved_model".to_owned(), json!(model));
    }
    if let Some(metrics) = busy_metrics
        && session.state == SessionState::Busy
    {
        object.insert("busy_for_ms".to_owned(), json!(metrics.busy_for_ms));
        object.insert("quiet_for_ms".to_owned(), json!(metrics.quiet_for_ms));
    }
    if session.agent == Agent::Claude.as_str()
        && let Some(provider_id) = provider_id_from_session(session)
    {
        object.insert(
            "claude_desktop_search_marker".to_owned(),
            json!(claude_desktop_search_marker(provider_id)),
        );
    }
    value
}

pub(crate) fn public_result(result: &FrozenResult) -> Value {
    json!({
        "execution_seq": result.execution_seq(),
        "status": result.status().as_str(),
        "final_text": result.final_message().unwrap_or_default(),
        "final_text_source": final_text_source(result),
        "denied_requests": result.denied_requests(),
        "error": result.error(),
        "started_at_ms": result.started_at_ms().unwrap_or(result.created_at_ms()),
        "completed_at_ms": result.completed_at_ms(),
        "usage": result.usage(),
    })
}

/// Where a retained `final_text` came from. `missing` is an explicit
/// diagnostic: the execution still completed, but no answer was recovered.
fn final_text_source(result: &FrozenResult) -> &'static str {
    if result.final_message().is_none_or(str::is_empty) {
        "missing"
    } else if result.final_text_recovered() {
        "messages"
    } else {
        "provider"
    }
}

pub(crate) fn provider_qualified(agent: &str, id: &str) -> bool {
    config::validate_harness_name(agent).is_ok() && valid_provider_id(id)
}

pub(crate) fn canonical_session_id(agent: &str, provider_id: &str) -> String {
    format!("{agent}:{provider_id}")
}

fn provider_id_from_session(session: &SessionRecord) -> Option<&str> {
    session
        .id
        .split_once(':')
        .filter(|(agent, id)| *agent == session.agent && !id.is_empty())
        .map(|(_, id)| id)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{
        BusyMetrics, clamp_busy_metrics, provider_id_from_session, public_result, public_session,
        public_session_with_metrics, resume_command,
    };
    use crate::protocol::SessionState;
    use crate::server::tests::ready_store;
    use crate::state::ExecView;

    #[test]
    fn public_session_exposes_one_canonical_id() {
        let store = ready_store("codex");
        let session = store
            .get_session("codex:thread-1")
            .unwrap_or_else(|| panic!("session missing"));
        let value = public_session(&session);
        assert_eq!(value["id"], "codex:thread-1");
        assert!(value.get("provider_session_id").is_none());
        assert!(value.get("resume_ref").is_none());
        assert_eq!(provider_id_from_session(&session), Some("thread-1"));
    }

    #[test]
    fn every_claude_session_exposes_its_search_marker_but_codex_does_not() {
        let store = ready_store("claude");
        let session = store
            .get_session("claude:thread-1")
            .unwrap_or_else(|| panic!("session missing"));
        let value = public_session(&session);
        assert!(value.get("marker").is_none());
        assert_eq!(value["claude_desktop_search_marker"], "dlgt:746872656164");

        let store = ready_store("codex");
        let session = store
            .get_session("codex:thread-1")
            .unwrap_or_else(|| panic!("session missing"));
        assert!(
            public_session(&session)
                .get("claude_desktop_search_marker")
                .is_none()
        );
    }

    #[test]
    fn busy_public_session_exposes_bounded_diagnostic_ages() {
        let mut store = ready_store("codex");
        store
            .insert_turn("turn_busy", store.key("codex:thread-1"))
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        store.set_session_state(store.key("codex:thread-1"), SessionState::Busy);
        let session = store
            .get_session("codex:thread-1")
            .unwrap_or_else(|| panic!("session missing"));

        let value = public_session_with_metrics(
            &session,
            Some(BusyMetrics {
                busy_for_ms: 1_234,
                quiet_for_ms: 987,
            }),
        );
        assert_eq!(value["state"], "busy");
        assert_eq!(value["busy_for_ms"], 1_234);
        assert_eq!(value["quiet_for_ms"], 987);

        let idle = ready_store("codex")
            .get_session("codex:thread-1")
            .unwrap_or_else(|| panic!("idle session missing"));
        let idle_value = public_session(&idle);
        assert!(idle_value.get("busy_for_ms").is_none());
        assert!(idle_value.get("quiet_for_ms").is_none());
    }

    #[test]
    fn quiet_age_is_clamped_to_current_busy_interval() {
        assert_eq!(
            clamp_busy_metrics(500, Some(1_200)),
            BusyMetrics {
                busy_for_ms: 500,
                quiet_for_ms: 500,
            }
        );
        assert_eq!(
            clamp_busy_metrics(500, Some(250)),
            BusyMetrics {
                busy_for_ms: 500,
                quiet_for_ms: 250,
            }
        );
        assert_eq!(
            clamp_busy_metrics(500, None),
            BusyMetrics {
                busy_for_ms: 500,
                quiet_for_ms: 500,
            }
        );
    }

    #[test]
    fn public_result_exposes_sequence_but_not_internal_turn_identity() {
        let mut store = ready_store("codex");
        let turn = store
            .insert_turn("turn_private", store.key("codex:thread-1"))
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        assert_eq!(turn.seq(), 1);
        assert!(store.mark_turn_started(store.exec("turn_private"), Some("provider_private")));
        assert!(
            store
                .complete_turn_if_matching(
                    store.exec("turn_private"),
                    Some("provider_private"),
                    Some("done".to_owned()),
                    false,
                )
                .unwrap_or_else(|error| panic!("failed to complete turn: {error}"))
        );
        let value = public_result(
            store
                .get_turn("turn_private")
                .and_then(ExecView::result)
                .unwrap_or_else(|| panic!("result missing")),
        );
        assert_eq!(value["execution_seq"], 1);
        assert_eq!(value["final_text"], "done");
        assert!(!value.to_string().contains("turn_private"));
        assert!(!value.to_string().contains("provider_private"));
    }

    #[test]
    fn restart_interrupt_result_uses_a_structured_error_object() {
        let mut store = ready_store("codex");
        store
            .insert_turn("turn_restart", store.key("codex:thread-1"))
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        let generation = store.lease(store.key("codex:thread-1"));
        assert!(
            store
                .begin_session_restart(generation, "codex:thread-1")
                .unwrap_or(false)
        );
        let result = store
            .get_turn("turn_restart")
            .and_then(ExecView::result)
            .unwrap_or_else(|| panic!("interrupted result missing"));
        assert_eq!(
            public_result(result)["error"],
            json!({
                "code": "interrupted",
                "message": "session restarted before execution completed"
            })
        );
    }

    #[test]
    fn session_home_appears_in_public_snapshot_and_resume_command() {
        let mut codex_store = ready_store("codex");
        codex_store.set_home(
            codex_store.lease(codex_store.key("codex:thread-1")),
            Some("/Users/tester/.codex-pfn".to_owned()),
        );
        let codex = codex_store
            .get_session("codex:thread-1")
            .unwrap_or_else(|| panic!("codex session missing"));
        assert_eq!(public_session(&codex)["home"], "/Users/tester/.codex-pfn");
        assert_eq!(
            resume_command(&codex).as_deref(),
            Some("CODEX_HOME=/Users/tester/.codex-pfn codex resume thread-1")
        );

        let mut claude_store = ready_store("claude");
        claude_store.set_home(
            claude_store.lease(claude_store.key("claude:thread-1")),
            Some("/Users/tester/My Claude".to_owned()),
        );
        let claude = claude_store
            .get_session("claude:thread-1")
            .unwrap_or_else(|| panic!("claude session missing"));
        assert_eq!(public_session(&claude)["home"], "/Users/tester/My Claude");
        assert_eq!(
            resume_command(&claude).as_deref(),
            Some("CLAUDE_CONFIG_DIR='/Users/tester/My Claude' claude --resume thread-1")
        );

        let default_store = ready_store("claude");
        let default_session = default_store
            .get_session("claude:thread-1")
            .unwrap_or_else(|| panic!("default claude session missing"));
        assert!(public_session(&default_session).get("home").is_none());
        assert_eq!(
            resume_command(&default_session).as_deref(),
            Some("claude --resume thread-1")
        );
    }
}
