use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak, mpsc};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::config;
use crate::error::{Code, WithCode, coded, fail};
use crate::lifecycle::Phase;
use crate::messages::{Decider, Decision, MessageBody};
use crate::protocol::{
    ApprovalsMode, HarnessSpec, Response, SessionRecord, SessionState, TurnRecord, TurnState,
};
use crate::provider::{
    Agent, LaunchOptions, claude_command, claude_session_marker, codex_discovery_args,
    codex_session_args, codex_thread_params, prepare_workspace, provider_display_name,
};
use crate::providers::acp::{self, AcpConnection};
use crate::providers::claude::{self, ClaudeProcess, ClaudeTurns};
use crate::providers::codex::CodexConnection;
use crate::providers::codex_events::{self, CodexItems};
use crate::requests::{
    Answer, AnswerClaim, Outcome, PUBLISHED_REQUEST_LIMIT, ProviderRequest, RequestDraft,
    RequestKind, RequestRecord,
};
use crate::server::rpc::{ActionHint, params_string, validate_alias, validate_session_metadata};
use crate::server::{Daemon, SessionMap, test_pause};
use crate::state::{NewSession, Store, now_ms};

/// A short confirmation window covers the normal provider acknowledgement
/// without turning submission into observation. Expiry is a successful
/// `pending` receipt.
const SUBMISSION_CONFIRM_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a provider gets to acknowledge a control request it normally
/// answers at once.
const CLAUDE_CONTROL_TIMEOUT: Duration = Duration::from_secs(10);

struct ProviderReservation {
    store: Arc<Mutex<Store>>,
    provider_ref: String,
    session_id: String,
}

impl Drop for ProviderReservation {
    fn drop(&mut self) {
        if let Ok(store) = self.store.lock() {
            store.release_provider_session(&self.provider_ref, &self.session_id);
        }
    }
}

/// The provider process behind one Session and its structured channel.
pub(crate) enum AgentRuntime {
    Codex {
        control: Arc<CodexConnection>,
        thread_id: String,
        generation: u64,
    },
    Claude {
        process: Arc<ClaudeProcess>,
        turns: Arc<Mutex<ClaudeTurns>>,
        generation: u64,
    },
    Acp {
        control: Arc<AcpConnection>,
        session_id: String,
        close_supported: bool,
        turn: Arc<Mutex<AcpTurnState>>,
        generation: u64,
    },
}

#[derive(Debug, Default)]
pub(crate) struct AcpTurnState {
    turn_id: Option<String>,
    execution_seq: Option<i64>,
    final_text: String,
    pending_chunks: String,
    /// Titles by `toolCallId`: a `tool_call_update` may omit the title.
    tool_titles: HashMap<String, String>,
}

impl AcpTurnState {
    fn begin(&mut self, turn_id: &str, execution_seq: i64) {
        self.turn_id = Some(turn_id.to_owned());
        self.execution_seq = Some(execution_seq);
        self.final_text.clear();
        self.pending_chunks.clear();
        self.tool_titles.clear();
    }

    fn chunk(&mut self, text: &str) {
        self.final_text.push_str(text);
        self.pending_chunks.push_str(text);
    }

    fn flush_chunks(&mut self) -> Option<(Option<i64>, String)> {
        if self.pending_chunks.is_empty() {
            return None;
        }
        Some((self.execution_seq, std::mem::take(&mut self.pending_chunks)))
    }

    fn end(&mut self) -> (Option<i64>, String, String) {
        let result = (
            self.execution_seq,
            self.final_text.clone(),
            std::mem::take(&mut self.pending_chunks),
        );
        self.turn_id = None;
        self.execution_seq = None;
        self.final_text.clear();
        self.pending_chunks.clear();
        self.tool_titles.clear();
        result
    }
}

struct SteerDelivery<'a> {
    session: &'a SessionRecord,
    turn: &'a TurnRecord,
    runtime_generation: u64,
    attempt_id: &'a str,
    text: &'a str,
}

impl AgentRuntime {
    pub(crate) fn generation(&self) -> u64 {
        match self {
            Self::Codex { generation, .. }
            | Self::Claude { generation, .. }
            | Self::Acp { generation, .. } => *generation,
        }
    }

    fn pid(&self) -> u32 {
        match self {
            Self::Codex { control, .. } => control.pid(),
            Self::Claude { process, .. } => process.pid(),
            Self::Acp { control, .. } => control.pid(),
        }
    }

    fn stop(&self) {
        match self {
            Self::Codex { control, .. } => control.stop(),
            Self::Claude { process, .. } => process.stop(),
            Self::Acp {
                control,
                session_id,
                close_supported,
                ..
            } => {
                if *close_supported {
                    let _ = control.close_session(session_id);
                }
                control.stop();
            }
        }
    }

    pub(crate) fn force_stop(&self) {
        match self {
            Self::Codex { control, .. } => control.force_stop(),
            Self::Claude { process, .. } => process.force_stop(),
            Self::Acp { control, .. } => control.force_stop(),
        }
    }

    fn stderr_tail(&self) -> String {
        match self {
            Self::Codex { control, .. } => control.stderr_tail(),
            Self::Claude { process, .. } => process.stderr_tail(),
            Self::Acp { control, .. } => control.stderr_tail(),
        }
    }
}

/// Why a provider process never became a ready Session.
struct LaunchError {
    error: anyhow::Error,
    /// The provider's stderr tail, when the process got far enough to write.
    detail: Option<String>,
}

impl From<anyhow::Error> for LaunchError {
    fn from(error: anyhow::Error) -> Self {
        Self {
            error,
            detail: None,
        }
    }
}

impl Daemon {
    #[allow(clippy::too_many_lines)]
    pub(crate) fn create_session(&self, params: &Value) -> Result<Value> {
        let title = params_string(params, "title")?;
        validate_session_metadata(params)?;
        let generated_alias = generate_alias(title);
        let alias = params
            .get("alias")
            .and_then(Value::as_str)
            .unwrap_or(&generated_alias);
        validate_alias(alias)?;
        let agent = Agent::parse(params_string(params, "harness")?)?;
        let initial_prompt = params_string(params, "prompt")?;
        if initial_prompt.is_empty() {
            fail!(InvalidArgument, "initial prompt must not be empty");
        }
        let resume_provider_id = params.get("resume_provider_id").and_then(Value::as_str);
        if let Some(id) = resume_provider_id
            && (id.is_empty()
                || id.len() > 128
                || !id.chars().all(|character| {
                    character.is_ascii_alphanumeric() || "-_.".contains(character)
                }))
        {
            fail!(
                InvalidArgument,
                "invalid Session ID: a provider conversation ID is at most 128 letters, digits, '-', '_', or '.'"
            );
        }
        let provider_ref = resume_provider_id.map(|id| format!("{}:{id}", agent.as_str()));
        let cwd = params
            .get("cwd")
            .and_then(Value::as_str)
            .map_or_else(std::env::current_dir, |value| Ok(PathBuf::from(value)))?
            .canonicalize()
            .context("session cwd does not exist")
            .code(Code::InvalidArgument)?;
        if !cwd.is_dir() {
            fail!(
                InvalidArgument,
                "session cwd is not a directory: {}",
                cwd.display()
            );
        }
        let model = params.get("model").and_then(Value::as_str);
        let effort = params.get("effort").and_then(Value::as_str);
        if agent == Agent::Claude {
            crate::claude_models::validate_model_effort(model, effort)?;
        }
        let harness_options = match params.get("harness_options") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(options)) => options
                .iter()
                .map(|option| {
                    option
                        .as_str()
                        .map(str::to_owned)
                        .context("harness option must be a string")
                        .code(Code::InvalidArgument)
                })
                .collect::<Result<Vec<_>>>()
                .context("invalid harness_options")
                .code(Code::InvalidArgument)?,
            Some(_) => fail!(InvalidArgument, "harness_options must be an array"),
        };
        crate::provider::validate_harness_options(&agent, &harness_options)?;
        let harness_spec = harness_spec_param(&agent, params)?;
        let requested_approvals = params
            .get("approvals")
            .and_then(Value::as_str)
            .map(ApprovalsMode::parse)
            .transpose()?;
        if let Some(spec) = &harness_spec {
            check_acp_approvals(agent.as_str(), spec, requested_approvals)?;
        }
        let approvals = requested_approvals.unwrap_or(ApprovalsMode::Auto);
        let home_setting = home_param(params, &agent, harness_spec.as_ref())?;
        let mut environment = launch_environment(params)?;
        let home = apply_home_to_environment(
            home_setting.as_ref(),
            home_env_for_session(&agent, harness_spec.as_ref()),
            &mut environment,
            &cwd,
        )?;
        let auth_env = config::auth_env_names(agent.as_str(), environment.iter());
        let startup_deadline = Instant::now() + startup_timeout(params);
        let mut id = generate_internal_id();
        let new_provider_id = (agent == Agent::Claude && resume_provider_id.is_none())
            .then(|| Uuid::new_v4().to_string());

        let options = LaunchOptions {
            agent: agent.clone(),
            title,
            cwd: &cwd,
            model,
            effort,
            harness_options: &harness_options,
            new_provider_id: new_provider_id.as_deref(),
            resume_provider_id,
            environment: &environment,
            approvals,
            harness_spec: harness_spec.as_ref(),
        };

        prepare_workspace(&agent, &cwd, &environment).code(Code::LaunchFailed)?;
        for attempt in 0..16 {
            let inserted = self.lock_store()?.insert_session(&NewSession {
                id: &id,
                alias,
                title,
                agent: agent.as_str(),
                cwd: &cwd.to_string_lossy(),
                model,
                effort,
                harness_options: &harness_options,
                approvals,
            });
            match inserted {
                Ok(()) => {
                    let store = self.lock_store()?;
                    store.set_auth_env(&id, auth_env.clone());
                    store.set_home(&id, home.clone());
                    store.set_harness_spec(&id, harness_spec.clone());
                    break;
                }
                Err(error) if error.to_string().contains("session id already") && attempt < 15 => {
                    id = generate_internal_id();
                }
                Err(error) => return Err(error),
            }
        }
        // The generation this create launches. Cleanup acts only on it, so a
        // restart that replaced the Session meanwhile is never failed by it.
        let generation = self
            .lock_store()?
            .runtime_generation(&id)
            .context("Session runtime generation is missing")?;
        let _provider_reservation = if let Some(provider_ref) = provider_ref.as_deref() {
            let reserved = self
                .lock_store()?
                .reserve_provider_session(provider_ref, &id);
            if !reserved {
                self.fail_unpublished(&id, generation, "provider conversation is already reserved");
                fail!(
                    SessionBusy,
                    "provider conversation is already reserved: {provider_ref}"
                );
            }
            let reservation = ProviderReservation {
                store: Arc::clone(&self.store),
                provider_ref: provider_ref.to_owned(),
                session_id: id.clone(),
            };
            Some(reservation)
        } else {
            None
        };
        self.lock_store()?
            .record_event(Some(&id), None, "session.created");
        let runtime_session_id = Arc::new(RwLock::new(id.clone()));
        let runtime = self.launch_runtime(&id, &runtime_session_id, &options, startup_deadline)?;
        let provider_id = match runtime.as_ref() {
            AgentRuntime::Codex { thread_id, .. } => thread_id.clone(),
            AgentRuntime::Claude { .. } => resume_provider_id
                .or(new_provider_id.as_deref())
                .context("Claude launch had no provider session ID")?
                .to_owned(),
            AgentRuntime::Acp { session_id, .. } => session_id.clone(),
        };
        let canonical_id = canonical_session_id(agent.as_str(), &provider_id);
        if let Err(error) = promote_session(
            &self.store,
            &self.sessions,
            &id,
            &canonical_id,
            &runtime_session_id,
            generation,
        ) {
            runtime.force_stop();
            self.fail_unpublished(&id, generation, "failed to publish provider Session ID");
            return Err(self.session_launch_failure(
                generation,
                &id,
                &error.context("failed to publish provider Session ID"),
                None,
            ));
        }
        id = canonical_id;
        // The launch recorded its lifecycle against an internal ID that is
        // never published. Now that the Session has a public identity, record
        // the canonical timeline a caller can actually observe.
        {
            let store = self.lock_store()?;
            store.record_event(Some(&id), None, "session.created");
            store.record_event(Some(&id), None, "session.ready");
            if !auth_env.is_empty() {
                store.append_message(
                    &id,
                    crate::messages::MessageBody::notice(&auth_env_notice(&auth_env)),
                );
            }
        }
        let correlation_id = params
            .get("correlation_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        test_pause("DLGT_TEST_PAUSE_BEFORE_INITIAL_SUBMIT_MS");
        let mut response = match self.submit_turn_to(
            &json!({
                "session": id,
                "prompt": initial_prompt,
                "correlation_id": correlation_id,
            }),
            Some(generation),
        ) {
            Ok(result) => result,
            Err(error) => {
                runtime.force_stop();
                self.fail_unpublished(&id, generation, "initial prompt acceptance failed");
                return Err(self.session_launch_failure(
                    generation,
                    &id,
                    &error.context("initial prompt acceptance failed"),
                    Some(runtime.stderr_tail()),
                ));
            }
        };
        if !correlation_id.is_empty() {
            response["correlation_id"] = json!(correlation_id);
        }
        if !auth_env.is_empty() {
            response["warning"] = json!(auth_env_notice(&auth_env));
        }
        Ok(response)
    }

    /// Start the provider process for a `starting` Session and bring the
    /// Session to `idle`. Every failure is recorded on the Session.
    fn launch_runtime(
        &self,
        id: &str,
        runtime_session_id: &Arc<RwLock<String>>,
        options: &LaunchOptions<'_>,
        startup_deadline: Instant,
    ) -> Result<Arc<AgentRuntime>> {
        let generation = self
            .lock_store()?
            .runtime_generation(id)
            .context("Session runtime generation is missing")?;
        let timeout = startup_deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            let error = coded(
                Code::LaunchFailed,
                "launch failed: provider startup deadline expired",
            );
            self.lock_store()?.fail_session(
                id,
                generation,
                "launch_failed",
                "provider startup deadline expired",
            );
            return Err(self.session_launch_failure(generation, id, &error, None));
        }
        let spawned = match &options.agent {
            Agent::Claude => {
                self.spawn_claude_runtime(runtime_session_id, options, timeout, generation)
            }
            Agent::Codex => {
                self.spawn_codex_runtime(runtime_session_id, options, timeout, generation)
            }
            Agent::Acp(_) => {
                self.spawn_acp_runtime(runtime_session_id, options, timeout, generation)
            }
        };
        let runtime = match spawned {
            Ok(runtime) => runtime,
            Err(failure) => {
                let session_id = runtime_session_id
                    .read()
                    .map_or_else(|_| id.to_owned(), |id| id.clone());
                let store = self.lock_store()?;
                store.fail_session(
                    &session_id,
                    generation,
                    "launch_failed",
                    "the provider did not start",
                );
                drop(store);
                return Err(self.session_launch_failure(
                    generation,
                    &session_id,
                    &failure.error,
                    failure.detail,
                ));
            }
        };
        // Publish the runtime only while its generation owns the Session, as
        // one step under the store lock (store, then runtime map), so a
        // launch that a restart replaced never displaces the replacement.
        let store = self.lock_store()?;
        if !store.spawned(id, generation, Some(runtime.pid())) {
            store.fail_session(
                id,
                generation,
                "launch_failed",
                "the provider process exited before the Session became ready",
            );
            drop(store);
            runtime.force_stop();
            return Err(self.session_launch_failure(
                generation,
                id,
                &anyhow!(
                    "launch failed: the provider process exited before the Session became ready"
                ),
                Some(runtime.stderr_tail()),
            ));
        }
        self.sessions
            .write()
            .map_err(|_| anyhow!("session map lock poisoned"))?
            .insert(id.to_owned(), Arc::clone(&runtime));
        store.ready(id, generation);
        Ok(runtime)
    }

    /// Fail the generation a create launched, if it still owns the Session.
    fn fail_unpublished(&self, id: &str, generation: u64, message: &str) {
        if let Ok(store) = self.lock_store() {
            store.fail_session(id, generation, "launch_failed", message);
        }
    }

    /// Describe a launch that never became ready. The provider's stderr tail
    /// is its own explanation, so it travels with the error and stays on the
    /// failed Session for `show`.
    fn session_launch_failure(
        &self,
        generation: u64,
        session_id: &str,
        error: &anyhow::Error,
        detail: Option<String>,
    ) -> anyhow::Error {
        let session = self
            .lock_store()
            .ok()
            .and_then(|store| store.get_session(session_id));
        let agent = session
            .as_ref()
            .and_then(|session| Agent::parse(&session.agent).ok());
        let spec = session
            .as_ref()
            .and_then(|session| session.harness_spec.as_ref());
        let command = spec
            .map(|spec| spec.command.join(" "))
            .or_else(|| agent.as_ref().map(|agent| agent.as_str().to_owned()));
        let login = spec.and_then(|spec| spec.login.clone());
        let failure = SessionLaunchFailure::new(session_id, agent, command, login, error, detail);
        if let Ok(store) = self.lock_store() {
            store.set_launch_failure(session_id, generation, failure.to_json());
        }
        failure.into()
    }

    /// Resume a provider conversation without mutating an existing live
    /// Session. The provider-qualified Session ID is durable; aliases first
    /// resolve to a live runtime when present.
    pub(crate) fn resume_session(&self, params: &Value) -> Result<Value> {
        let selector = params_string(params, "session")?;
        let prompt = params_string(params, "prompt")?;
        if prompt.is_empty() {
            fail!(InvalidArgument, "prompt must not be empty");
        }
        let correlation_id = params
            .get("correlation_id")
            .and_then(Value::as_str)
            .unwrap_or("");

        if let Ok(existing) = self.resolve_session(selector) {
            let live = self
                .sessions
                .read()
                .map_err(|_| anyhow!("session map lock poisoned"))?
                .contains_key(&existing.id);
            if live {
                if existing.state == SessionState::Blocked {
                    fail!(SessionBlocked, "session blocked on input");
                }
                if existing.state != SessionState::Idle || existing.active_turn_id.is_some() {
                    fail!(SessionBusy, "session already has an active turn");
                }
                let mut result = self.submit_turn(params)?;
                if !correlation_id.is_empty() {
                    result["correlation_id"] = json!(correlation_id);
                }
                return Ok(result);
            }
            let provider_id = provider_id_from_session(&existing)
                .context("Session has no provider conversation")
                .code(Code::SessionNotRunning)?;
            return self.launch_resumed_session(
                params,
                &existing.agent,
                provider_id,
                Some(&existing),
            );
        }

        let (agent, provider_id) = selector
            .split_once(':')
            // Not provider_qualified: the launch validates the ID's shape and
            // reports a malformed one as INVALID_ARGUMENT, not SESSION_NOT_RUNNING.
            .filter(|(agent, id)| config::validate_harness_name(agent).is_ok() && !id.is_empty())
            .context(
                "no live Session matches selector; use codex:<id> or claude:<id> with --resume",
            )
            .code(Code::SessionNotRunning)?;
        self.launch_resumed_session(params, agent, provider_id, None)
    }

    fn launch_resumed_session(
        &self,
        params: &Value,
        agent: &str,
        provider_id: &str,
        retained: Option<&SessionRecord>,
    ) -> Result<Value> {
        let mut create = params.clone();
        let object = create
            .as_object_mut()
            .context("resume parameters must be an object")
            .code(Code::InvalidArgument)?;
        object.insert("harness".to_owned(), json!(agent));
        object.insert("resume_provider_id".to_owned(), json!(provider_id));
        object.insert(
            "title".to_owned(),
            json!(retained.map_or("resumed provider conversation", |session| &session.title)),
        );
        if let Some(retained) = retained {
            object.insert("alias".to_owned(), json!(retained.alias));
            if object.get("cwd").is_none_or(Value::is_null) {
                object.insert("cwd".to_owned(), json!(retained.cwd));
            }
            if object.get("model").is_none_or(Value::is_null) {
                object.insert("model".to_owned(), json!(retained.model));
            }
            if object.get("effort").is_none_or(Value::is_null) {
                object.insert("effort".to_owned(), json!(retained.effort));
            }
            if object.get("harness_options").is_none_or(Value::is_null) {
                object.insert(
                    "harness_options".to_owned(),
                    json!(retained.harness_options),
                );
            }
            if object.get("home").is_none_or(Value::is_null)
                && let Some(retained_home) = &retained.home
            {
                object.insert("home".to_owned(), json!(retained_home));
            }
            // The approvals mode is stored with the Session and reused
            // unless this command supplies a new one. A Harness without an
            // approvals mapping has none to reuse.
            let takes_approvals = retained
                .harness_spec
                .as_ref()
                .is_none_or(|spec| !spec.approvals.is_empty());
            if takes_approvals && object.get("approvals").is_none_or(Value::is_null) {
                object.insert(
                    "approvals".to_owned(),
                    json!(retained.approvals.requested.as_str()),
                );
            }
        } else {
            object.remove("alias");
        }
        object.remove("resume");
        self.create_session(&create)
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn restart_session(&self, params: &Value) -> Result<Value> {
        let session = self.resolve_session(params_string(params, "session")?)?;
        if matches!(
            session.state,
            SessionState::Starting | SessionState::Stopping | SessionState::Restarting
        ) {
            fail!(
                SessionUnavailable,
                "session is unavailable in state {}",
                session.state
            );
        }
        let expected_generation = self
            .lock_store()?
            .runtime_generation(&session.id)
            .context("Session runtime generation is missing")?;
        let previous_runtime = self
            .sessions
            .read()
            .map_err(|_| anyhow!("session map lock poisoned"))?
            .get(&session.id)
            .cloned();
        if let Some(runtime) = &previous_runtime {
            self.answer_pending_acp_permissions(&session.id, runtime)?;
        }
        let provider_id = provider_id_from_session(&session)
            .context("session is unavailable because it has no provider conversation to resume")
            .code(Code::SessionUnavailable)?
            .to_owned();
        let agent = Agent::parse(&session.agent)?;
        crate::provider::validate_harness_options(&agent, &session.harness_options)?;
        let cwd = PathBuf::from(&session.cwd)
            .canonicalize()
            .context("session cwd does not exist")
            .code(Code::InvalidArgument)?;
        if !cwd.is_dir() {
            fail!(
                InvalidArgument,
                "session cwd is not a directory: {}",
                cwd.display()
            );
        }
        let startup_deadline = Instant::now() + startup_timeout(params);
        let requested_home = home_param(params, &agent, session.harness_spec.as_ref())?;
        let mut environment = launch_environment(params)?;
        let effective_home_setting =
            requested_home.or_else(|| session.home.clone().map(config::HomeSetting::Path));
        let next_home = apply_home_to_environment(
            effective_home_setting.as_ref(),
            home_env_for_session(&agent, session.harness_spec.as_ref()),
            &mut environment,
            &cwd,
        )?;
        let auth_env = config::auth_env_names(agent.as_str(), environment.iter());
        let options = LaunchOptions {
            agent: agent.clone(),
            title: &session.title,
            cwd: &cwd,
            model: session.model.as_deref(),
            effort: session.effort.as_deref(),
            harness_options: &session.harness_options,
            new_provider_id: None,
            resume_provider_id: Some(&provider_id),
            environment: &environment,
            approvals: session.approvals.requested,
            harness_spec: session.harness_spec.as_ref(),
        };
        prepare_workspace(&agent, &cwd, &environment).code(Code::LaunchFailed)?;
        // Read from this request's launch environment, not the daemon's, so a
        // test can stall one of two racing restarts.
        if cfg!(debug_assertions)
            && let Some(milliseconds) = environment
                .get("DLGT_TEST_PAUSE_BEFORE_RESTART_CLAIM_MS")
                .and_then(|value| value.parse::<u64>().ok())
        {
            std::thread::sleep(Duration::from_millis(milliseconds));
        }
        if !self
            .lock_store()?
            .begin_session_restart(&session.id, expected_generation)?
        {
            fail!(
                SessionUnavailable,
                "Session {} changed state or was restarted by another request; check it before retrying",
                session.id
            );
        }
        if let Some(runtime) = previous_runtime {
            runtime.force_stop();
            loop {
                let active = self
                    .sessions
                    .read()
                    .map_err(|_| anyhow!("session map lock poisoned"))?
                    .contains_key(&session.id);
                if !active {
                    break;
                }
                if Instant::now() >= startup_deadline {
                    // Fail rather than stay `restarting`: a failed Session
                    // can be resumed, a stuck one cannot.
                    self.lock_store()?
                        .abandon_restart(&session.id, expected_generation);
                    fail!(
                        LaunchFailed,
                        "restart launch timed out while stopping the previous process"
                    );
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        } else {
            // No process of this generation is running.
            self.lock_store()?.exited(
                &session.id,
                expected_generation,
                "no provider process was running",
            );
        }
        if !self
            .lock_store()?
            .start_restarted_session(&session.id, expected_generation)
        {
            fail!(LaunchFailed, "session left restarting state before launch");
        }
        if Instant::now() >= startup_deadline {
            let generation = self
                .lock_store()?
                .runtime_generation(&session.id)
                .context("Session runtime generation is missing")?;
            self.lock_store()?.fail_session(
                &session.id,
                generation,
                "launch_failed",
                "restart launch timed out before starting the replacement process",
            );
            fail!(
                LaunchFailed,
                "restart launch timed out before starting the replacement process"
            );
        }
        {
            let store = self.lock_store()?;
            // The replacement process reports its own effective mode.
            store.set_requested_approvals(&session.id, session.approvals.requested);
            store.set_auth_env(&session.id, auth_env.clone());
            store.set_home(&session.id, next_home);
        }
        let runtime_session_id = Arc::new(RwLock::new(session.id.clone()));
        self.launch_runtime(&session.id, &runtime_session_id, &options, startup_deadline)
            .map_err(|error| {
                crate::error::with_code(
                    error.context("session restart launch failed"),
                    Code::LaunchFailed,
                )
            })?;
        let current = self.resolve_session(&session.id)?;
        let mut response = json!({"session": self.public_session(&current)?});
        if !auth_env.is_empty() {
            self.lock_store()?.append_message(
                &session.id,
                crate::messages::MessageBody::notice(&auth_env_notice(&auth_env)),
            );
            response["warning"] = json!(auth_env_notice(&auth_env));
        }
        Ok(response)
    }

    #[allow(clippy::too_many_lines)]
    fn spawn_claude_runtime(
        &self,
        runtime_session_id: &Arc<RwLock<String>>,
        options: &LaunchOptions<'_>,
        startup_timeout: Duration,
        generation: u64,
    ) -> Result<Arc<AgentRuntime>, LaunchError> {
        let spec = claude_command(options)?;
        let turns = Arc::new(Mutex::new(ClaudeTurns::default()));
        let process_slot: Arc<OnceLock<Weak<ClaudeProcess>>> = Arc::new(OnceLock::new());

        let event_store = Arc::clone(&self.store);
        let event_sessions = Arc::clone(&self.sessions);
        let event_session_id = Arc::clone(runtime_session_id);
        let event_turns = Arc::clone(&turns);
        let event_process = Arc::clone(&process_slot);
        let event_changed = Arc::clone(&self.submission_changed);
        let event_generation = generation;
        let on_event = Arc::new(move |event: Value| {
            let Ok(session_id) = event_session_id.read().map(|id| id.clone()) else {
                return;
            };
            let actions = {
                let Ok(mut turns) = event_turns.lock() else {
                    return;
                };
                let Ok(store) = event_store.lock() else {
                    return;
                };
                if !store.runtime_generation_is_current(&session_id, event_generation) {
                    return;
                }
                claude::apply_event(&store, &session_id, event_generation, &mut turns, &event)
            };
            event_changed.notify_all();
            let actions = match actions {
                Ok(actions) => actions,
                Err(error) => {
                    eprintln!("dlgt failed to apply Claude event: {error:#}");
                    return;
                }
            };
            for action in actions {
                match action {
                    claude::Action::Interrupt { turn_id } => {
                        if let Some(process) = event_process.get().and_then(Weak::upgrade) {
                            spawn_claude_cancel_control(
                                Arc::clone(&event_store),
                                Arc::clone(&event_turns),
                                process,
                                session_id.clone(),
                                turn_id,
                                event_generation,
                            );
                        }
                    }
                    claude::Action::Refuse { request_id, reason } => {
                        if let Some(process) = event_process.get().and_then(Weak::upgrade) {
                            let _ = process.refuse(&request_id, reason);
                        }
                    }
                    claude::Action::Rekey(provider_id) => {
                        test_pause("DLGT_TEST_PAUSE_BEFORE_CLAUDE_REKEY_MS");
                        let canonical = canonical_session_id("claude", &provider_id);
                        if let Err(error) = promote_session(
                            &event_store,
                            &event_sessions,
                            &session_id,
                            &canonical,
                            &event_session_id,
                            event_generation,
                        ) {
                            eprintln!("dlgt failed to rekey a rotated Claude session: {error:#}");
                        }
                    }
                }
            }
        });

        let exit_store = Arc::clone(&self.store);
        let exit_sessions = Arc::clone(&self.sessions);
        let exit_session_id = Arc::clone(runtime_session_id);
        let exit_process = Arc::clone(&process_slot);
        let exit_changed = Arc::clone(&self.submission_changed);
        let exit_generation = generation;
        let on_exit = Arc::new(move |code: Option<i32>| {
            let reason = code.map_or_else(
                || "Claude process was terminated by a signal".to_owned(),
                |code| format!("Claude process exited with code {code}"),
            );
            let detail = exit_process
                .get()
                .and_then(Weak::upgrade)
                .map(|process| process.final_stderr_tail());
            if let Ok(session_id) = exit_session_id.read().map(|id| id.clone()) {
                record_session_exit(
                    &exit_store,
                    &exit_sessions,
                    &session_id,
                    exit_generation,
                    &reason,
                    detail.as_deref(),
                );
            }
            exit_changed.notify_all();
        });

        let process = ClaudeProcess::spawn(&spec, on_event, on_exit, &self.reaper)?;
        let _ = process_slot.set(Arc::downgrade(&process));
        // Claude answers `initialize` before any prompt, which proves the
        // stream-json control channel works and reports the mode it runs in.
        let ready = match process.control(&json!({"subtype": "initialize"}), startup_timeout) {
            Ok(ready) => ready,
            Err(error) => {
                return Err(LaunchError {
                    error: error.context(
                        "launch failed: Claude did not answer the stream-json initialize request",
                    ),
                    detail: Some(process.final_stderr_tail()),
                });
            }
        };
        if let Some(mode) = ready.get("current_permission_mode").and_then(Value::as_str)
            && let Ok(session_id) = runtime_session_id.read()
            && let Ok(store) = self.store.lock()
        {
            claude::apply_permission_mode(&store, &session_id, Some(mode));
        }
        Ok(Arc::new(AgentRuntime::Claude {
            process,
            turns,
            generation,
        }))
    }

    #[allow(clippy::too_many_lines)]
    fn spawn_acp_runtime(
        &self,
        runtime_session_id: &Arc<RwLock<String>>,
        options: &LaunchOptions<'_>,
        startup_timeout: Duration,
        generation: u64,
    ) -> Result<Arc<AgentRuntime>, LaunchError> {
        let harness = options.agent.as_str().to_owned();
        let spec = options.harness_spec.ok_or_else(|| LaunchError {
            error: coded(
                Code::InvalidArgument,
                format!("ACP Harness {harness:?} has no configured command"),
            ),
            detail: None,
        })?;
        let turn = Arc::new(Mutex::new(AcpTurnState::default()));
        let discard_replay = Arc::new(AtomicBool::new(false));
        let connection_slot: Arc<OnceLock<Weak<AcpConnection>>> = Arc::new(OnceLock::new());
        let event_store = Arc::clone(&self.store);
        let event_sessions = Arc::clone(&self.sessions);
        let event_session_id = Arc::clone(runtime_session_id);
        let event_turn = Arc::clone(&turn);
        let event_connection = Arc::clone(&connection_slot);
        let event_discard_replay = Arc::clone(&discard_replay);
        let event_changed = Arc::clone(&self.submission_changed);
        let on_event: acp::NotificationHandler = Arc::new(move |message: Value| {
            let method = message.get("method").and_then(Value::as_str).unwrap_or("");
            let Ok(session_id) = event_session_id.read().map(|id| id.clone()) else {
                return message.get("id").is_none();
            };
            let accepted = match method {
                "dlgt/transport/closed" => {
                    let reason = message
                        .pointer("/params/message")
                        .and_then(Value::as_str)
                        .unwrap_or("ACP Harness connection closed");
                    let detail = event_connection
                        .get()
                        .and_then(Weak::upgrade)
                        .map(|connection| connection.stderr_tail());
                    record_session_exit(
                        &event_store,
                        &event_sessions,
                        &session_id,
                        generation,
                        reason,
                        detail.as_deref(),
                    );
                    true
                }
                "session/update" if event_discard_replay.load(Ordering::Acquire) => true,
                "session/update" => {
                    handle_acp_update(&event_store, &session_id, generation, &event_turn, &message)
                }
                "session/request_permission" | "elicitation/create" => event_connection
                    .get()
                    .and_then(Weak::upgrade)
                    .is_some_and(|connection| {
                        handle_acp_request(
                            &event_store,
                            &session_id,
                            generation,
                            &event_turn,
                            &message,
                            |id, response| {
                                let _ = connection.respond_server_request(id, response);
                            },
                        )
                    }),
                _ => message.get("id").is_none(),
            };
            event_changed.notify_all();
            accepted
        });

        let (control, initialized) = AcpConnection::connect(
            &spec.command,
            options.cwd,
            options.environment,
            startup_timeout,
            &on_event,
            &self.reaper,
        )
        .map_err(|error| LaunchError {
            error: crate::error::with_code(
                error.context("launch failed: ACP initialize"),
                Code::LaunchFailed,
            ),
            detail: None,
        })?;
        let _ = connection_slot.set(Arc::downgrade(&control));

        if harness == "opencode"
            && let Some(version) = initialized
                .pointer("/agentInfo/version")
                .and_then(Value::as_str)
            && version
                .split('.')
                .next()
                .and_then(|major| major.parse::<u64>().ok())
                .is_some_and(|major| major < 2)
        {
            control.force_stop();
            return Err(LaunchError {
                error: coded(
                    Code::LaunchFailed,
                    format!("OpenCode {version} is unsupported; upgrade to OpenCode 2 or later"),
                ),
                detail: Some(control.stderr_tail()),
            });
        }

        let session_response = if let Some(provider_id) = options.resume_provider_id {
            let params = json!({
                "sessionId":provider_id,
                "cwd":options.cwd.to_string_lossy(),
                "mcpServers":[],
            });
            if acp::session_capability(&initialized, "resume") {
                control.request("session/resume", &params, startup_timeout)
            } else if acp::load_session_capability(&initialized) {
                discard_replay.store(true, Ordering::Release);
                let loaded = control.request("session/load", &params, startup_timeout);
                discard_replay.store(false, Ordering::Release);
                loaded
            } else {
                control.force_stop();
                return Err(LaunchError {
                    error: coded(
                        Code::Unsupported,
                        "ACP agent supports neither session/resume nor session/load",
                    ),
                    detail: Some(control.stderr_tail()),
                });
            }
        } else {
            control.request(
                "session/new",
                &json!({"cwd":options.cwd.to_string_lossy(),"mcpServers":[]}),
                startup_timeout,
            )
        }
        .map_err(|error| acp_launch_error(error, &harness, &initialized, &control))?;
        let provider_session_id = session_response
            .get("sessionId")
            .and_then(Value::as_str)
            .or(options.resume_provider_id)
            .filter(|id| valid_provider_id(id))
            .context("ACP session response had no valid sessionId")
            .map_err(|error| LaunchError {
                error: crate::error::with_code(
                    error.context("launch failed: ACP session response"),
                    Code::LaunchFailed,
                ),
                detail: Some(control.stderr_tail()),
            })?
            .to_owned();

        let mode = spec.approvals.get(&options.approvals).map(String::as_str);
        let resolved_model = apply_acp_launch_options(
            &control,
            &provider_session_id,
            &session_response,
            &AcpSelection {
                model: options.model,
                effort: options.effort,
                mode,
            },
        )
        .map_err(|error| LaunchError {
            error,
            detail: Some(control.stderr_tail()),
        })?;
        if let Ok(session_id) = runtime_session_id.read()
            && let Ok(store) = self.store.lock()
        {
            store.set_agent_info(&session_id, initialized.get("agentInfo").cloned());
            if let Some(model) = resolved_model.as_deref() {
                store.set_resolved_model(&session_id, model);
            }
        }
        Ok(Arc::new(AgentRuntime::Acp {
            control,
            session_id: provider_session_id,
            close_supported: acp::session_capability(&initialized, "close"),
            turn,
            generation,
        }))
    }

    #[allow(clippy::too_many_lines)]
    fn spawn_codex_runtime(
        &self,
        runtime_session_id: &Arc<RwLock<String>>,
        options: &LaunchOptions<'_>,
        startup_timeout: Duration,
        generation: u64,
    ) -> Result<Arc<AgentRuntime>, LaunchError> {
        let event_store = Arc::clone(&self.store);
        let event_sessions = Arc::clone(&self.sessions);
        let event_session_id = Arc::clone(runtime_session_id);
        let event_changed = Arc::clone(&self.submission_changed);
        let event_generation = generation;
        let items = Mutex::new(CodexItems::default());
        let handler = Arc::new(move |message: Value| {
            let request =
                message.get("method").and_then(Value::as_str) == Some("dlgt/server/request");
            let Ok(session_id) = event_session_id.read().map(|id| id.clone()) else {
                return !request;
            };
            let mut accepted = true;
            if message.get("method").and_then(Value::as_str) == Some("dlgt/transport/closed") {
                let reason = message
                    .pointer("/params/message")
                    .and_then(Value::as_str)
                    .unwrap_or("Codex app-server connection closed");
                record_session_exit(
                    &event_store,
                    &event_sessions,
                    &session_id,
                    event_generation,
                    reason,
                    None,
                );
            } else if let Ok(mut store) = event_store.lock()
                && let Ok(mut items) = items.lock()
            {
                if !store.runtime_generation_is_current(&session_id, event_generation) {
                    return !request;
                }
                match codex_events::apply_notification(
                    &mut store,
                    &session_id,
                    &mut items,
                    &message,
                ) {
                    Ok(result) => accepted = result,
                    Err(error) => {
                        eprintln!("dlgt failed to apply Codex notification: {error:#}");
                        accepted = !request;
                    }
                }
            } else if request {
                accepted = false;
            }
            event_changed.notify_all();
            accepted
        });
        let control = CodexConnection::connect(
            handler,
            Some(options.environment),
            Some(options.cwd),
            &codex_session_args(options)?,
            startup_timeout,
            &self.reaper,
        )?;
        let detailed = |error: anyhow::Error| LaunchError {
            error,
            detail: Some(control.stderr_tail()),
        };
        let params = codex_thread_params(options);
        let (thread_id, thread) = if let Some(thread_id) = options.resume_provider_id {
            let thread = control
                .resume_thread(&params, startup_timeout)
                .map_err(|error| {
                    detailed(crate::error::with_code(
                        error.context("launch failed: Codex thread/resume"),
                        Code::LaunchFailed,
                    ))
                })?;
            (thread_id.to_owned(), thread)
        } else {
            control
                .start_thread(params, startup_timeout)
                .map_err(|error| {
                    detailed(crate::error::with_code(
                        error.context("launch failed: Codex thread/start"),
                        Code::LaunchFailed,
                    ))
                })?
        };
        if let Some(model) = thread.get("model").and_then(Value::as_str)
            && let Ok(session_id) = runtime_session_id.read()
            && let Ok(store) = self.store.lock()
        {
            store.set_resolved_model(&session_id, model);
        }
        control
            .set_thread_name(&thread_id, &provider_display_name(options.title))
            .map_err(|error| {
                detailed(crate::error::with_code(
                    error.context("launch failed: could not set the Codex thread name"),
                    Code::LaunchFailed,
                ))
            })?;
        Ok(Arc::new(AgentRuntime::Codex {
            control,
            thread_id,
            generation,
        }))
    }

    fn public_session(&self, session: &SessionRecord) -> Result<Value> {
        let store = self.lock_store()?;
        Ok(public_session_locked(&store, session))
    }

    fn answer_pending_acp_permissions(
        &self,
        session_id: &str,
        runtime: &AgentRuntime,
    ) -> Result<()> {
        let AgentRuntime::Acp { control, .. } = runtime else {
            return Ok(());
        };
        let permissions = {
            let store = self.lock_store()?;
            let Some(uid) = store.session_uid(session_id) else {
                return Ok(());
            };
            store
                .pending_requests(&uid)
                .into_iter()
                .filter(|request| {
                    matches!(
                        &request.draft.provider,
                        ProviderRequest::AcpPermission { .. }
                    )
                })
                .collect::<Vec<_>>()
        };
        for permission in permissions {
            control
                .respond_server_request(
                    &permission.draft.provider_key,
                    &json!({"outcome":{"outcome":"cancelled"}}),
                )
                .with_context(|| {
                    format!("failed to cancel pending ACP permission {}", permission.id)
                })?;
        }
        Ok(())
    }

    pub(crate) fn stop_session(&self, params: &Value) -> Result<Value> {
        let session = self.resolve_session(params_string(params, "session")?)?;
        let runtime = self.runtime(&session.id)?;
        let force = params
            .get("force")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        self.answer_pending_acp_permissions(&session.id, &runtime)?;
        // Stop the generation this request found; a restart in between owns
        // the Session now. A stop already in progress can still be forced.
        self.lock_store()?
            .begin_stop(&session.id, runtime.generation(), force)
            .map_err(|refusal| refusal.into_error(&session.id))?;
        if force {
            runtime.force_stop();
        } else {
            runtime.stop();
        }
        Ok(json!({"stopping": true, "force": force, "session_id": session.id}))
    }

    /// Resolve a selector to a Session whose provider process is live.
    fn live_session(&self, selector: &str) -> Result<(SessionRecord, Arc<AgentRuntime>)> {
        let session = self.resolve_session(selector).map_err(|_| {
            coded(
                Code::SessionNotRunning,
                format!(
                    "no live Session matches {selector}; retry with --resume using the same Session ID"
                ),
            )
        })?;
        let runtime = self
            .sessions
            .read()
            .map_err(|_| anyhow!("session map lock poisoned"))?
            .get(&session.id)
            .cloned();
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
                Ok((session, runtime))
            }
            _ => fail!(
                SessionNotRunning,
                "Session {} is not running; retry with --resume using the same Session ID",
                session.id
            ),
        }
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn submit_turn(&self, params: &Value) -> Result<Value> {
        self.submit_turn_to(params, None)
    }

    /// Accept a prompt for the live runtime, or only for `generation` when the
    /// caller launched that runtime itself and must not reach a replacement.
    #[allow(clippy::too_many_lines)]
    fn submit_turn_to(&self, params: &Value, generation: Option<u64>) -> Result<Value> {
        let (session, runtime) = self.live_session(params_string(params, "session")?)?;
        if generation.is_some_and(|generation| generation != runtime.generation()) {
            return Err(crate::lifecycle::Refusal::Stale.into_error(&session.id));
        }
        if session.state == SessionState::Blocked {
            fail!(SessionBlocked, "session blocked on input");
        }
        if matches!(session.state, SessionState::Busy | SessionState::Quiescing)
            || session.active_turn_id.is_some()
        {
            fail!(SessionBusy, "session already has an active turn");
        }
        if session.state != SessionState::Idle {
            fail!(
                SessionUnavailable,
                "session is unavailable in state {}",
                session.state
            );
        }
        let prompt = params_string(params, "prompt")?;
        if prompt.is_empty() {
            fail!(InvalidArgument, "prompt must not be empty");
        }
        let turn_id = format!("turn_{}", Uuid::new_v4().simple());
        let claude_uuid = matches!(runtime.as_ref(), AgentRuntime::Claude { .. })
            .then(|| Uuid::new_v4().to_string());
        test_pause("DLGT_TEST_PAUSE_BEFORE_SUBMIT_RESERVATION_MS");
        // A restart may have replaced the runtime captured above. Reserve the
        // execution only for the generation this prompt will be written to.
        let (turn, acceptance_cursor) = match runtime.as_ref() {
            AgentRuntime::Codex { .. } => {
                // The reservation is for the runtime captured above; a
                // restart in between makes the lifecycle refuse it as stale.
                let store = self.lock_store()?;
                let acceptance_cursor = Self::acceptance_cursor(&store, &session.id)?;
                let turn = store.submit_turn(
                    &turn_id,
                    &session.id,
                    runtime.generation(),
                    prompt,
                    false,
                )?;
                (turn, acceptance_cursor)
            }
            AgentRuntime::Claude { turns, .. } => {
                // Keep the established turns-then-store lock order. The unread
                // prompt reservation and active execution become visible as a
                // single operation before the transport write can begin.
                let mut turns = turns
                    .lock()
                    .map_err(|_| anyhow!("Claude turn lock poisoned"))?;
                // The reservation is for the runtime captured above; a
                // restart in between makes the lifecycle refuse it as stale.
                let store = self.lock_store()?;
                let acceptance_cursor = Self::acceptance_cursor(&store, &session.id)?;
                let turn = store.submit_turn(
                    &turn_id,
                    &session.id,
                    runtime.generation(),
                    prompt,
                    false,
                )?;
                test_pause("DLGT_TEST_PAUSE_BEFORE_CLAUDE_RESERVATION_MS");
                turns.begin(claude_uuid.as_deref().unwrap_or_default());
                (turn, acceptance_cursor)
            }
            AgentRuntime::Acp { turn: acp_turn, .. } => {
                let mut acp_turn = acp_turn
                    .lock()
                    .map_err(|_| anyhow!("ACP turn state lock poisoned"))?;
                let store = self.lock_store()?;
                let acceptance_cursor = Self::acceptance_cursor(&store, &session.id)?;
                let turn = store.submit_turn(
                    &turn_id,
                    &session.id,
                    runtime.generation(),
                    prompt,
                    false,
                )?;
                acp_turn.begin(&turn_id, turn.execution_seq);
                (turn, acceptance_cursor)
            }
        };
        // Build a receipt-safe snapshot before provider delivery. After the
        // delivery boundary, internal observation failures must degrade to a
        // pending receipt rather than erase idempotency and invite a retry.
        let fallback_public_session = self.public_session(&session)?;
        let mut synchronously_confirmed = false;
        let mut window_spent = false;
        // One receipt window covers delivery and acknowledgement together.
        let receipt_deadline = Instant::now() + SUBMISSION_CONFIRM_TIMEOUT;
        let remaining = || receipt_deadline.saturating_duration_since(Instant::now());
        match runtime.as_ref() {
            AgentRuntime::Codex {
                control, thread_id, ..
            } => {
                // turn/start is answered only when Codex acknowledges the turn,
                // which can take longer than the receipt window. The request
                // runs on its own thread; past the window the receipt is
                // `pending` and that thread records the outcome when it comes.
                let (sender, outcome) = mpsc::channel();
                let starter = CodexStart {
                    store: Arc::clone(&self.store),
                    control: Arc::clone(control),
                    thread_id: thread_id.clone(),
                    turn_id: turn_id.clone(),
                    generation: runtime.generation(),
                    prompt: prompt.to_owned(),
                };
                std::thread::Builder::new()
                    .name("dlgt-codex-turn-start".to_owned())
                    .spawn(move || {
                        let _ = sender.send(starter.run());
                    })
                    .context("failed to start Codex turn/start worker")?;
                match outcome.recv_timeout(remaining()) {
                    Ok(Ok(())) => synchronously_confirmed = true,
                    Ok(Err(error)) => return Err(error),
                    Err(_) => window_spent = true,
                }
            }
            AgentRuntime::Claude { process, .. } => {
                let uuid = claude_uuid.as_deref().unwrap_or_default();
                let delivered = process.send_user_within(uuid, prompt, remaining());
                if matches!(delivered, Ok(false)) {
                    window_spent = true;
                }
                if let Err(error) = delivered {
                    self.lock_store()?.fail_execution(
                        &turn_id,
                        runtime.generation(),
                        "provider_error",
                        &sanitize_message(&error.to_string()),
                    );
                    return Err(crate::error::with_code(error, Code::SessionUnavailable));
                }
            }
            AgentRuntime::Acp {
                control,
                session_id: provider_session_id,
                turn: acp_turn,
                ..
            } => {
                let worker = AcpPrompt {
                    store: Arc::clone(&self.store),
                    control: Arc::clone(control),
                    provider_session_id: provider_session_id.clone(),
                    session_id: session.id.clone(),
                    turn_id: turn_id.clone(),
                    generation: runtime.generation(),
                    turn: Arc::clone(acp_turn),
                    submission_changed: Arc::clone(&self.submission_changed),
                    prompt: prompt.to_owned(),
                };
                std::thread::Builder::new()
                    .name("dlgt-acp-session-prompt".to_owned())
                    .spawn(move || worker.run())
                    .context("failed to start ACP prompt worker")?;
            }
        }
        let confirmed = synchronously_confirmed
            || (!window_spent
                && self
                    .wait_for_submission_confirmation(&turn_id, receipt_deadline)
                    .unwrap_or(false));
        let submission = if confirmed { "confirmed" } else { "pending" };
        let public_session = self
            .resolve_session(&session.id)
            .and_then(|current| self.public_session(&current))
            .unwrap_or(fallback_public_session);
        let mut result = json!({
            "session": public_session,
            "execution_seq": turn.execution_seq,
            "cursor": acceptance_cursor,
            "submission": submission,
        });
        if submission == "pending" {
            result["hint"] =
                json!("provider confirmation has not arrived; do not resend with a new request_id");
            result["action"] = json!(format!("dlgt fetch {} --wait 25s", session.id));
        }
        if let Some(correlation_id) = params.get("correlation_id").and_then(Value::as_str)
            && !correlation_id.is_empty()
        {
            result["correlation_id"] = json!(correlation_id);
        }
        Ok(result)
    }

    /// Add a message to the execution that is already running. Never creates
    /// an execution, never queues work for later, and never interrupts.
    pub(crate) fn steer_turn(&self, params: &Value) -> Result<Value> {
        let (session, runtime) = self.live_session(params_string(params, "session")?)?;
        let text = params_string(params, "prompt")?;
        if text.is_empty() {
            fail!(InvalidArgument, "prompt must not be empty");
        }
        match session.state {
            SessionState::Busy => {}
            SessionState::Blocked => fail!(SessionBlocked, "session blocked on input"),
            SessionState::Idle => fail!(
                NoActiveExecution,
                "Session {} has no running execution to steer; send the prompt without --steer",
                session.id
            ),
            other => fail!(
                SessionUnavailable,
                "session is unavailable in state {}",
                other.public_name()
            ),
        }
        if matches!(runtime.as_ref(), AgentRuntime::Acp { .. }) {
            return Err(ActionHint {
                message: "this harness cannot steer a running turn".to_owned(),
                action: format!(
                    "dlgt send {} --steer --interrupt --request-id <ID> -- <PROMPT>",
                    session.id
                ),
            }
            .into());
        }
        let turn = session
            .active_turn_id
            .as_deref()
            .and_then(|id| self.lock_store().ok()?.get_turn(id))
            .with_context(|| format!("Session {} has no running execution to steer", session.id))
            .code(Code::NoActiveExecution)?;
        let runtime_generation = runtime.generation();
        let attempt_id = Uuid::new_v4().to_string();
        let delivery = SteerDelivery {
            session: &session,
            turn: &turn,
            runtime_generation,
            attempt_id: &attempt_id,
            text,
        };
        let cursor = match runtime.as_ref() {
            AgentRuntime::Codex {
                control, thread_id, ..
            } => self.steer_codex(&delivery, control, thread_id)?,
            AgentRuntime::Claude {
                process,
                turns: turn_state,
                ..
            } => self.steer_claude(&delivery, process, turn_state)?,
            AgentRuntime::Acp { .. } => unreachable!("ACP steering returned UNSUPPORTED above"),
        };
        let current = self.resolve_session(&session.id)?;
        Ok(json!({
            "session": self.public_session(&current)?,
            "execution_seq": turn.execution_seq,
            "steer": "accepted",
            "cursor": cursor,
        }))
    }

    pub(crate) fn steer_interrupt(&self, params: &Value) -> Result<Value> {
        let (session, _) = self.live_session(params_string(params, "session")?)?;
        if session.state == SessionState::Idle {
            fail!(
                NoActiveExecution,
                "Session {} has no running execution to interrupt",
                session.id
            );
        }
        if !matches!(
            session.state,
            SessionState::Busy | SessionState::Blocked | SessionState::Quiescing
        ) {
            fail!(
                SessionUnavailable,
                "session is unavailable in state {}",
                session.state.public_name()
            );
        }
        let old_turn = session
            .active_turn_id
            .as_deref()
            .and_then(|id| self.lock_store().ok()?.get_turn(id))
            .context("Session has no active execution to interrupt")
            .code(Code::NoActiveExecution)?;
        let canceled = self.cancel_session(&json!({
            "session":session.id,
            "timeout_ms":30_000,
        }))?;
        if canceled.get("canceled").and_then(Value::as_bool) != Some(true) {
            fail!(
                NoActiveExecution,
                "execution {} ended before it could be interrupted",
                old_turn.execution_seq
            );
        }
        let mut result = self.submit_turn(params)?;
        result["canceled_execution_seq"] = json!(old_turn.execution_seq);
        result["steer"] = json!("interrupted");
        Ok(result)
    }

    fn steer_codex(
        &self,
        delivery: &SteerDelivery<'_>,
        control: &CodexConnection,
        thread_id: &str,
    ) -> Result<String> {
        let provider_turn_id = delivery
            .turn
            .provider_turn_id
            .as_deref()
            .with_context(|| {
                format!(
                    "session is unavailable: Codex has not acknowledged execution {} yet",
                    delivery.turn.execution_seq
                )
            })
            .code(Code::SessionUnavailable)?;
        let cursor = {
            let store = self.lock_store()?;
            if !store.execution_is_current(
                &delivery.session.id,
                delivery.runtime_generation,
                &delivery.turn.id,
                delivery.turn.execution_seq,
            ) {
                fail!(
                    NoActiveExecution,
                    "execution on Session {} ended before steer delivery",
                    delivery.session.id
                );
            }
            let cursor = Self::acceptance_cursor(&store, &delivery.session.id)?;
            if !store.begin_steer_attempt(
                &delivery.session.id,
                delivery.runtime_generation,
                &delivery.turn.id,
                delivery.turn.execution_seq,
                delivery.attempt_id,
                delivery.text,
            ) {
                fail!(
                    NoActiveExecution,
                    "execution on Session {} ended before steer delivery",
                    delivery.session.id
                );
            }
            cursor
        };
        let delivered = control.steer_turn(thread_id, provider_turn_id, delivery.text);
        self.lock_store()?.finish_steer_attempt(
            &delivery.session.id,
            delivery.runtime_generation,
            delivery.attempt_id,
            delivery.text,
            delivered.is_ok(),
        );
        delivered.code(Code::SessionUnavailable)?;
        Ok(cursor)
    }

    fn steer_claude(
        &self,
        delivery: &SteerDelivery<'_>,
        process: &ClaudeProcess,
        turn_state: &Arc<Mutex<ClaudeTurns>>,
    ) -> Result<String> {
        let mut turns = turn_state
            .lock()
            .map_err(|_| anyhow!("Claude turn lock poisoned"))?;
        let store = self.lock_store()?;
        if !store.execution_is_current(
            &delivery.session.id,
            delivery.runtime_generation,
            &delivery.turn.id,
            delivery.turn.execution_seq,
        ) {
            fail!(
                NoActiveExecution,
                "execution on Session {} ended before steer delivery",
                delivery.session.id
            );
        }
        let cursor = Self::acceptance_cursor(&store, &delivery.session.id)?;
        if !store.begin_steer_attempt(
            &delivery.session.id,
            delivery.runtime_generation,
            &delivery.turn.id,
            delivery.turn.execution_seq,
            delivery.attempt_id,
            delivery.text,
        ) {
            fail!(
                NoActiveExecution,
                "execution on Session {} ended before steer delivery",
                delivery.session.id
            );
        }
        turns.add_steer(delivery.attempt_id, delivery.text);
        drop(store);
        drop(turns);
        if let Err(error) = process.send_user(delivery.attempt_id, delivery.text) {
            let mut turns = turn_state
                .lock()
                .map_err(|_| anyhow!("Claude turn lock poisoned"))?;
            self.lock_store()?.finish_steer_attempt(
                &delivery.session.id,
                delivery.runtime_generation,
                delivery.attempt_id,
                delivery.text,
                false,
            );
            turns.discard_without_record(delivery.attempt_id);
            return Err(crate::error::with_code(error, Code::SessionUnavailable));
        }
        Ok(cursor)
    }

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

    fn wait_for_submission_confirmation(&self, turn_id: &str, deadline: Instant) -> Result<bool> {
        let mut store = self.lock_store()?;
        loop {
            let turn = store
                .get_turn(turn_id)
                .context("accepted turn disappeared before provider confirmation")?;
            if turn.started_at_ms.is_some() {
                return Ok(true);
            }
            if turn.state.is_terminal() {
                return Ok(false);
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(false);
            }
            let (next, timeout) = self
                .submission_changed
                .wait_timeout(store, deadline.saturating_duration_since(now))
                .map_err(|_| anyhow!("session store lock poisoned"))?;
            store = next;
            if timeout.timed_out() {
                return Ok(store
                    .get_turn(turn_id)
                    .is_some_and(|turn| turn.started_at_ms.is_some()));
            }
        }
    }

    pub(crate) fn read_session(&self, params: &Value) -> Result<Value> {
        let session = self.resolve_session(params_string(params, "session")?)?;
        let store = self.lock_store()?;
        let latest = store.latest_turn(&session.id);
        // A running execution must not hide the answer to the previous one.
        let result = store.latest_terminal_turn(&session.id);
        let launch_failure = (session.state == SessionState::Failed)
            .then(|| store.launch_failure(&session.id))
            .flatten();
        let requests = store
            .session_uid(&session.id)
            .map(|uid| store.pending_requests(&uid))
            .unwrap_or_default();
        let public = public_session_locked(&store, &session);
        drop(store);
        let mut value = json!({
            "session": public,
            "requests": requests
                .iter()
                .take(PUBLISHED_REQUEST_LIMIT)
                .map(crate::requests::RequestRecord::public)
                .collect::<Vec<_>>(),
            "result": result.as_ref().map(public_result),
            "execution_seq": latest.as_ref().map(|turn| turn.execution_seq),
        });
        if provider_id_from_session(&session).is_some() {
            value["resume_command"] = json!(resume_command(&session));
        }
        if let Some(launch_failure) = launch_failure {
            value["launch_failure"] = launch_failure;
        }
        Ok(value)
    }

    pub(crate) fn cancel_session(&self, params: &Value) -> Result<Value> {
        let session = self.resolve_session(params_string(params, "session")?)?;
        let Some(turn_id) = session.active_turn_id.clone() else {
            return Ok(json!({
                "session_id": session.id,
                "canceled": false,
                "reason": "NO_ACTIVE_WORK",
            }));
        };
        let captured = self.resolve_turn(&turn_id)?;
        let timeout_ms = params
            .get("timeout_ms")
            .and_then(Value::as_u64)
            .unwrap_or(30_000);
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        if captured.state.is_active()
            && let Err(error) = self.interrupt_turn(&session, &turn_id)
            && !self.resolve_turn(&turn_id)?.state.is_terminal()
        {
            return Err(error);
        }
        loop {
            let current = self.resolve_session(&session.id)?;
            let (turn, settled) = {
                let store = self.lock_store()?;
                (
                    store.get_turn(&turn_id).context(
                        "captured execution disappeared while cancellation was in progress",
                    )?,
                    store.cancel_execution_complete(&turn_id),
                )
            };
            if settled {
                return Ok(json!({
                    "session": self.public_session(&current)?,
                    "canceled": turn.state == TurnState::Canceled,
                    "result": public_result(&turn),
                }));
            }
            if Instant::now() >= deadline {
                fail!(
                    CancelTimeout,
                    "cancellation continues for execution {turn_id}"
                );
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Record the cancel intent, close pending Requests, and ask the provider
    /// to interrupt. The Session returns to idle only when the provider
    /// reports the interrupted turn's result.
    fn interrupt_turn(&self, session: &SessionRecord, turn_id: &str) -> Result<()> {
        let runtime = self.runtime(&session.id)?;
        let turn = self.resolve_turn(turn_id)?;
        let runtime_generation = runtime.generation();
        match runtime.as_ref() {
            AgentRuntime::Codex {
                control, thread_id, ..
            } => self.interrupt_codex_turn(
                session,
                turn_id,
                &turn,
                Arc::clone(control),
                thread_id.clone(),
                runtime_generation,
            ),
            AgentRuntime::Claude { process, turns, .. } => self.interrupt_claude_turn(
                session,
                turn_id,
                &turn,
                Arc::clone(process),
                Arc::clone(turns),
                runtime_generation,
            ),
            AgentRuntime::Acp {
                control,
                session_id: provider_session_id,
                ..
            } => self.interrupt_acp_turn(
                session,
                turn_id,
                &turn,
                control,
                provider_session_id,
                runtime_generation,
            ),
        }
    }

    fn interrupt_codex_turn(
        &self,
        session: &SessionRecord,
        turn_id: &str,
        turn: &TurnRecord,
        control: Arc<CodexConnection>,
        thread_id: String,
        runtime_generation: u64,
    ) -> Result<()> {
        {
            let mut store = self.lock_store()?;
            if turn.state == TurnState::Canceled && session.state == SessionState::Quiescing {
                return Ok(());
            }
            if !store.execution_can_cancel(
                &session.id,
                runtime_generation,
                turn_id,
                turn.execution_seq,
            ) || !store.cancel_turn_with_controls(turn_id, runtime_generation, 1)?
            {
                fail!(
                    NoActiveExecution,
                    "turn is already terminal or no longer active"
                );
            }
        }
        let store = Arc::clone(&self.store);
        let session_id = session.id.clone();
        let turn_id = turn_id.to_owned();
        std::thread::Builder::new()
            .name("dlgt-codex-cancel".to_owned())
            .spawn(move || {
                loop {
                    let current = store.lock().ok().and_then(|store| {
                        let session = store.get_session(&session_id)?;
                        let turn = store.get_turn(&turn_id)?;
                        Some((
                            session,
                            turn,
                            store.runtime_generation_is_current(&session_id, runtime_generation),
                        ))
                    });
                    let Some((session, turn, owns_generation)) = current else {
                        return;
                    };
                    if session.state != SessionState::Quiescing
                        || session.active_turn_id.as_deref() != Some(turn_id.as_str())
                        || !owns_generation
                    {
                        return;
                    }
                    if let Some(provider_turn_id) = turn.provider_turn_id {
                        if let Err(error) = control.interrupt_turn(&thread_id, &provider_turn_id) {
                            fail_cancelled_turn(
                                &store,
                                &session_id,
                                &turn_id,
                                runtime_generation,
                                &error.to_string(),
                            );
                            control.force_stop();
                            return;
                        }
                        if let Ok(store) = store.lock()
                            && store.finish_cancel_control(&turn_id)
                        {
                            let _ = store.settle_canceled_turn(&turn_id, Some(&provider_turn_id));
                        }
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(25));
                }
            })
            .context("failed to start Codex cancellation worker")?;
        Ok(())
    }

    fn interrupt_claude_turn(
        &self,
        session: &SessionRecord,
        turn_id: &str,
        turn: &TurnRecord,
        process: Arc<ClaudeProcess>,
        turns: Arc<Mutex<ClaudeTurns>>,
        runtime_generation: u64,
    ) -> Result<()> {
        // The unread snapshot and the cancel record are one step under the
        // turns-then-store locks, so a steer is either in the snapshot or
        // refused because the execution is already canceling.
        let unread = {
            let turn_state = turns
                .lock()
                .map_err(|_| anyhow!("Claude turn lock poisoned"))?;
            let unread = turn_state.unread();
            test_pause("DLGT_TEST_PAUSE_AFTER_CANCEL_SNAPSHOT_MS");
            let mut store = self.lock_store()?;
            if turn.state == TurnState::Canceled && session.state == SessionState::Quiescing {
                return Ok(());
            }
            if !store.execution_can_cancel(
                &session.id,
                runtime_generation,
                turn_id,
                turn.execution_seq,
            ) || !store.cancel_turn_with_controls(
                turn_id,
                runtime_generation,
                unread.len() + 1,
            )? {
                fail!(
                    NoActiveExecution,
                    "turn is already terminal or no longer active"
                );
            }
            unread
        };
        let store = Arc::clone(&self.store);
        let session_id = session.id.clone();
        let turn_id = turn_id.to_owned();
        std::thread::Builder::new()
            .name("dlgt-claude-cancel".to_owned())
            .spawn(move || {
                for message in unread {
                    if !cancel_target_is_current(&store, &session_id, &turn_id, runtime_generation)
                    {
                        return;
                    }
                    let request = json!({
                        "subtype": "cancel_async_message",
                        "message_uuid": message.uuid,
                    });
                    let response = process.control(&request, CLAUDE_CONTROL_TIMEOUT);
                    let Ok(response) = response else {
                        fail_cancelled_turn(
                            &store,
                            &session_id,
                            &turn_id,
                            runtime_generation,
                            "Claude rejected or timed out a cancel control",
                        );
                        process.force_stop();
                        return;
                    };
                    if response.get("cancelled").and_then(Value::as_bool) == Some(true)
                        && let (Ok(mut turns), Ok(store)) = (turns.lock(), store.lock())
                    {
                        turns.discard(&store, &session_id, runtime_generation, &message.uuid);
                    }
                    if let Ok(store) = store.lock() {
                        store.finish_cancel_control(&turn_id);
                    }
                }
                if !cancel_target_is_current(&store, &session_id, &turn_id, runtime_generation) {
                    return;
                }
                if process
                    .control(&json!({"subtype": "interrupt"}), CLAUDE_CONTROL_TIMEOUT)
                    .is_err()
                {
                    fail_cancelled_turn(
                        &store,
                        &session_id,
                        &turn_id,
                        runtime_generation,
                        "Claude rejected or timed out the interrupt control",
                    );
                    process.force_stop();
                    return;
                }
                if let Ok(store) = store.lock() {
                    store.finish_cancel_control(&turn_id);
                }
                if cancel_target_is_current(&store, &session_id, &turn_id, runtime_generation)
                    && let (Ok(mut turns), Ok(store)) = (turns.lock(), store.lock())
                {
                    let _ = turns.settle(&store, &session_id);
                }
            })
            .context("failed to start Claude cancellation worker")?;
        Ok(())
    }

    fn interrupt_acp_turn(
        &self,
        session: &SessionRecord,
        turn_id: &str,
        turn: &TurnRecord,
        control: &AcpConnection,
        provider_session_id: &str,
        runtime_generation: u64,
    ) -> Result<()> {
        let permissions = {
            let mut store = self.lock_store()?;
            if turn.state == TurnState::Canceled && session.state == SessionState::Quiescing {
                return Ok(());
            }
            let uid = store
                .session_uid(&session.id)
                .context("ACP Session identity is unavailable")?;
            let permissions = store
                .pending_requests(&uid)
                .into_iter()
                .filter(|request| {
                    matches!(
                        &request.draft.provider,
                        ProviderRequest::AcpPermission { .. }
                    )
                })
                .collect::<Vec<_>>();
            if !store.execution_can_cancel(
                &session.id,
                runtime_generation,
                turn_id,
                turn.execution_seq,
            ) || !store.cancel_turn_with_controls(
                turn_id,
                runtime_generation,
                permissions.len() + 1,
            )? {
                fail!(
                    NoActiveExecution,
                    "turn is already terminal or no longer active"
                );
            }
            permissions
        };

        for permission in permissions {
            if let Err(error) = control.respond_server_request(
                &permission.draft.provider_key,
                &json!({"outcome":{"outcome":"cancelled"}}),
            ) {
                fail_cancelled_turn(
                    &self.store,
                    &session.id,
                    turn_id,
                    runtime_generation,
                    &error.to_string(),
                );
                control.force_stop();
                return Err(crate::error::with_code(error, Code::SessionUnavailable));
            }
            if let Ok(store) = self.store.lock() {
                store.finish_cancel_control(turn_id);
            }
        }

        if let Err(error) = control.cancel_prompt(provider_session_id) {
            fail_cancelled_turn(
                &self.store,
                &session.id,
                turn_id,
                runtime_generation,
                &error.to_string(),
            );
            control.force_stop();
            return Err(crate::error::with_code(error, Code::SessionUnavailable));
        }
        if let Ok(store) = self.store.lock() {
            store.finish_cancel_control(turn_id);
        }
        Ok(())
    }

    pub(crate) fn list_models(&self, params: &Value) -> Result<Value> {
        match params_string(params, "harness")? {
            "claude" => Ok(crate::claude_models::list_models()),
            "codex" => {
                let environment = match params.get("environment") {
                    None | Some(Value::Null) => None,
                    Some(_) => {
                        let mut env = launch_environment(params)?;
                        let home_setting = home_param(params, &Agent::Codex, None)?;
                        let cwd = params
                            .get("cwd")
                            .and_then(Value::as_str)
                            .map_or_else(std::env::current_dir, |value| Ok(PathBuf::from(value)))?;
                        let _ = apply_home_to_environment(
                            home_setting.as_ref(),
                            Agent::Codex.home_env(),
                            &mut env,
                            &cwd,
                        )?;
                        Some(env)
                    }
                };
                let connection = CodexConnection::connect(
                    Arc::new(|_| true),
                    environment.as_ref(),
                    None,
                    &codex_discovery_args(),
                    Duration::from_mins(1),
                    &self.reaper,
                )
                .code(Code::LaunchFailed)?;
                let response = connection
                    .list_models(
                        params
                            .get("include_hidden")
                            .and_then(Value::as_bool)
                            .unwrap_or(false),
                    )
                    .code(Code::LaunchFailed)?;
                let models = response
                    .get("data")
                    .or_else(|| response.get("models"))
                    .cloned()
                    .unwrap_or(response);
                Ok(
                    json!({"harness":"codex","source":"app-server","discovery":"complete","models":models}),
                )
            }
            other => {
                let agent = Agent::parse(other)?;
                let spec = harness_spec_param(&agent, params)?
                    .with_context(|| format!("unsupported harness {other:?}"))
                    .code(Code::InvalidArgument)?;
                self.list_acp_models(other, &spec, params)
            }
        }
    }

    /// ACP lists models only inside a session, so discovery opens one in the
    /// invoking directory, reads its choices, and ends the agent unprompted.
    fn list_acp_models(&self, harness: &str, spec: &HarnessSpec, params: &Value) -> Result<Value> {
        let cwd = params
            .get("cwd")
            .and_then(Value::as_str)
            .map_or_else(std::env::current_dir, |value| Ok(PathBuf::from(value)))?;
        let environment = launch_environment(params)?;
        let timeout = Duration::from_mins(1);
        let (control, initialized) = AcpConnection::connect(
            &spec.command,
            &cwd,
            &environment,
            timeout,
            &(Arc::new(|message: Value| message.get("id").is_none()) as acp::NotificationHandler),
            &self.reaper,
        )
        .context("launch failed: ACP initialize")
        .code(Code::LaunchFailed)?;
        let session = match control.request(
            "session/new",
            &json!({"cwd":cwd.to_string_lossy(),"mcpServers":[]}),
            timeout,
        ) {
            Ok(session) => session,
            Err(error) => {
                let Some(required) = error
                    .downcast_ref::<acp::AcpRpcError>()
                    .and_then(|rpc| acp::auth_required(rpc, harness, &initialized))
                else {
                    return Err(crate::error::with_code(
                        error.context("launch failed: ACP session/new"),
                        Code::LaunchFailed,
                    ));
                };
                let mut failure = json!({
                    "code": Code::AuthRequired.as_str(),
                    "message": required.to_string(),
                    "auth_methods": required
                        .downcast_ref::<acp::AcpAuthRequired>()
                        .map(|auth| auth.auth_methods.clone())
                        .unwrap_or_default(),
                });
                if let Some(login) = &spec.login {
                    failure["action"] = json!(login);
                }
                return Ok(json!({
                    "harness": harness,
                    "source": "acp",
                    "discovery": "unavailable",
                    "models": [],
                    "error": failure,
                }));
            }
        };
        if acp::session_capability(&initialized, "close")
            && let Some(session_id) = session.get("sessionId").and_then(Value::as_str)
        {
            let _ = control.close_session(session_id);
        }
        control.stop();
        Ok(json!({
            "harness": harness,
            "source": "acp",
            "discovery": "complete",
            "models": acp::session_models(&session),
        }))
    }
}

/// Move a Session and its runtime to a new public ID.
/// Move a Session and its runtime from `from` to `to`, provided the runtime
/// of `generation` still owns it: a late rotation from a replaced process
/// must not rename its replacement.
fn promote_session(
    store: &Mutex<Store>,
    sessions: &SessionMap,
    from: &str,
    to: &str,
    runtime_session_id: &RwLock<String>,
    generation: u64,
) -> Result<()> {
    let mut runtime_id = runtime_session_id
        .write()
        .map_err(|_| anyhow!("runtime session ID lock poisoned"))?;
    if from == to {
        to.clone_into(&mut runtime_id);
        return Ok(());
    }
    if sessions
        .read()
        .map_err(|_| anyhow!("session map lock poisoned"))?
        .contains_key(to)
    {
        bail!("active runtime already exists for Session {to}");
    }
    let store = store
        .lock()
        .map_err(|_| anyhow!("session store lock poisoned"))?;
    let mut sessions = sessions
        .write()
        .map_err(|_| anyhow!("session map lock poisoned"))?;
    let owned = store.runtime_generation(from) == Some(generation)
        && sessions
            .get(from)
            .is_none_or(|runtime| runtime.generation() == generation);
    if !owned {
        bail!("Session {from} was replaced before its provider ID rotated");
    }
    store.rekey_session(from, to)?;
    if let Some(runtime) = sessions.remove(from)
        && sessions.insert(to.to_owned(), runtime).is_some()
    {
        bail!("active runtime already exists for Session {to}");
    }
    to.clone_into(&mut runtime_id);
    Ok(())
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

fn auth_env_notice(names: &[String]) -> String {
    format!(
        "The Harness received credential-related environment variables: {}",
        names.join(", ")
    )
}

fn valid_provider_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || "-_.".contains(ch))
}

fn acp_launch_error(
    error: anyhow::Error,
    harness: &str,
    initialized: &Value,
    control: &AcpConnection,
) -> LaunchError {
    let mapped = error
        .downcast_ref::<acp::AcpRpcError>()
        .and_then(|rpc| acp::auth_required(rpc, harness, initialized))
        .unwrap_or_else(|| crate::error::with_code(error, Code::LaunchFailed));
    LaunchError {
        error: mapped,
        detail: Some(control.stderr_tail()),
    }
}

/// What a launch asks the agent to select, each through its config option.
struct AcpSelection<'a> {
    model: Option<&'a str>,
    effort: Option<&'a str>,
    /// The agent's `mode` value for the Session's approvals mode.
    mode: Option<&'a str>,
}

/// Apply the launch selection to a new or resumed ACP session and return the
/// model the agent then reports.
fn apply_acp_launch_options(
    control: &AcpConnection,
    session_id: &str,
    session_response: &Value,
    selection: &AcpSelection<'_>,
) -> Result<Option<String>> {
    let mut configuration = session_response.clone();
    if let Some(model) = selection.model {
        if acp::config_option(&configuration, "model").is_some() {
            set_acp_config_option(control, session_id, &mut configuration, "model", model)?;
        } else if !acp::session_models(&configuration).is_empty() {
            control
                .request(
                    "session/set_model",
                    &json!({"sessionId":session_id,"modelId":model}),
                    acp::REQUEST_TIMEOUT,
                )
                .map_err(|error| crate::error::with_code(error, Code::LaunchFailed))?;
            configuration["models"]["currentModelId"] = json!(model);
        } else {
            fail!(Unsupported, "ACP agent does not expose model selection");
        }
    }
    if let Some(effort) = selection.effort {
        if acp::config_option(&configuration, "thought_level").is_none() {
            fail!(
                Unsupported,
                "ACP agent does not expose a thought_level option for --effort"
            );
        }
        set_acp_config_option(
            control,
            session_id,
            &mut configuration,
            "thought_level",
            effort,
        )?;
    }
    if let Some(mode) = selection.mode {
        if acp::config_option(&configuration, "mode").is_none() {
            fail!(
                LaunchFailed,
                "launch failed: ACP agent does not expose a mode option for --approvals"
            );
        }
        set_acp_config_option(control, session_id, &mut configuration, "mode", mode)?;
    }
    Ok(acp::config_option(&configuration, "model")
        .and_then(|option| option.get("currentValue"))
        .and_then(Value::as_str)
        .or_else(|| {
            configuration
                .pointer("/models/currentModelId")
                .and_then(Value::as_str)
        })
        .or(selection.model)
        .map(str::to_owned))
}

/// Set the config option of `category`, which the caller found, and keep the
/// option list the agent answers with.
fn set_acp_config_option(
    control: &AcpConnection,
    session_id: &str,
    configuration: &mut Value,
    category: &str,
    value: &str,
) -> Result<()> {
    let config_id = acp::config_option(configuration, category)
        .and_then(|option| option.get("id"))
        .and_then(Value::as_str)
        .with_context(|| format!("launch failed: ACP {category} config option has no id"))
        .code(Code::LaunchFailed)?;
    let response = control
        .request(
            "session/set_config_option",
            &json!({"sessionId":session_id,"configId":config_id,"value":value}),
            acp::REQUEST_TIMEOUT,
        )
        .with_context(|| format!("launch failed: ACP agent rejected {category} {value:?}"))
        .code(Code::LaunchFailed)?;
    if let Some(options) = response.get("configOptions") {
        configuration["configOptions"] = options.clone();
    }
    Ok(())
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

/// An ACP Harness takes an approvals mode only through its mapping to the
/// agent's `mode` option, and only the modes that mapping names.
fn check_acp_approvals(
    harness: &str,
    spec: &HarnessSpec,
    requested: Option<ApprovalsMode>,
) -> Result<()> {
    if spec.approvals.is_empty() {
        if requested.is_some() {
            fail!(
                Unsupported,
                "Harness {harness:?} has no approvals mapping and does not support --approvals"
            );
        }
        return Ok(());
    }
    let mode = requested.unwrap_or(ApprovalsMode::Auto);
    if !spec.approvals.contains_key(&mode) {
        fail!(
            Unsupported,
            "Harness {harness:?} has no approvals mapping for {:?}",
            mode.as_str()
        );
    }
    Ok(())
}

/// The provider's own command for opening the Session's conversation by
/// hand, when the Harness has one.
fn resume_command(session: &SessionRecord) -> Option<String> {
    let provider_id = provider_id_from_session(session)?;
    let agent = Agent::parse(&session.agent).ok()?;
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

fn handle_acp_update(
    store: &Mutex<Store>,
    session_id: &str,
    generation: u64,
    turn: &Mutex<AcpTurnState>,
    message: &Value,
) -> bool {
    let update = message.pointer("/params/update").unwrap_or(&Value::Null);
    let kind = update
        .get("sessionUpdate")
        .and_then(Value::as_str)
        .unwrap_or("");
    let Ok(mut turn) = turn.lock() else {
        return false;
    };
    let Some(turn_id) = turn.turn_id.clone() else {
        return true;
    };
    let Ok(store) = store.lock() else {
        return false;
    };
    if !store.runtime_generation_is_current(session_id, generation) {
        return true;
    }
    store.touch_provider(session_id);
    if acp::update_confirms_prompt(kind) {
        store.mark_turn_started(&turn_id, None);
    }
    let tool_title = |turn: &AcpTurnState| {
        update
            .get("title")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| {
                let id = update.get("toolCallId").and_then(Value::as_str)?;
                turn.tool_titles.get(id).cloned()
            })
            .or_else(|| {
                update
                    .get("kind")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "tool".to_owned())
    };
    let body = match kind {
        "agent_message_chunk" => {
            let text = update
                .pointer("/content/text")
                .and_then(Value::as_str)
                .unwrap_or_default();
            turn.chunk(text);
            None
        }
        "tool_call" => {
            let tool = tool_title(&turn);
            if let Some(id) = update.get("toolCallId").and_then(Value::as_str) {
                turn.tool_titles.insert(id.to_owned(), tool.clone());
            }
            let summary = update
                .get("rawInput")
                .filter(|input| !input.is_null())
                .map_or_else(String::new, Value::to_string);
            Some(MessageBody::tool_call(&tool, &summary))
        }
        "tool_call_update" => {
            let status = update.get("status").and_then(Value::as_str).unwrap_or("");
            matches!(status, "completed" | "failed").then(|| {
                let summary = update
                    .get("content")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                    .filter_map(|block| block.pointer("/content/text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("\n");
                MessageBody::tool_result(&tool_title(&turn), status == "completed", &summary)
            })
        }
        "notice" => Some(MessageBody::notice(
            update
                .get("content")
                .and_then(Value::as_str)
                .or_else(|| update.get("text").and_then(Value::as_str))
                .unwrap_or_default(),
        )),
        _ => None,
    };
    if let Some(body) = body {
        // Chunks join until another message interrupts them.
        if let Some((seq, text)) = turn.flush_chunks() {
            store.append_execution_message(session_id, seq, MessageBody::assistant(&text));
        }
        store.append_execution_message(session_id, turn.execution_seq, body);
    }
    true
}

fn acp_permission_draft(id: &str, params: &Value, cwd: Option<String>) -> RequestDraft {
    let tool_call = params.get("toolCall").unwrap_or(&Value::Null);
    let text = |key: &str| tool_call.get(key).and_then(Value::as_str);
    RequestDraft {
        kind: RequestKind::Approval,
        provider_key: id.to_owned(),
        provider: ProviderRequest::AcpPermission {
            options: params.get("options").cloned().unwrap_or_else(|| json!([])),
        },
        tool: text("kind").or(text("title")).unwrap_or("tool").to_owned(),
        summary: text("title").unwrap_or("Approval required").to_owned(),
        input: tool_call.get("rawInput").cloned().unwrap_or(Value::Null),
        cwd,
        reason: None,
        text: None,
        choices: Vec::new(),
    }
}

/// Open an agent's permission or elicitation request as a Request, or refuse
/// it through `respond`. The reply write can stall for the ACP write timeout,
/// so `respond` runs only after the store and turn locks are released: a
/// stalled agent must not freeze every other Session.
fn handle_acp_request(
    store: &Mutex<Store>,
    session_id: &str,
    generation: u64,
    turn: &Mutex<AcpTurnState>,
    message: &Value,
    respond: impl FnOnce(&str, &Value),
) -> bool {
    let Some(id) = message.get("id") else {
        return false;
    };
    let id = id.to_string();
    let method = message.get("method").and_then(Value::as_str).unwrap_or("");
    let params = message.get("params").cloned().unwrap_or(Value::Null);
    let Ok(mut turn) = turn.lock() else {
        return false;
    };
    let Some(turn_id) = turn.turn_id.clone() else {
        return false;
    };
    let Ok(store) = store.lock() else {
        return false;
    };
    if !store.runtime_generation_is_current(session_id, generation) {
        return false;
    }
    store.mark_turn_started(&turn_id, None);
    store.touch_provider(session_id);
    if let Some((seq, text)) = turn.flush_chunks() {
        store.append_execution_message(session_id, seq, MessageBody::assistant(&text));
    }
    let session = store.get_session(session_id);
    let cwd = session.as_ref().map(|session| session.cwd.clone());
    let draft = match method {
        "session/request_permission" => acp_permission_draft(&id, &params, cwd),
        "elicitation/create" => {
            let form = params
                .get("mode")
                .and_then(|mode| mode.get("form").or(Some(mode)))
                .is_some_and(|mode| mode.as_str() == Some("form") || mode.get("schema").is_some());
            if !form {
                store.append_execution_message(
                    session_id,
                    turn.execution_seq,
                    MessageBody::notice("ACP URL-mode elicitation was declined"),
                );
                drop(store);
                drop(turn);
                respond(&id, &json!({"action":"decline"}));
                return true;
            }
            let schema = params
                .pointer("/mode/schema")
                .or_else(|| params.get("requestedSchema"))
                .cloned()
                .unwrap_or_else(|| json!({"type":"object"}));
            RequestDraft {
                kind: RequestKind::Question,
                provider_key: id.clone(),
                provider: ProviderRequest::AcpElicitation { schema },
                tool: "elicitation".to_owned(),
                summary: params
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("Additional input requested")
                    .to_owned(),
                input: params.clone(),
                cwd,
                reason: None,
                text: params
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::to_owned),
                choices: Vec::new(),
            }
        }
        _ => return false,
    };
    if store.open_request(session_id, draft).is_none() {
        drop(store);
        drop(turn);
        let canceled = if method == "session/request_permission" {
            json!({"outcome":{"outcome":"cancelled"}})
        } else {
            json!({"action":"decline"})
        };
        respond(&id, &canceled);
    }
    true
}

fn usage_to_snake(value: &Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(
            object
                .iter()
                .map(|(key, value)| (camel_to_snake(key), usage_to_snake(value)))
                .collect(),
        ),
        Value::Array(array) => Value::Array(array.iter().map(usage_to_snake).collect()),
        _ => value.clone(),
    }
}

fn camel_to_snake(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    for character in value.chars() {
        if character.is_ascii_uppercase() {
            output.push('_');
            output.push(character.to_ascii_lowercase());
        } else {
            output.push(character);
        }
    }
    output
}

fn startup_timeout(params: &Value) -> Duration {
    Duration::from_millis(
        params
            .get("startup_timeout_ms")
            .and_then(Value::as_u64)
            .unwrap_or(60_000)
            .min(300_000),
    )
}

fn sanitize_message(message: &str) -> String {
    message.chars().take(4_096).collect()
}

/// Record that a Session's provider process is gone. An exit nobody asked
/// for fails the Session and whatever it was executing.
fn record_session_exit(
    store: &Mutex<Store>,
    sessions: &SessionMap,
    session_id: &str,
    runtime_generation: u64,
    reason: &str,
    detail: Option<&str>,
) {
    if let Ok(store) = store.lock() {
        // An exit is a crash only while this generation still expected to
        // run; stop and restart own the exits they cause.
        let crashed = store.lifecycle(session_id).is_some_and(|lifecycle| {
            lifecycle.generation() == runtime_generation
                && matches!(
                    lifecycle.phase(),
                    Phase::Starting { .. } | Phase::Idle | Phase::Active(_)
                )
        });
        if crashed {
            let detail = detail.filter(|detail| !detail.is_empty());
            store.append_message(
                session_id,
                MessageBody::notice(&detail.map_or_else(
                    || reason.to_owned(),
                    |detail| format!("{reason}; stderr: {detail}"),
                )),
            );
        }
        store.exited(session_id, runtime_generation, reason);
    }
    if let Ok(mut sessions) = sessions.write()
        && sessions
            .get(session_id)
            .is_some_and(|runtime| runtime.generation() == runtime_generation)
    {
        sessions.remove(session_id);
    }
}

fn cancel_target_is_current(
    store: &Arc<Mutex<Store>>,
    session_id: &str,
    turn_id: &str,
    runtime_generation: u64,
) -> bool {
    store.lock().is_ok_and(|store| {
        store.runtime_generation_is_current(session_id, runtime_generation)
            && store.get_session(session_id).is_some_and(|session| {
                session.state == SessionState::Quiescing
                    && session.active_turn_id.as_deref() == Some(turn_id)
            })
    })
}

fn fail_cancelled_turn(
    store: &Arc<Mutex<Store>>,
    session_id: &str,
    turn_id: &str,
    runtime_generation: u64,
    message: &str,
) {
    let _ = session_id;
    if let Ok(store) = store.lock() {
        store.fail_execution(
            turn_id,
            runtime_generation,
            "cancel_failed",
            &sanitize_message(message),
        );
    }
}

fn spawn_claude_cancel_control(
    store: Arc<Mutex<Store>>,
    turns: Arc<Mutex<ClaudeTurns>>,
    process: Arc<ClaudeProcess>,
    session_id: String,
    turn_id: String,
    runtime_generation: u64,
) {
    let _ = std::thread::Builder::new()
        .name("dlgt-claude-late-cancel".to_owned())
        .spawn(move || {
            if !cancel_target_is_current(&store, &session_id, &turn_id, runtime_generation) {
                if let Ok(store) = store.lock() {
                    store.finish_cancel_control(&turn_id);
                }
                return;
            }
            if let Err(error) =
                process.control(&json!({"subtype": "interrupt"}), CLAUDE_CONTROL_TIMEOUT)
            {
                fail_cancelled_turn(
                    &store,
                    &session_id,
                    &turn_id,
                    runtime_generation,
                    &error.to_string(),
                );
                process.force_stop();
                return;
            }
            if let Ok(store) = store.lock() {
                store.finish_cancel_control(&turn_id);
            }
            if cancel_target_is_current(&store, &session_id, &turn_id, runtime_generation)
                && let (Ok(mut turns), Ok(store)) = (turns.lock(), store.lock())
            {
                let _ = turns.settle(&store, &session_id);
            }
        });
}

/// One `turn/start` request and the bookkeeping for its outcome, run off the
/// RPC thread so a slow acknowledgement cannot hold the submit receipt.
struct AcpPrompt {
    store: Arc<Mutex<Store>>,
    control: Arc<AcpConnection>,
    provider_session_id: String,
    session_id: String,
    turn_id: String,
    generation: u64,
    turn: Arc<Mutex<AcpTurnState>>,
    submission_changed: Arc<Condvar>,
    prompt: String,
}

impl AcpPrompt {
    fn run(self) {
        let response = self.control.prompt(&self.provider_session_id, &self.prompt);
        let (execution_seq, final_text, pending_chunks) = self
            .turn
            .lock()
            .map(|mut turn| turn.end())
            .unwrap_or_default();
        let Ok(store) = self.store.lock() else { return };
        if !store.runtime_generation_is_current(&self.session_id, self.generation) {
            return;
        }
        store.mark_turn_started(&self.turn_id, None);
        self.submission_changed.notify_all();
        if !pending_chunks.is_empty() {
            store.append_execution_message(
                &self.session_id,
                execution_seq,
                MessageBody::assistant(&pending_chunks),
            );
        }
        let final_message = (!final_text.is_empty()).then_some(final_text.as_str());
        match response {
            Ok(response) => {
                if let Some(usage) = response.get("usage") {
                    store.set_turn_usage(&self.turn_id, usage_to_snake(usage));
                }
                let stop_reason = response
                    .get("stopReason")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                let (state, error) = match stop_reason {
                    "end_turn" => (TurnState::Completed, None),
                    "cancelled" => (TurnState::Canceled, None),
                    "max_tokens" | "max_turn_requests" | "refusal" => (
                        TurnState::Failed,
                        Some(json!({"code":"PROVIDER_STOP","message":stop_reason})),
                    ),
                    _ => (
                        TurnState::Failed,
                        Some(json!({
                            "code":"PROVIDER_ERROR",
                            "message":format!("ACP returned unknown stopReason {stop_reason:?}"),
                        })),
                    ),
                };
                let _ = store.finish_provider_turn_if_matching(
                    &self.turn_id,
                    None,
                    state,
                    final_message,
                    final_message.is_some(),
                    error.as_ref(),
                );
            }
            Err(error) => {
                let error = json!({
                    "code":"PROVIDER_ERROR",
                    "message":sanitize_message(&error.to_string()),
                });
                let _ = store.finish_provider_turn_if_matching(
                    &self.turn_id,
                    None,
                    TurnState::Failed,
                    final_message,
                    final_message.is_some(),
                    Some(&error),
                );
            }
        }
        self.submission_changed.notify_all();
    }
}

/// One `turn/start` request and the bookkeeping for its outcome, run off the
/// RPC thread so a slow acknowledgement cannot hold the submit receipt.
struct CodexStart {
    store: Arc<Mutex<Store>>,
    control: Arc<CodexConnection>,
    thread_id: String,
    turn_id: String,
    generation: u64,
    prompt: String,
}

impl CodexStart {
    fn run(self) -> Result<()> {
        let binding_store = Arc::clone(&self.store);
        let binding_turn_id = self.turn_id.clone();
        let started = self
            .control
            .start_turn(&self.thread_id, &self.prompt, move |provider_turn_id| {
                if let Ok(store) = binding_store.lock() {
                    store.mark_turn_started(&binding_turn_id, Some(provider_turn_id));
                }
            })
            .and_then(|turn| self.control.watch_turn(&self.thread_id, &turn))
            .code(Code::SessionUnavailable);
        let store = self
            .store
            .lock()
            .map_err(|_| anyhow!("session store lock poisoned"))?;
        match started {
            Ok(()) => Ok(()),
            Err(error) => {
                // A rejected start fails the execution it was for, also while
                // that execution is being canceled: no turn ID will come.
                if store.fail_execution(
                    &self.turn_id,
                    self.generation,
                    "provider_error",
                    &sanitize_message(&error.to_string()),
                ) {
                    drop(store);
                    self.control.force_stop();
                }
                Err(error)
            }
        }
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

fn busy_metrics(store: &Store, session: &SessionRecord) -> Option<BusyMetrics> {
    if session.state != SessionState::Busy {
        return None;
    }
    let now = now_ms();
    let age = |since: i64| u64::try_from(now.saturating_sub(since)).unwrap_or(0);
    // A turn is reserved before provider execution starts. Use that creation
    // timestamp rather than the provider's started_at timestamp so the
    // reported age cannot jump backwards while a provider binds.
    let busy_for_ms = session
        .active_turn_id
        .as_deref()
        .and_then(|turn_id| store.get_turn(turn_id))
        .map_or(0, |turn| age(turn.created_at_ms));
    Some(clamp_busy_metrics(
        busy_for_ms,
        store.last_provider_event_ms(&session.id).map(age),
    ))
}

/// Build the public snapshot from an already-held store guard. The store
/// mutex is not reentrant, so composite readers that take one cut under the
/// lock use this directly.
pub(crate) fn public_session_locked(store: &Store, session: &SessionRecord) -> Value {
    public_session_with_metrics(session, busy_metrics(store, session))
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
            "marker".to_owned(),
            json!(claude_session_marker(provider_id)),
        );
    }
    value
}

#[derive(Debug)]
pub(crate) struct SessionLaunchFailure {
    session_id: String,
    code: &'static str,
    message: String,
    hint: String,
    action: Option<String>,
    auth_methods: Option<Vec<String>>,
    detail: Option<String>,
}

impl SessionLaunchFailure {
    fn new(
        session_id: &str,
        agent: Option<Agent>,
        command: Option<String>,
        login: Option<String>,
        error: &anyhow::Error,
        detail: Option<String>,
    ) -> Self {
        // Without a terminal there is no startup screen for a human to
        // answer, so a provider that needs interaction to start is a failed
        // launch that names the command to run once by hand.
        let code = match crate::error::code_of(error) {
            Some(Code::AuthRequired) => "AUTH_REQUIRED",
            None | Some(Code::NotFound | Code::SessionUnavailable) => "LAUNCH_FAILED",
            Some(code) => code.as_str(),
        };
        let auth_methods = error
            .downcast_ref::<acp::AcpAuthRequired>()
            .map(|required| required.auth_methods.clone());
        let action = if code == "AUTH_REQUIRED" {
            login
        } else {
            command.or_else(|| agent.map(|agent| agent.as_str().to_owned()))
        };
        let hint = if code == "AUTH_REQUIRED" {
            "run the Harness login command and retry".to_owned()
        } else if format!("{error:#}").contains("OpenCode") {
            "upgrade OpenCode to version 2 or later".to_owned()
        } else {
            "detail carries the provider's own stderr tail; if the provider needs a login, \
               a trust decision, or first-run setup, run it once by hand in the Session's \
               working directory and retry"
                .to_owned()
        };
        Self {
            session_id: session_id.to_owned(),
            code,
            message: if code == "AUTH_REQUIRED" {
                error.to_string()
            } else {
                format!("{error:#}")
            },
            hint,
            action,
            auth_methods,
            detail: detail.filter(|detail| !detail.is_empty()),
        }
    }

    pub(crate) fn response(&self, request_id: String) -> Response {
        let (session_id, launch_id) = if self.session_id.starts_with("internal:") {
            (None, Some(self.session_id.clone()))
        } else {
            (Some(self.session_id.clone()), None)
        };
        let mut response = Response::session_error(
            request_id,
            self.code,
            self.message.clone(),
            session_id,
            launch_id,
        );
        if let Some(error) = response.error.as_mut() {
            error.hint = Some(self.hint.clone());
            error.action.clone_from(&self.action);
            error.auth_methods.clone_from(&self.auth_methods);
            error.detail.clone_from(&self.detail);
        }
        response
    }

    fn to_json(&self) -> Value {
        json!({
            "code": self.code,
            "message": self.message,
            "hint": self.hint,
            "action": self.action,
            "auth_methods": self.auth_methods,
            "detail": self.detail,
        })
    }
}

impl std::fmt::Display for SessionLaunchFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for SessionLaunchFailure {}

pub(crate) fn public_result(turn: &TurnRecord) -> Value {
    let status = turn.state.as_str();
    json!({
        "execution_seq": turn.execution_seq,
        "status": status,
        "final_text": turn.final_message.clone().unwrap_or_default(),
        "final_text_source": final_text_source(turn),
        "denied_requests": turn.denied_requests,
        "error": turn.error,
        "started_at_ms": turn.started_at_ms.unwrap_or(turn.created_at_ms),
        "completed_at_ms": turn.completed_at_ms,
        "usage": turn.usage,
    })
}

/// Where a retained `final_text` came from. `missing` is an explicit
/// diagnostic: the execution still completed, but no answer was recovered.
fn final_text_source(turn: &TurnRecord) -> &'static str {
    if turn.final_message.as_deref().is_none_or(str::is_empty) {
        "missing"
    } else if turn.final_text_recovered {
        "messages"
    } else {
        "provider"
    }
}

fn generate_internal_id() -> String {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let bytes = *Uuid::new_v4().as_bytes();
    let mut value = u64::from_be_bytes(bytes[..8].try_into().unwrap_or([0; 8]));
    let mut suffix = [b'0'; 8];
    for byte in suffix.iter_mut().rev() {
        *byte = ALPHABET[(value & 31) as usize];
        value >>= 5;
    }
    format!("internal:{}", String::from_utf8_lossy(&suffix))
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

fn generate_alias(title: &str) -> String {
    let slug = title
        .chars()
        .flat_map(char::to_lowercase)
        .map(|character| {
            if character.is_ascii_alphanumeric() {
                character
            } else {
                '-'
            }
        })
        .collect::<String>();
    let slug = slug
        .split('-')
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("-");
    let slug = if slug.is_empty() { "session" } else { &slug };
    let id = generate_internal_id();
    let suffix = id.strip_prefix("internal:").unwrap_or(&id);
    format!(
        "@{}-{}",
        slug.chars().take(32).collect::<String>(),
        &suffix[..6]
    )
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, mpsc};
    use std::time::Duration;

    use serde_json::{Value, json};

    use super::{
        AcpTurnState, BusyMetrics, ProviderReservation, SessionLaunchFailure, check_acp_approvals,
        clamp_busy_metrics, generate_alias, generate_internal_id, handle_acp_request,
        handle_acp_update, provider_id_from_session, public_result, public_session,
        public_session_with_metrics, resume_command,
    };
    use crate::protocol::{ApprovalsMode, HarnessSpec, SessionState, TurnState};
    use crate::provider::Agent;
    use crate::server::tests::ready_store;
    use crate::state::Store;

    #[test]
    fn a_launch_failure_names_the_provider_command_and_carries_its_stderr() {
        let failure = SessionLaunchFailure::new(
            "internal:ABC12345",
            Some(Agent::Claude),
            Some("claude".to_owned()),
            None,
            &anyhow::anyhow!("Claude did not answer the initialize control request"),
            Some("Invalid API key · Please run /login".to_owned()),
        );
        assert_eq!(
            failure.code, "LAUNCH_FAILED",
            "a provider that cannot start is never an internal error or a blocked launch"
        );
        assert_eq!(failure.action.as_deref(), Some("claude"));
        let response = failure.response("req_1".to_owned());
        let error = response
            .error
            .unwrap_or_else(|| panic!("launch failure had no error"));
        assert_eq!(error.launch_id.as_deref(), Some("internal:ABC12345"));
        assert_eq!(error.session_id, None);
        assert_eq!(
            error.detail.as_deref(),
            Some("Invalid API key · Please run /login")
        );
        assert_eq!(
            failure.to_json()["detail"],
            error.detail.as_deref().unwrap_or("")
        );

        let quiet = SessionLaunchFailure::new(
            "codex:thread-1",
            Some(Agent::Codex),
            Some("codex".to_owned()),
            None,
            &crate::error::coded(
                crate::error::Code::AliasInUse,
                "active session alias already exists",
            ),
            Some(String::new()),
        );
        assert_eq!(quiet.code, "ALIAS_IN_USE");
        assert_eq!(quiet.detail, None);
    }

    #[test]
    fn provider_reservation_guard_releases_after_failure_scope() {
        let store = Arc::new(Mutex::new(Store::new()));
        assert!(
            store
                .lock()
                .unwrap_or_else(|error| panic!("store lock failed: {error}"))
                .reserve_provider_session("claude:provider", "internal:failed")
        );
        drop(ProviderReservation {
            store: Arc::clone(&store),
            provider_ref: "claude:provider".to_owned(),
            session_id: "internal:failed".to_owned(),
        });
        assert!(
            store
                .lock()
                .unwrap_or_else(|error| panic!("store lock failed: {error}"))
                .reserve_provider_session("claude:provider", "internal:retry")
        );
    }

    #[test]
    fn internal_ids_and_generated_aliases_are_short_and_unambiguous() {
        let id = generate_internal_id();
        assert_eq!(id.len(), 17);
        assert!(id.starts_with("internal:"));
        assert!(
            id[9..]
                .chars()
                .all(|character| { "0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(character) })
        );
        let alias = generate_alias("Run Review");
        assert!(alias.starts_with("@run-review-"));
        assert_eq!(alias.rsplit('-').next().map(str::len), Some(6));
        assert!(alias.rsplit('-').next().is_some_and(|suffix| {
            suffix
                .chars()
                .all(|character| "0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(character))
        }));
    }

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
        assert_eq!(value["marker"], "dlgt:746872656164");

        let store = ready_store("codex");
        let session = store
            .get_session("codex:thread-1")
            .unwrap_or_else(|| panic!("session missing"));
        assert!(public_session(&session).get("marker").is_none());
    }

    #[test]
    fn busy_public_session_exposes_bounded_diagnostic_ages() {
        let store = ready_store("codex");
        store
            .insert_turn("turn_busy", "codex:thread-1", "hello")
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        store.set_session_state("codex:thread-1", SessionState::Busy);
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
        let store = ready_store("codex");
        let turn = store
            .insert_turn("turn_private", "codex:thread-1", "hello")
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        assert_eq!(turn.execution_seq, 1);
        assert!(store.mark_turn_started("turn_private", Some("provider_private")));
        assert!(
            store
                .complete_turn_if_matching(
                    "turn_private",
                    Some("provider_private"),
                    Some("done"),
                    false,
                )
                .unwrap_or_else(|error| panic!("failed to complete turn: {error}"))
        );
        let value = public_result(
            &store
                .get_turn("turn_private")
                .unwrap_or_else(|| panic!("turn missing")),
        );
        assert_eq!(value["execution_seq"], 1);
        assert_eq!(value["final_text"], "done");
        assert!(!value.to_string().contains("turn_private"));
        assert!(!value.to_string().contains("provider_private"));
    }

    #[test]
    fn restart_interrupt_result_uses_a_structured_error_object() {
        let store = ready_store("codex");
        store
            .insert_turn("turn_restart", "codex:thread-1", "hello")
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        let generation = store
            .runtime_generation("codex:thread-1")
            .unwrap_or_default();
        assert!(
            store
                .begin_session_restart("codex:thread-1", generation)
                .unwrap_or(false)
        );
        let turn = store
            .get_turn("turn_restart")
            .unwrap_or_else(|| panic!("interrupted turn missing"));
        assert_eq!(
            public_result(&turn)["error"],
            json!({
                "code": "interrupted",
                "message": "session restarted before execution completed"
            })
        );
    }

    const AGY_SESSION: &str = "agy:thread-1";

    fn agy_spec() -> HarnessSpec {
        crate::config::Config::default()
            .harness_spec("agy")
            .unwrap_or_else(|error| panic!("agy is not built in: {error}"))
    }

    /// An agy Session with one submitted, unconfirmed execution.
    fn prompted_agy() -> (Mutex<Store>, Mutex<AcpTurnState>, u64) {
        let store = ready_store("agy");
        let turn = store
            .insert_turn("turn_1", AGY_SESSION, "hello")
            .unwrap_or_else(|error| panic!("failed to insert turn: {error}"));
        let generation = store
            .runtime_generation(AGY_SESSION)
            .unwrap_or_else(|| panic!("generation missing"));
        let mut acp_turn = AcpTurnState::default();
        acp_turn.begin("turn_1", turn.execution_seq);
        (Mutex::new(store), Mutex::new(acp_turn), generation)
    }

    fn agy_update(update: &Value) -> Value {
        json!({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": "cfa001bc-3ba3-4c63-b172-5f7f3a85bfd8", "update": update},
        })
    }

    fn turn_state(store: &Mutex<Store>) -> TurnState {
        store
            .lock()
            .unwrap_or_else(|_| panic!("store lock poisoned"))
            .get_turn("turn_1")
            .unwrap_or_else(|| panic!("turn missing"))
            .state
    }

    /// Handle an agent request on another thread while its reply write stalls,
    /// as it does when the agent's stdin pipe is full, and return the reply.
    /// Fails when the store or turn lock is still held during that write.
    fn reply_with_a_stalled_write(
        store: &Mutex<Store>,
        turn: &Mutex<AcpTurnState>,
        generation: u64,
        request: &Value,
    ) -> (String, Value) {
        std::thread::scope(|scope| {
            let (written, write) = mpsc::channel();
            let agent_reader = scope.spawn(move || {
                handle_acp_request(
                    store,
                    AGY_SESSION,
                    generation,
                    turn,
                    request,
                    |id, response| {
                        let (release, released) = mpsc::channel::<()>();
                        if written
                            .send((id.to_owned(), response.clone(), release))
                            .is_ok()
                        {
                            let _ = released.recv();
                        }
                    },
                )
            });
            let received = write.recv_timeout(Duration::from_secs(5));
            drop(write);
            let (id, response, release) =
                received.unwrap_or_else(|_| panic!("no reply was written to the agent"));
            let store_free = store.try_lock().is_ok();
            let turn_free = turn.try_lock().is_ok();
            drop(release);
            let handled = agent_reader
                .join()
                .unwrap_or_else(|_| panic!("the request handler panicked"));
            assert!(store_free, "the store lock was held during the reply write");
            assert!(turn_free, "the turn lock was held during the reply write");
            assert!(handled, "the agent request was left unhandled");
            (id, response)
        })
    }

    #[test]
    fn a_declined_url_elicitation_is_written_after_the_locks_are_released() {
        let (store, turn, generation) = prompted_agy();
        let request = json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "elicitation/create",
            "params": {"mode": "url", "url": "https://example.com/sign-in", "message": "Sign in"},
        });
        let (id, response) = reply_with_a_stalled_write(&store, &turn, generation, &request);
        assert_eq!(id, "7");
        assert_eq!(response, json!({"action": "decline"}));

        let store = store
            .lock()
            .unwrap_or_else(|_| panic!("store lock poisoned"));
        let uid = store
            .session_uid(AGY_SESSION)
            .unwrap_or_else(|| panic!("session uid missing"));
        let notices = store
            .messages_after(&uid, 0, 16)
            .messages
            .iter()
            .map(|message| serde_json::to_value(message).unwrap_or_default())
            .filter(|message| message["kind"] == "notice")
            .map(|message| message["text"].clone())
            .collect::<Vec<_>>();
        assert_eq!(notices, [json!("ACP URL-mode elicitation was declined")]);
        assert!(store.pending_requests(&uid).is_empty());
    }

    #[test]
    fn a_permission_request_refused_during_cancel_is_written_after_the_locks_are_released() {
        let (store, turn, generation) = prompted_agy();
        assert!(
            store
                .lock()
                .unwrap_or_else(|_| panic!("store lock poisoned"))
                .cancel_turn("turn_1")
                .unwrap_or_else(|error| panic!("cancel failed: {error}"))
        );
        let request = json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "session/request_permission",
            "params": {
                "toolCall": {"toolCallId": "call_1", "kind": "execute", "title": "touch probe"},
                "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"}],
            },
        });
        let (id, response) = reply_with_a_stalled_write(&store, &turn, generation, &request);
        assert_eq!(id, "8");
        assert_eq!(response, json!({"outcome": {"outcome": "cancelled"}}));

        let store = store
            .lock()
            .unwrap_or_else(|_| panic!("store lock poisoned"));
        let uid = store
            .session_uid(AGY_SESSION)
            .unwrap_or_else(|| panic!("session uid missing"));
        assert!(store.pending_requests(&uid).is_empty());
    }

    #[test]
    fn acp_updates_the_prompt_did_not_cause_leave_the_submission_unconfirmed() {
        let (store, turn, generation) = prompted_agy();
        for update in [
            json!({"sessionUpdate": "config_option_update", "configOptions": []}),
            json!({"sessionUpdate": "available_commands_update", "availableCommands": []}),
            json!({"sessionUpdate": "usage_update", "used": 0, "size": 1_048_576}),
            json!({"sessionUpdate": "session_info_update", "title": "Reply marker"}),
        ] {
            assert!(handle_acp_update(
                &store,
                AGY_SESSION,
                generation,
                &turn,
                &agy_update(&update)
            ));
            assert_eq!(turn_state(&store), TurnState::Submitted, "{update}");
        }
        assert!(handle_acp_update(
            &store,
            AGY_SESSION,
            generation,
            &turn,
            &agy_update(&json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": "ALPHA-731"},
            })),
        ));
        assert_eq!(turn_state(&store), TurnState::Running);
    }

    #[test]
    fn acp_message_chunks_join_until_a_tool_call_interrupts_them() {
        let (store, turn, generation) = prompted_agy();
        let tool = json!({
            "toolCallId": "call_670380651062977068",
            "kind": "execute",
            "title": "touch probe-allow.txt",
            "rawInput": {"CommandLine": "touch probe-allow.txt"},
        });
        let with = |extra: Value| {
            let mut update = tool.clone();
            for (key, value) in extra.as_object().into_iter().flatten() {
                update[key] = value.clone();
            }
            update
        };
        for update in [
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "ALPHA"}}),
            json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "-731"}}),
            with(json!({"sessionUpdate": "tool_call", "status": "in_progress"})),
            with(json!({"sessionUpdate": "tool_call_update", "status": "pending"})),
            json!({"sessionUpdate": "tool_call_update", "toolCallId": "call_670380651062977068",
                   "status": "completed",
                   "content": [{"type": "content", "content": {"type": "text", "text": "Command exited with code 0."}}]}),
        ] {
            handle_acp_update(&store, AGY_SESSION, generation, &turn, &agy_update(&update));
        }
        let store = store
            .lock()
            .unwrap_or_else(|_| panic!("store lock poisoned"));
        let uid = store
            .session_uid(AGY_SESSION)
            .unwrap_or_else(|| panic!("session uid missing"));
        let messages = store
            .messages_after(&uid, 0, 16)
            .messages
            .iter()
            .map(|message| serde_json::to_value(message).unwrap_or_default())
            .collect::<Vec<_>>();
        let kinds = messages
            .iter()
            .map(|message| message["kind"].as_str().unwrap_or_default())
            .collect::<Vec<_>>();
        assert_eq!(kinds, ["assistant", "tool_call", "tool_result"]);
        assert_eq!(messages[0]["text"], "ALPHA-731");
        assert_eq!(messages[1]["tool"], "touch probe-allow.txt");
        assert_eq!(messages[2]["tool"], "touch probe-allow.txt");
        assert_eq!(messages[2]["ok"], true);
        assert_eq!(messages[2]["summary"], "Command exited with code 0.");
    }

    #[test]
    fn an_acp_session_without_an_approvals_mapping_reports_the_agent_default() {
        let store = ready_store("opencode");
        store.set_harness_spec(
            "opencode:thread-1",
            Some(HarnessSpec {
                command: vec!["opencode".to_owned(), "acp".to_owned()],
                ..HarnessSpec::default()
            }),
        );
        let session = store
            .get_session("opencode:thread-1")
            .unwrap_or_else(|| panic!("session missing"));
        let public = public_session(&session);
        assert_eq!(
            public["approvals"],
            json!({"requested": null, "effective": "agent_default"})
        );
        assert_eq!(public["command"], "opencode");
        assert_eq!(resume_command(&session), None);
    }

    #[test]
    fn an_acp_session_with_an_approvals_mapping_reports_its_mode_and_resume_command() {
        let store = ready_store("agy");
        store.set_harness_spec(AGY_SESSION, Some(agy_spec()));
        store.set_requested_approvals(AGY_SESSION, ApprovalsMode::Ask);
        let session = store
            .get_session(AGY_SESSION)
            .unwrap_or_else(|| panic!("session missing"));
        assert_eq!(
            public_session(&session)["approvals"],
            json!({"requested": "ask", "effective": "ask"})
        );
        assert_eq!(
            resume_command(&session).as_deref(),
            Some("agy --conversation thread-1")
        );
    }

    #[test]
    fn acp_approvals_are_limited_to_the_modes_the_harness_maps() {
        let code = |result: anyhow::Result<()>| {
            result.err().and_then(|error| crate::error::code_of(&error))
        };
        let agy = agy_spec();
        assert!(check_acp_approvals("agy", &agy, None).is_ok());
        assert!(check_acp_approvals("agy", &agy, Some(ApprovalsMode::Ask)).is_ok());
        assert_eq!(
            code(check_acp_approvals(
                "agy",
                &agy,
                Some(ApprovalsMode::Bypass)
            )),
            Some(crate::error::Code::Unsupported)
        );
        let unmapped = HarnessSpec {
            command: vec!["opencode".to_owned(), "acp".to_owned()],
            ..HarnessSpec::default()
        };
        assert!(check_acp_approvals("opencode", &unmapped, None).is_ok());
        assert_eq!(
            code(check_acp_approvals(
                "opencode",
                &unmapped,
                Some(ApprovalsMode::Auto)
            )),
            Some(crate::error::Code::Unsupported)
        );
    }

    #[test]
    fn session_home_appears_in_public_snapshot_and_resume_command() {
        let codex_store = ready_store("codex");
        codex_store.set_home(
            "codex:thread-1",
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

        let claude_store = ready_store("claude");
        claude_store.set_home(
            "claude:thread-1",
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
