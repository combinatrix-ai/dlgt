use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    apply_home_to_environment, canonical_session_id, harness_spec_param, home_env_for_session,
    home_param, launch_environment, provider_id_from_session,
};
use crate::config;
use crate::error::{Code, WithCode, coded, fail};
use crate::protocol::{ApprovalsMode, Response, SessionRecord, SessionState};
use crate::provider::{Agent, LaunchOptions, prepare_workspace};
use crate::providers::acp_runtime::check_acp_approvals;
use crate::providers::{AgentRuntime, ProviderProjection, acp};
use crate::server::rpc::{params_string, validate_alias, validate_session_metadata};
use crate::server::{Daemon, test_pause};
use crate::state::{GenLease, Hub, LiveRuntime, NewSession, SessionKey};

/// Releases a provider conversation reservation when the launch that took
/// it ends. Its drop enters the Hub, so it must never drop inside `with`.
struct ProviderReservation {
    hub: Arc<Hub>,
    provider_ref: String,
    launch: SessionKey,
}

impl Drop for ProviderReservation {
    fn drop(&mut self) {
        self.hub
            .with(|state| state.release_provider_session(&self.provider_ref, self.launch));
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
        environment.insert("DLGT".to_owned(), "1".to_owned());
        let auth_env = config::auth_env_names(agent.as_str(), environment.iter());
        let startup_deadline = Instant::now() + startup_timeout(params);
        let mut id = generate_internal_id();
        let new_provider_id = (agent == Agent::Claude && resume_provider_id.is_none())
            .then(|| Uuid::new_v4().to_string());

        let launch_spec = harness_spec.as_ref().map(|spec| {
            super::acp_launch_spec(agent.as_str(), spec, home.as_deref(), &mut environment)
        });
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
            harness_spec: launch_spec.as_ref(),
        };

        prepare_workspace(&agent, &cwd, &environment).code(Code::LaunchFailed)?;
        let mut attempt = 0;
        let lease = loop {
            let inserted = self.hub.with(|state| {
                state.insert_session(&NewSession {
                    id: &id,
                    alias,
                    title,
                    agent: agent.as_str(),
                    cwd: &cwd.to_string_lossy(),
                    model,
                    effort,
                    harness_options: &harness_options,
                    approvals,
                })
            });
            match inserted {
                Ok(lease) => break lease,
                Err(error) if error.to_string().contains("session id already") && attempt < 15 => {
                    attempt += 1;
                    id = generate_internal_id();
                }
                Err(error) => return Err(error),
            }
        };
        // `lease` names the generation this create launches. Its initial
        // submit and its cleanup act only on that generation, so a restart
        // that replaced the Session meanwhile is never submitted to or failed
        // by it.
        let key = lease.key();
        self.hub.with(|state| {
            state.set_auth_env(lease, auth_env.clone());
            state.set_home(lease, home.clone());
            state.set_harness_spec(lease, harness_spec.clone());
        });
        let _provider_reservation = if let Some(provider_ref) = provider_ref.as_deref() {
            let reserved = self
                .hub
                .with(|state| state.reserve_provider_session(provider_ref, key));
            if !reserved {
                self.fail_unpublished(lease, "provider conversation is already reserved");
                fail!(
                    SessionBusy,
                    "provider conversation is already reserved: {provider_ref}"
                );
            }
            let reservation = ProviderReservation {
                hub: Arc::clone(&self.hub),
                provider_ref: provider_ref.to_owned(),
                launch: key,
            };
            Some(reservation)
        } else {
            None
        };
        self.hub
            .with(|state| state.record_event(Some(key), None, "session.created"));
        let runtime = self.launch_runtime(lease, &options, startup_deadline)?;
        let reported_session_id = |lease| {
            self.hub.with(|state| {
                state
                    .projection(lease)?
                    .as_claude()?
                    .reported_session_id()
                    .map(str::to_owned)
            })
        };
        let provider_id = match runtime.handle.as_ref() {
            AgentRuntime::Codex { thread_id, .. } => thread_id.clone(),
            AgentRuntime::Claude { .. } => resume_provider_id
                .map(str::to_owned)
                .or_else(|| reported_session_id(lease))
                .or_else(|| new_provider_id.clone())
                .context("Claude launch had no provider session ID")?,
            AgentRuntime::Acp { session_id, .. } => session_id.clone(),
        };
        let canonical_id = canonical_session_id(agent.as_str(), &provider_id);
        let lease = match self
            .hub
            .with(|state| state.bind_session_id(lease, &canonical_id))
        {
            Ok(lease) => lease,
            Err(error) => {
                runtime.handle.force_stop();
                self.fail_unpublished(lease, "failed to publish provider Session ID");
                return Err(self.session_launch_failure(
                    lease,
                    &anyhow::Error::from(error).context("failed to publish provider Session ID"),
                    None,
                ));
            }
        };
        // Catch a `system/init` that landed between reading the reported ID
        // and marking the Session published above.
        if matches!(*runtime.handle, AgentRuntime::Claude { .. })
            && let Some(reported) = reported_session_id(lease)
        {
            let reported_canonical = canonical_session_id("claude", &reported);
            if reported_canonical != canonical_id
                && let Err(error) = self
                    .hub
                    .with(|state| state.bind_session_id(lease, &reported_canonical))
            {
                runtime.handle.force_stop();
                self.fail_unpublished(lease, "failed to publish provider Session ID");
                return Err(self.session_launch_failure(
                    lease,
                    &anyhow::Error::from(error).context("failed to publish provider Session ID"),
                    None,
                ));
            }
        }
        let key = lease.key();
        // The launch recorded its lifecycle against an internal ID that is
        // never published. Now that the Session has a public identity, record
        // the canonical timeline a caller can actually observe.
        self.hub.with(|state| {
            state.record_event(Some(key), None, "session.created");
            state.record_event(Some(key), None, "session.ready");
            if !auth_env.is_empty() {
                state.append_message(
                    key,
                    crate::messages::MessageBody::notice(&auth_env_notice(&auth_env)),
                );
            }
        });
        let correlation_id = params
            .get("correlation_id")
            .and_then(Value::as_str)
            .unwrap_or("");
        test_pause("DLGT_TEST_PAUSE_BEFORE_INITIAL_SUBMIT_MS");
        let mut response = match self.submit_initial_turn(
            lease,
            &json!({
                "prompt": initial_prompt,
                "correlation_id": correlation_id,
            }),
        ) {
            Ok(result) => result,
            // Another request's prompt reached the published Session first.
            // That execution is not this launch's to stop.
            Err(error)
                if matches!(
                    crate::error::code_of(&error),
                    Some(Code::SessionBusy | Code::SessionBlocked)
                ) =>
            {
                let (session, published) = self
                    .hub
                    .with(|state| (state.session(key), state.is_published(key)));
                let session_id = session
                    .map(|session| session.id.clone())
                    .unwrap_or_default();
                let error = error.context(format!(
                    "initial prompt for Session {session_id} was not accepted"
                ));
                return Err(SessionLaunchFailure::initial_prompt_refused(
                    &session_id,
                    published,
                    &error,
                )
                .into());
            }
            Err(error) => {
                runtime.handle.force_stop();
                self.fail_unpublished(lease, "initial prompt acceptance failed");
                return Err(self.session_launch_failure(
                    lease,
                    &error.context("initial prompt acceptance failed"),
                    Some(runtime.handle.stderr_tail()),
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

    /// Start the provider process of the `starting` generation `lease`
    /// names and bring the Session to `idle`. Every failure is recorded on
    /// that generation.
    fn launch_runtime(
        &self,
        lease: GenLease,
        options: &LaunchOptions<'_>,
        startup_deadline: Instant,
    ) -> Result<LiveRuntime> {
        let timeout = startup_deadline.saturating_duration_since(Instant::now());
        if timeout.is_zero() {
            let error = coded(
                Code::LaunchFailed,
                "launch failed: provider startup deadline expired",
            );
            self.hub.with(|state| {
                state.fail_session(lease, "launch_failed", "provider startup deadline expired")
            });
            return Err(self.session_launch_failure(lease, &error, None));
        }
        self.hub.with(|state| {
            state.attach_projection(lease, ProviderProjection::new(&options.agent));
        });
        let spawned = match &options.agent {
            Agent::Claude => self.spawn_claude_runtime(lease, options, timeout),
            Agent::Codex => self.spawn_codex_runtime(lease, options, timeout),
            Agent::Acp(_) => self.spawn_acp_runtime(lease, options, timeout),
        };
        let handle = match spawned {
            Ok(handle) => handle,
            Err(failure) => {
                self.hub.with(|state| {
                    state.fail_session(lease, "launch_failed", "the provider did not start")
                });
                return Err(self.session_launch_failure(lease, &failure.error, failure.detail));
            }
        };
        // Publish the process only while its generation owns the Session, so
        // a launch that a restart replaced never displaces the replacement.
        let published = self.hub.with(|state| {
            let published = state.publish_runtime(lease, Arc::clone(&handle));
            if !published {
                state.fail_session(
                    lease,
                    "launch_failed",
                    "the provider process exited before the Session became ready",
                );
            }
            published
        });
        if !published {
            handle.force_stop();
            return Err(self.session_launch_failure(
                lease,
                &anyhow!(
                    "launch failed: the provider process exited before the Session became ready"
                ),
                Some(handle.stderr_tail()),
            ));
        }
        Ok(LiveRuntime { lease, handle })
    }

    /// Fail the generation a create launched, if it still owns the Session.
    fn fail_unpublished(&self, lease: GenLease, message: &str) {
        self.hub
            .with(|state| state.fail_session(lease, "launch_failed", message));
    }

    /// Describe a launch of the generation `lease` names that never became
    /// ready. The provider's stderr tail is its own explanation, so it
    /// travels with the error and stays on the failed Session for `show`.
    fn session_launch_failure(
        &self,
        lease: GenLease,
        error: &anyhow::Error,
        detail: Option<String>,
    ) -> anyhow::Error {
        let key = lease.key();
        let (session, published) = self
            .hub
            .with(|state| (state.session(key), state.is_published(key)));
        let session_id = session.as_ref().map_or("", |session| session.id.as_str());
        let agent = session
            .as_ref()
            .and_then(|session| Agent::parse(&session.agent).ok());
        let spec = session
            .as_ref()
            .and_then(|session| session.harness_spec.as_ref());
        let command = spec
            .map(|spec| spec.command.join(" "))
            .or_else(|| agent.as_ref().map(|agent| agent.as_str().to_owned()));
        let login = session
            .as_ref()
            .and_then(|s| super::login_hint(&s.agent, s.harness_spec.as_ref()?, s.home.as_deref()));
        let failure =
            SessionLaunchFailure::new(session_id, published, agent, command, login, error, detail);
        let diagnostics = failure.to_json();
        self.hub
            .with(|state| state.set_launch_failure(lease, diagnostics));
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

        if let Ok((key, existing)) = self.resolve_session(selector) {
            if self.hub.with(|state| state.runtime_is_live(key)) {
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
            if !self.hub.with(|state| state.is_published(key)) {
                fail!(SessionNotRunning, "Session has no provider conversation");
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
        // The restart replaces the generation it found here, in the same cut
        // as the record it checks and the process it stops.
        let selector = params_string(params, "session")?;
        let (key, session, lease, published, previous_runtime) = self
            .hub
            .with(|state| {
                let key = state.resolve(selector)?;
                Some((
                    key,
                    state.session(key)?,
                    state.gen_lease(key)?,
                    state.is_published(key),
                    state.live_runtime(key),
                ))
            })
            .with_context(|| format!("session not found: {selector}"))
            .code(Code::NotFound)?;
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
        if !published {
            fail!(
                SessionUnavailable,
                "session is unavailable because it has no provider conversation to resume"
            );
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
        environment.insert("DLGT".to_owned(), "1".to_owned());
        let auth_env = config::auth_env_names(agent.as_str(), environment.iter());
        let launch_spec = session.harness_spec.as_ref().map(|spec| {
            super::acp_launch_spec(agent.as_str(), spec, next_home.as_deref(), &mut environment)
        });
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
            harness_spec: launch_spec.as_ref(),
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
        // Claim the restart only once every argument checked out. The claim
        // closes the ACP permissions the old process still waits on, so an
        // answer arriving meanwhile finds them closed instead of racing the
        // cancellation the old process gets for them.
        let claimed = self.hub.with(|state| {
            let permissions = state
                .active_execution(lease)
                .map(|execution| state.acp_permissions_of(execution))
                .unwrap_or_default();
            Ok::<_, anyhow::Error>(
                state
                    .begin_session_restart(lease, &session.id)?
                    .then_some(permissions),
            )
        })?;
        let Some(permissions) = claimed else {
            fail!(
                SessionUnavailable,
                "Session {} changed state or was restarted by another request; check it before retrying",
                session.id
            );
        };
        if let Some(runtime) = previous_runtime {
            if let AgentRuntime::Acp { control, .. } = runtime.handle.as_ref() {
                for provider_key in &permissions {
                    // The old process is stopped next whether or not it
                    // takes the cancellation.
                    let _ = control.respond_server_request(
                        provider_key,
                        &json!({"outcome":{"outcome":"cancelled"}}),
                    );
                }
            }
            runtime.handle.force_stop();
            let stopped = self.hub.wait_until(startup_deadline, |state| {
                (!state.runtime_is_current(lease)).then_some(())
            });
            if stopped.is_none() {
                // Fail rather than stay `restarting`: a failed Session can be
                // resumed, a stuck one cannot.
                self.hub.with(|state| state.abandon_restart(lease));
                fail!(
                    LaunchFailed,
                    "restart launch timed out while stopping the previous process"
                );
            }
        } else {
            // No process of this generation is running.
            self.hub.with(|state| {
                state.exited(lease, "no provider process was running");
            });
        }
        let Some(replacement) = self.hub.with(|state| state.start_restarted_session(lease)) else {
            fail!(LaunchFailed, "session left restarting state before launch");
        };
        if Instant::now() >= startup_deadline {
            self.hub.with(|state| {
                state.fail_session(
                    replacement,
                    "launch_failed",
                    "restart launch timed out before starting the replacement process",
                )
            });
            fail!(
                LaunchFailed,
                "restart launch timed out before starting the replacement process"
            );
        }
        self.hub.with(|state| {
            // The replacement process reports its own effective mode.
            state.set_requested_approvals(replacement, session.approvals.requested);
            state.set_auth_env(replacement, auth_env.clone());
            state.set_home(replacement, next_home);
        });
        self.launch_runtime(replacement, &options, startup_deadline)
            .map_err(|error| {
                crate::error::with_code(
                    error.context("session restart launch failed"),
                    Code::LaunchFailed,
                )
            })?;
        let current = self.session(key)?;
        let mut response = json!({"session": self.public_session(key, &current)});
        if !auth_env.is_empty() {
            self.hub.with(|state| {
                state.append_message(
                    key,
                    crate::messages::MessageBody::notice(&auth_env_notice(&auth_env)),
                )
            });
            response["warning"] = json!(auth_env_notice(&auth_env));
        }
        Ok(response)
    }
}

fn auth_env_notice(names: &[String]) -> String {
    format!(
        "The Harness received credential-related environment variables: {}",
        names.join(", ")
    )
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

#[derive(Debug)]
pub(crate) struct SessionLaunchFailure {
    session_id: String,
    published: bool,
    code: &'static str,
    message: String,
    hint: Option<String>,
    action: Option<String>,
    auth_methods: Option<Vec<String>>,
    detail: Option<String>,
}

impl SessionLaunchFailure {
    fn new(
        session_id: &str,
        published: bool,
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
            published,
            code,
            message: if code == "AUTH_REQUIRED" {
                error.to_string()
            } else {
                format!("{error:#}")
            },
            hint: Some(hint),
            action,
            auth_methods,
            detail: detail.filter(|detail| !detail.is_empty()),
        }
    }

    /// A create whose initial prompt lost the Session it launched to another
    /// request's prompt. The launch itself succeeded, so there is no stderr
    /// or provider command to offer: the error only names the Session.
    fn initial_prompt_refused(session_id: &str, published: bool, error: &anyhow::Error) -> Self {
        Self {
            session_id: session_id.to_owned(),
            published,
            code: crate::error::code_of(error).map_or("INTERNAL", Code::as_str),
            message: format!("{error:#}"),
            hint: None,
            action: None,
            auth_methods: None,
            detail: None,
        }
    }

    pub(crate) fn response(&self, request_id: String) -> Response {
        let (session_id, launch_id) = if self.published {
            (Some(self.session_id.clone()), None)
        } else {
            (None, Some(self.session_id.clone()))
        };
        let mut response = Response::session_error(
            request_id,
            self.code,
            self.message.clone(),
            session_id,
            launch_id,
        );
        if let Some(error) = response.error.as_mut() {
            error.hint.clone_from(&self.hint);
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
    use std::sync::Arc;

    use super::{ProviderReservation, SessionLaunchFailure, generate_alias, generate_internal_id};
    use crate::error::Code;
    use crate::protocol::ApprovalsMode;
    use crate::provider::Agent;
    use crate::state::{Hub, NewSession, State};

    #[test]
    fn a_launch_failure_names_the_provider_command_and_carries_its_stderr() {
        let failure = SessionLaunchFailure::new(
            "internal:ABC12345",
            false,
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
            true,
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
    fn a_refused_initial_prompt_names_the_session_without_launch_diagnostics() {
        for code in [Code::SessionBusy, Code::SessionBlocked] {
            let error = crate::error::coded(code, "the Session took another prompt")
                .context("initial prompt for Session codex:thread-1 was not accepted");
            let response =
                SessionLaunchFailure::initial_prompt_refused("codex:thread-1", true, &error)
                    .response("req_1".to_owned());
            let encoded = serde_json::to_value(&response)
                .unwrap_or_else(|error| panic!("failed to encode the response: {error}"));
            let error = &encoded["error"];
            assert_eq!(error["code"], code.as_str());
            assert_eq!(error["session_id"], "codex:thread-1");
            for absent in ["launch_id", "hint", "action", "detail"] {
                assert!(error.get(absent).is_none(), "{absent} in {error}");
            }
        }
    }

    #[test]
    fn provider_reservation_guard_releases_after_failure_scope() {
        let hub = Arc::new(Hub::new(State::default()));
        let launch = |id: &str| {
            hub.with(|state| {
                state.insert_session(&NewSession {
                    id,
                    alias: id,
                    title: "launch",
                    agent: "claude",
                    cwd: "/tmp",
                    model: None,
                    effort: None,
                    harness_options: &[],
                    approvals: ApprovalsMode::Auto,
                })
            })
            .unwrap_or_else(|error| panic!("failed to insert {id}: {error}"))
            .key()
        };
        let (failed, retry) = (launch("internal:failed"), launch("internal:retry"));
        assert!(hub.with(|state| state.reserve_provider_session("claude:provider", failed)));
        drop(ProviderReservation {
            hub: Arc::clone(&hub),
            provider_ref: "claude:provider".to_owned(),
            launch: failed,
        });
        assert!(hub.with(|state| state.reserve_provider_session("claude:provider", retry)));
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
}
