use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use serde_json::{Value, json};

use super::{apply_home_to_environment, harness_spec_param, home_param, launch_environment};
use crate::error::{Code, WithCode};
use crate::protocol::HarnessSpec;
use crate::provider::{Agent, codex_discovery_args};
use crate::providers::acp::{self, AcpConnection};
use crate::providers::codex::CodexConnection;
use crate::server::Daemon;
use crate::server::rpc::params_string;

impl Daemon {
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
                    Arc::new(|_, _| true),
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
        let mut environment = launch_environment(params)?;
        let setting = home_param(params, &Agent::parse(harness)?, Some(spec))?;
        let home = apply_home_to_environment(
            setting.as_ref(),
            spec.home_env.as_deref(),
            &mut environment,
            &cwd,
        )?;
        let launch = super::acp_launch_spec(harness, spec, home.as_deref(), &mut environment);
        let timeout = Duration::from_mins(1);
        let (control, initialized) = AcpConnection::connect(
            &launch.command,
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
                if let Some(login) = super::login_hint(harness, spec, home.as_deref()) {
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
