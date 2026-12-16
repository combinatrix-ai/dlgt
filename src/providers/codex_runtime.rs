use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use serde_json::Value;

use super::{AgentRuntime, LaunchError, ProviderProjection, record_session_exit, sanitize_message};
use crate::error::{Code, WithCode};
use crate::provider::{
    LaunchOptions, codex_session_args, codex_thread_params, provider_display_name,
};
use crate::providers::codex::CodexConnection;
use crate::providers::codex_events;
use crate::server::Daemon;
use crate::state::{Hub, SessionKey};

impl Daemon {
    #[allow(clippy::too_many_lines)]
    pub(crate) fn spawn_codex_runtime(
        &self,
        key: SessionKey,
        options: &LaunchOptions<'_>,
        startup_timeout: Duration,
        generation: u64,
    ) -> Result<Arc<AgentRuntime>, LaunchError> {
        let event_hub = Arc::clone(&self.hub);
        let event_generation = generation;
        let handler = Arc::new(move |message: Value| {
            match message.get("method").and_then(Value::as_str) {
                Some("dlgt/server/request") => {
                    return codex_events::open_server_request(
                        &event_hub,
                        key,
                        event_generation,
                        &message,
                    );
                }
                Some("dlgt/transport/closed") => {
                    let reason = message
                        .pointer("/params/message")
                        .and_then(Value::as_str)
                        .unwrap_or("Codex app-server connection closed");
                    record_session_exit(&event_hub, key, event_generation, reason, None);
                }
                _ => {
                    let applied = event_hub.with(|state| {
                        state.with_projection(
                            key,
                            event_generation,
                            ProviderProjection::as_codex_mut,
                            |state, items| {
                                codex_events::apply_notification(state, key, items, &message)
                            },
                        )
                    });
                    if let Some(Err(error)) = applied {
                        eprintln!("dlgt failed to apply Codex notification: {error:#}");
                    }
                }
            }
            true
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
        if let Some(model) = thread.get("model").and_then(Value::as_str) {
            self.hub.with(|state| state.set_resolved_model(key, model));
        }
        control
            .set_thread_name(&thread_id, &provider_display_name(options.title))
            .map_err(|error| {
                detailed(crate::error::with_code(
                    error.context("launch failed: could not set the Codex thread name"),
                    Code::LaunchFailed,
                ))
            })?;
        Ok(Arc::new(AgentRuntime::Codex { control, thread_id }))
    }
}

/// One `turn/start` request and the bookkeeping for its outcome, run off the
/// RPC thread so a slow acknowledgement cannot hold the submit receipt.
pub(crate) struct CodexStart {
    pub(crate) hub: Arc<Hub>,
    pub(crate) control: Arc<CodexConnection>,
    pub(crate) thread_id: String,
    pub(crate) turn_id: String,
    pub(crate) generation: u64,
    pub(crate) prompt: String,
}

impl CodexStart {
    pub(crate) fn run(self) -> Result<()> {
        let binding_hub = Arc::clone(&self.hub);
        let binding_turn_id = self.turn_id.clone();
        let started = self
            .control
            .start_turn(&self.thread_id, &self.prompt, move |provider_turn_id| {
                binding_hub.with(|state| {
                    state.mark_turn_started(&binding_turn_id, Some(provider_turn_id))
                });
            })
            .and_then(|turn| self.control.watch_turn(&self.thread_id, &turn))
            .code(Code::SessionUnavailable);
        let Err(error) = started else {
            return Ok(());
        };
        // A rejected start fails the execution it was for, also while that
        // execution is being canceled: no turn ID will come.
        let failed = self.hub.with(|state| {
            state.fail_execution(
                &self.turn_id,
                self.generation,
                "provider_error",
                &sanitize_message(&error.to_string()),
            )
        });
        if failed {
            self.control.force_stop();
        }
        Err(error)
    }
}
