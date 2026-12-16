use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use anyhow::{Result, anyhow};
use serde_json::Value;

use super::{AgentRuntime, LaunchError, record_session_exit, sanitize_message};
use crate::error::{Code, WithCode};
use crate::provider::{
    LaunchOptions, codex_session_args, codex_thread_params, provider_display_name,
};
use crate::providers::codex::CodexConnection;
use crate::providers::codex_events::{self, CodexItems};
use crate::server::Daemon;
use crate::state::Store;

impl Daemon {
    #[allow(clippy::too_many_lines)]
    pub(crate) fn spawn_codex_runtime(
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
}

/// One `turn/start` request and the bookkeeping for its outcome, run off the
/// RPC thread so a slow acknowledgement cannot hold the submit receipt.
pub(crate) struct CodexStart {
    pub(crate) store: Arc<Mutex<Store>>,
    pub(crate) control: Arc<CodexConnection>,
    pub(crate) thread_id: String,
    pub(crate) turn_id: String,
    pub(crate) generation: u64,
    pub(crate) prompt: String,
}

impl CodexStart {
    pub(crate) fn run(self) -> Result<()> {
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
