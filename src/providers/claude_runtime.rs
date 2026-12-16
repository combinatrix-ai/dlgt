use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use anyhow::Result;
use serde_json::{Value, json};

use super::{AgentRuntime, LaunchError, PublishError, publish_session_id, record_session_exit};
use crate::ops::cancel::spawn_claude_cancel_control;
use crate::ops::canonical_session_id;
use crate::provider::{LaunchOptions, claude_command};
use crate::providers::claude::{self, ClaudeProcess, ClaudeTurns};
use crate::server::{Daemon, test_pause};
use crate::state::SessionKey;

impl Daemon {
    #[allow(clippy::too_many_lines)]
    pub(crate) fn spawn_claude_runtime(
        &self,
        key: SessionKey,
        options: &LaunchOptions<'_>,
        startup_timeout: Duration,
        generation: u64,
    ) -> Result<Arc<AgentRuntime>, LaunchError> {
        let spec = claude_command(options)?;
        let turns = Arc::new(Mutex::new(ClaudeTurns::default()));
        let process_slot: Arc<OnceLock<Weak<ClaudeProcess>>> = Arc::new(OnceLock::new());

        let event_store = Arc::clone(&self.store);
        let event_sessions = Arc::clone(&self.sessions);
        let event_turns = Arc::clone(&turns);
        let event_process = Arc::clone(&process_slot);
        let event_changed = Arc::clone(&self.submission_changed);
        let event_generation = generation;
        let on_event = Arc::new(move |event: Value| {
            let actions = {
                let Ok(mut turns) = event_turns.lock() else {
                    return;
                };
                let Ok(store) = event_store.lock() else {
                    return;
                };
                if !store.runtime_generation_is_current(key, event_generation) {
                    return;
                }
                claude::apply_event(&store, key, event_generation, &mut turns, &event)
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
                                key,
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
                        match publish_session_id(
                            &event_store,
                            &event_sessions,
                            key,
                            event_generation,
                            &canonical,
                        ) {
                            Ok(_) => {}
                            Err(PublishError::Conflict(reason)) => {
                                eprintln!(
                                    "dlgt rejected conflicting Claude session rotation: {reason}"
                                );
                                if let Ok(store) = event_store.lock() {
                                    store.fail_session(
                                        key,
                                        event_generation,
                                        "provider_id_conflict",
                                        &reason,
                                    );
                                }
                                event_changed.notify_all();
                                // Stop the conflicting process outside all
                                // locks so two Claude processes can never
                                // run the same conversation concurrently.
                                if let Some(process) = event_process.get().and_then(Weak::upgrade) {
                                    process.force_stop();
                                }
                            }
                            Err(error) => {
                                eprintln!(
                                    "dlgt failed to rekey a rotated Claude session: {error:#}"
                                );
                            }
                        }
                    }
                }
            }
        });

        let exit_store = Arc::clone(&self.store);
        let exit_sessions = Arc::clone(&self.sessions);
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
            record_session_exit(
                &exit_store,
                &exit_sessions,
                key,
                exit_generation,
                &reason,
                detail.as_deref(),
            );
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
            && let Ok(store) = self.store.lock()
        {
            claude::apply_permission_mode(&store, key, Some(mode));
        }
        Ok(Arc::new(AgentRuntime::Claude {
            process,
            turns,
            generation,
        }))
    }
}
