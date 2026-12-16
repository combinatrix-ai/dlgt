pub(crate) mod acp;
pub(crate) mod acp_runtime;
pub(crate) mod claude;
mod claude_runtime;
pub(crate) mod codex;
mod codex_events;
pub(crate) mod codex_runtime;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use anyhow::anyhow;
use serde_json::Value;

use crate::lifecycle::Phase;
use crate::messages::MessageBody;
use crate::providers::acp::AcpConnection;
use crate::providers::claude::{ClaudeProcess, ClaudeTurns};
use crate::providers::codex::CodexConnection;
use crate::server::SessionMap;
use crate::state::{BindError, SessionKey, Store};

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
    pub(crate) fn begin(&mut self, turn_id: &str, execution_seq: i64) {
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

impl AgentRuntime {
    pub(crate) fn generation(&self) -> u64 {
        match self {
            Self::Codex { generation, .. }
            | Self::Claude { generation, .. }
            | Self::Acp { generation, .. } => *generation,
        }
    }

    pub(crate) fn pid(&self) -> u32 {
        match self {
            Self::Codex { control, .. } => control.pid(),
            Self::Claude { process, .. } => process.pid(),
            Self::Acp { control, .. } => control.pid(),
        }
    }

    pub(crate) fn stop(&self) {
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

    pub(crate) fn stderr_tail(&self) -> String {
        match self {
            Self::Codex { control, .. } => control.stderr_tail(),
            Self::Claude { process, .. } => process.stderr_tail(),
            Self::Acp { control, .. } => control.stderr_tail(),
        }
    }
}

/// Why a provider process never became a ready Session.
pub(crate) struct LaunchError {
    pub(crate) error: anyhow::Error,
    /// The provider's stderr tail, when the process got far enough to write.
    pub(crate) detail: Option<String>,
}

impl From<anyhow::Error> for LaunchError {
    fn from(error: anyhow::Error) -> Self {
        Self {
            error,
            detail: None,
        }
    }
}

/// Why publishing a provider Session ID failed.
#[derive(Debug)]
pub(crate) enum PublishError {
    Stale(String),
    Conflict(String),
    Lock(anyhow::Error),
}

impl std::fmt::Display for PublishError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stale(message) | Self::Conflict(message) => formatter.write_str(message),
            Self::Lock(error) => std::fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for PublishError {}

/// Publish `id` for the Session `key` names, provided the runtime of
/// `generation` still owns a bindable phase: a late rotation from a replaced,
/// restarting, stopping, or ended process must not rename its replacement. A
/// launch that resumes a retained Session continues under the retained key,
/// and its runtime moves there with it.
pub(crate) fn publish_session_id(
    store: &Mutex<Store>,
    sessions: &SessionMap,
    key: SessionKey,
    generation: u64,
    id: &str,
) -> std::result::Result<SessionKey, PublishError> {
    let store = store
        .lock()
        .map_err(|_| PublishError::Lock(anyhow!("session store lock poisoned")))?;
    let launch = store.current_key(key);
    let continued = store
        .bind_session_id(key, generation, id)
        .map_err(|error| match error {
            BindError::Stale(message) => PublishError::Stale(message),
            BindError::Conflict(message) => PublishError::Conflict(message),
        })?;
    let replaced = if continued == launch {
        None
    } else {
        let mut sessions = sessions
            .write()
            .map_err(|_| PublishError::Lock(anyhow!("session map lock poisoned")))?;
        sessions
            .remove(&launch)
            .and_then(|runtime| sessions.insert(continued, runtime))
    };
    drop(store);
    // The last handle to a runtime stops its process group and writes to the
    // reaper as it drops, which must not happen under either lock.
    drop(replaced);
    Ok(continued)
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

pub(crate) fn sanitize_message(message: &str) -> String {
    message.chars().take(4_096).collect()
}

/// Record that a Session's provider process is gone. An exit nobody asked
/// for fails the Session and whatever it was executing.
fn record_session_exit(
    store: &Mutex<Store>,
    sessions: &SessionMap,
    key: SessionKey,
    runtime_generation: u64,
    reason: &str,
    detail: Option<&str>,
) {
    let mut key = key;
    if let Ok(store) = store.lock() {
        key = store.current_key(key);
        // An exit is a crash only while this generation still expected to
        // run; stop and restart own the exits they cause.
        let crashed = store.lifecycle(key).is_some_and(|lifecycle| {
            lifecycle.generation() == runtime_generation
                && matches!(
                    lifecycle.phase(),
                    Phase::Starting { .. } | Phase::Idle | Phase::Active(_)
                )
        });
        if crashed {
            let detail = detail.filter(|detail| !detail.is_empty());
            store.append_message(
                key,
                MessageBody::notice(&detail.map_or_else(
                    || reason.to_owned(),
                    |detail| format!("{reason}; stderr: {detail}"),
                )),
            );
        }
        store.exited(key, runtime_generation, reason);
    }
    if let Ok(mut sessions) = sessions.write()
        && sessions
            .get(&key)
            .is_some_and(|runtime| runtime.generation() == runtime_generation)
    {
        sessions.remove(&key);
    }
}
