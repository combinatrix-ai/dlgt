pub(crate) mod acp;
pub(crate) mod acp_runtime;
pub(crate) mod claude;
mod claude_runtime;
pub(crate) mod codex;
mod codex_events;
pub(crate) mod codex_runtime;

use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};

use anyhow::{Result, anyhow, bail};
use serde_json::Value;

use crate::lifecycle::Phase;
use crate::messages::MessageBody;
use crate::providers::acp::AcpConnection;
use crate::providers::claude::{ClaudeProcess, ClaudeTurns};
use crate::providers::codex::CodexConnection;
use crate::server::SessionMap;
use crate::state::Store;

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

/// Move a Session and its runtime to a new public ID.
/// Move a Session and its runtime from `from` to `to`, provided the runtime
/// of `generation` still owns it: a late rotation from a replaced process
/// must not rename its replacement.
pub(crate) fn promote_session(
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
