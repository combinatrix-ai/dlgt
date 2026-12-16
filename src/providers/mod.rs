pub(crate) mod acp;
pub(crate) mod acp_runtime;
pub(crate) mod claude;
mod claude_runtime;
pub(crate) mod codex;
mod codex_events;
pub(crate) mod codex_runtime;

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::Value;

pub(crate) use codex_events::CodexItems;

use crate::lifecycle::Phase;
use crate::messages::MessageBody;
use crate::provider::Agent;
use crate::providers::acp::AcpConnection;
use crate::providers::claude::{ClaudeProcess, ClaudeTurns};
use crate::providers::codex::CodexConnection;
use crate::state::{Hub, SessionKey, State};

/// The provider process behind one Session generation and its structured
/// channel.
pub(crate) enum AgentRuntime {
    Codex {
        control: Arc<CodexConnection>,
        thread_id: String,
    },
    Claude {
        process: Arc<ClaudeProcess>,
    },
    Acp {
        control: Arc<AcpConnection>,
        session_id: String,
        close_supported: bool,
    },
}

/// What dlgt carries from one provider event to the next for a generation:
/// the parts of its stream that a single event cannot say on its own.
pub(crate) enum ProviderProjection {
    Codex(CodexItems),
    Claude(ClaudeTurns),
    Acp(AcpTurnState),
}

impl ProviderProjection {
    /// An empty projection for a provider that has not emitted anything.
    pub(crate) fn new(agent: &Agent) -> Self {
        match agent {
            Agent::Codex => Self::Codex(CodexItems::default()),
            Agent::Claude => Self::Claude(ClaudeTurns::default()),
            Agent::Acp(_) => Self::Acp(AcpTurnState::default()),
        }
    }

    pub(crate) fn as_codex_mut(&mut self) -> Option<&mut CodexItems> {
        match self {
            Self::Codex(items) => Some(items),
            _ => None,
        }
    }

    pub(crate) fn as_claude(&self) -> Option<&ClaudeTurns> {
        match self {
            Self::Claude(turns) => Some(turns),
            _ => None,
        }
    }

    pub(crate) fn as_claude_mut(&mut self) -> Option<&mut ClaudeTurns> {
        match self {
            Self::Claude(turns) => Some(turns),
            _ => None,
        }
    }

    pub(crate) fn as_acp_mut(&mut self) -> Option<&mut AcpTurnState> {
        match self {
            Self::Acp(turn) => Some(turn),
            _ => None,
        }
    }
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
        let ended = std::mem::take(self);
        (ended.execution_seq, ended.final_text, ended.pending_chunks)
    }
}

impl AgentRuntime {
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
    hub: &Hub,
    key: SessionKey,
    runtime_generation: u64,
    reason: &str,
    detail: Option<&str>,
) {
    hub.with(|state| session_exited(state, key, runtime_generation, reason, detail));
}

fn session_exited(
    state: &mut State,
    key: SessionKey,
    runtime_generation: u64,
    reason: &str,
    detail: Option<&str>,
) {
    let key = state.current_key(key);
    // An exit is a crash only while this generation still expected to run;
    // stop and restart own the exits they cause.
    let crashed = state.lifecycle(key).is_some_and(|lifecycle| {
        lifecycle.generation() == runtime_generation
            && matches!(
                lifecycle.phase(),
                Phase::Starting { .. } | Phase::Idle | Phase::Active(_)
            )
    });
    if crashed {
        let detail = detail.filter(|detail| !detail.is_empty());
        state.append_message(
            key,
            MessageBody::notice(&detail.map_or_else(
                || reason.to_owned(),
                |detail| format!("{reason}; stderr: {detail}"),
            )),
        );
    }
    state.exited(key, runtime_generation, reason);
}
