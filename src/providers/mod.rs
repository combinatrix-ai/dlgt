pub(crate) mod acp;
pub(crate) mod acp_runtime;
pub(crate) mod claude;
mod claude_runtime;
pub(crate) mod codex;
pub(crate) mod codex_events;
pub(crate) mod codex_runtime;

use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::time::Duration;

use anyhow::Context as _;
use serde_json::{Value, json};

pub(crate) use codex_events::CodexTurns;

use crate::lifecycle::Phase;
use crate::messages::MessageBody;
use crate::provider::Agent;
use crate::providers::acp::AcpConnection;
use crate::providers::claude::{ClaudeProcess, ClaudeTurns};
use crate::providers::codex::CodexConnection;
use crate::requests::DeliveryGate;
use crate::state::{ExecLease, GenLease, Hub, State};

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
    Codex(CodexTurns),
    Claude(ClaudeTurns),
    Acp(AcpTurnState),
}

impl ProviderProjection {
    /// An empty projection for a provider that has not emitted anything.
    pub(crate) fn new(agent: &Agent) -> Self {
        match agent {
            Agent::Codex => Self::Codex(CodexTurns::default()),
            Agent::Claude => Self::Claude(ClaudeTurns::default()),
            Agent::Acp(_) => Self::Acp(AcpTurnState::default()),
        }
    }

    pub(crate) fn as_codex_mut(&mut self) -> Option<&mut CodexTurns> {
        match self {
            Self::Codex(turns) => Some(turns),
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

/// What an ACP agent says while its generation runs.
#[derive(Debug, Default)]
pub(crate) struct AcpTurnState {
    /// The prompt of the execution running now. Each execution's prompt
    /// starts fresh, so nothing one said outlives it.
    prompt: Option<PromptTurn>,
}

/// What an ACP agent said in the prompt of one execution, from the prompt's
/// submission until it ends.
#[derive(Debug)]
struct PromptTurn {
    execution: ExecLease,
    final_text: String,
    pending_chunks: String,
    /// Titles by `toolCallId`: a `tool_call_update` may omit the title.
    tool_titles: HashMap<String, String>,
}

impl AcpTurnState {
    pub(crate) fn begin(&mut self, execution: ExecLease) {
        self.prompt = Some(PromptTurn {
            execution,
            final_text: String::new(),
            pending_chunks: String::new(),
            tool_titles: HashMap::new(),
        });
    }

    /// End the prompt of `execution`. A prompt that already ended, or that a
    /// newer execution's prompt replaced, leaves this state alone.
    fn end(&mut self, execution: ExecLease) -> Option<PromptTurn> {
        self.prompt.take_if(|prompt| prompt.execution == execution)
    }
}

impl PromptTurn {
    fn chunk(&mut self, text: &str) {
        self.final_text.push_str(text);
        self.pending_chunks.push_str(text);
    }

    /// The agent's text since the last message, if any.
    fn take_chunks(&mut self) -> Option<String> {
        (!self.pending_chunks.is_empty()).then(|| std::mem::take(&mut self.pending_chunks))
    }
}

/// How long the writer of a provider gets to write an answer it took.
const ANSWER_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// An answer rendered for its provider's wire.
pub(crate) struct AnswerLine(Vec<u8>);

/// What a provider's writer did with a line it took.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Written {
    /// The whole line went to the provider.
    Sent,
    /// The line's gate closed before the writer reached it: not a byte of
    /// it went to the provider.
    Withheld,
}

/// Write `line` to a provider's stdin, unless `gate` closed before the
/// writer reached it.
pub(crate) fn write_line(
    stdin: &mut impl Write,
    line: &[u8],
    gate: Option<&DeliveryGate>,
) -> std::io::Result<Written> {
    if gate.is_some_and(|gate| !gate.is_open()) {
        return Ok(Written::Withheld);
    }
    stdin.write_all(line)?;
    stdin.flush()?;
    Ok(Written::Sent)
}

/// An answer its provider's writer took. Its bytes belong to the transport
/// now: the answer reaches the provider unless the Request stops waiting
/// for it before the writer gets to it.
pub(crate) struct HandedAnswer(Receiver<Result<Written, String>>);

impl HandedAnswer {
    /// Wait for the writer to write or withhold the answer. An error says
    /// why the provider may have read only part of it, or none.
    pub(crate) fn written(self) -> Result<Written, String> {
        match self.0.recv_timeout(ANSWER_WRITE_TIMEOUT) {
            Ok(written) => written,
            Err(RecvTimeoutError::Timeout) => {
                Err("timed out writing the answer to the provider".to_owned())
            }
            Err(RecvTimeoutError::Disconnected) => {
                Err("the provider's writer stopped before reporting the answer written".to_owned())
            }
        }
    }
}

impl AgentRuntime {
    /// Render the reply to the provider request `provider_key` names. This
    /// copies the reply, so it runs outside the Hub.
    pub(crate) fn answer_line(
        &self,
        provider_key: &str,
        reply: &Value,
    ) -> anyhow::Result<AnswerLine> {
        let message = match self {
            Self::Claude { .. } => json!({
                "type": "control_response",
                "response": {"subtype": "success", "request_id": provider_key, "response": reply},
            }),
            Self::Codex { .. } => {
                let id = serde_json::from_str::<Value>(provider_key)
                    .context("retained Codex request ID is not valid JSON")?;
                json!({"id": id, "result": reply})
            }
            Self::Acp { .. } => {
                let id = serde_json::from_str::<Value>(provider_key)
                    .context("retained ACP request ID is not valid JSON")?;
                json!({"jsonrpc": "2.0", "id": id, "result": reply})
            }
        };
        let mut line = serde_json::to_vec(&message)?;
        line.push(b'\n');
        Ok(AnswerLine(line))
    }

    /// Give `line` to the provider's writer without waiting for the write:
    /// the step of the Hub's critical section that found the answer still
    /// deliverable, and took the answer's `gate`. Refused, with nothing
    /// given, while the writer cannot take it.
    pub(crate) fn hand_answer(
        &self,
        line: AnswerLine,
        gate: DeliveryGate,
    ) -> Result<HandedAnswer, String> {
        match self {
            Self::Codex { control, .. } => control.hand(line.0, gate),
            Self::Claude { process } => process.hand(line.0, gate),
            Self::Acp { control, .. } => control.hand(line.0, gate),
        }
        .map(HandedAnswer)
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
fn record_session_exit(hub: &Hub, lease: GenLease, reason: &str, detail: Option<&str>) {
    hub.with(|state| session_exited(state, lease, reason, detail));
}

fn session_exited(state: &mut State, lease: GenLease, reason: &str, detail: Option<&str>) {
    // An exit is a crash only while this generation still expected to run;
    // stop and restart own the exits they cause.
    let crashed = state.lifecycle_of(lease).is_some_and(|lifecycle| {
        matches!(
            lifecycle.phase(),
            Phase::Starting { .. } | Phase::Idle | Phase::Active(_)
        )
    });
    if crashed {
        let detail = detail.filter(|detail| !detail.is_empty());
        state.append_message(
            lease.key(),
            MessageBody::notice(&detail.map_or_else(
                || reason.to_owned(),
                |detail| format!("{reason}; stderr: {detail}"),
            )),
        );
    }
    state.exited(lease, reason);
}
