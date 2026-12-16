use std::collections::BTreeMap;

use crate::error::fail;
use crate::state::SessionKey;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionState {
    Starting,
    Running,
    Idle,
    Busy,
    Quiescing,
    Stopping,
    Stopped,
    Failed,
    Restarting,
    Blocked,
}

impl SessionState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Idle => "idle",
            Self::Busy => "busy",
            Self::Quiescing => "quiescing",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
            Self::Restarting => "restarting",
            Self::Blocked => "blocked",
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Stopped | Self::Failed)
    }

    pub const fn public_name(self) -> &'static str {
        match self {
            Self::Running => "starting",
            Self::Quiescing => "canceling",
            _ => self.as_str(),
        }
    }
}

impl std::fmt::Display for SessionState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnState {
    Submitted,
    Running,
    Completed,
    Failed,
    Canceled,
    Interrupted,
}

impl TurnState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Submitted => "submitted",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Canceled => "canceled",
            Self::Interrupted => "interrupted",
        }
    }

    pub const fn is_active(self) -> bool {
        matches!(self, Self::Submitted | Self::Running)
    }

    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Canceled | Self::Interrupted
        )
    }
}

impl std::fmt::Display for TurnState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Who approves what a worker does.
#[derive(Debug, Clone, Copy, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalsMode {
    Auto,
    Ask,
    Bypass,
}

impl ApprovalsMode {
    pub fn parse(value: &str) -> anyhow::Result<Self> {
        match value {
            "auto" => Ok(Self::Auto),
            "ask" => Ok(Self::Ask),
            "bypass" => Ok(Self::Bypass),
            _ => fail!(
                InvalidArgument,
                "invalid approvals mode {value:?}; expected auto, ask, or bypass"
            ),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Ask => "ask",
            Self::Bypass => "bypass",
        }
    }
}

/// The approvals mode a Session asked for and the one its provider runs.
#[derive(Debug, Clone, Deserialize, Eq, PartialEq, Serialize)]
pub struct Approvals {
    pub requested: ApprovalsMode,
    pub effective: ApprovalsMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl Approvals {
    pub const fn new(requested: ApprovalsMode) -> Self {
        Self {
            requested,
            effective: requested,
            reason: None,
        }
    }
}

/// How dlgt runs one ACP Harness. The client resolves it from configuration
/// and the daemon keeps it with the Session.
#[derive(Debug, Clone, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct HarnessSpec {
    pub command: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login: Option<String>,
    /// The agent's `mode` config option value for each approvals mode.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub approvals: BTreeMap<ApprovalsMode, String>,
    /// Argv of the agent's own resume command; `{id}` is the ACP sessionId.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume: Option<Vec<String>>,
    /// Environment variable that selects this Harness's home directory
    /// (used by `home` / `--home` and `resume_command`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub home_env: Option<String>,
}

impl HarnessSpec {
    pub fn resume_command(&self, provider_id: &str) -> Option<String> {
        let argv = self.resume.as_ref()?;
        Some(
            argv.iter()
                .map(|argument| argument.replace("{id}", provider_id))
                .collect::<Vec<_>>()
                .join(" "),
        )
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Auth {
    Subscription,
    ApiKey,
}

/// Longest caller-supplied acceptance idempotency key. The key is retained
/// for the daemon's lifetime, so it is bounded.
pub const MAX_ACCEPTANCE_REQUEST_ID_LEN: usize = 128;

/// Longest RPC request id accepted. The id is echoed in the response
/// envelope, so an unbounded one would let a caller inflate a reply past any
/// size the request itself agreed to.
pub const MAX_REQUEST_ID_LEN: usize = 200;

#[derive(Debug, Deserialize, Serialize)]
pub struct Request {
    pub id: String,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

impl Request {
    /// A bounded, safely truncated form of the id for use in an error reply.
    pub fn short_id(&self) -> &str {
        let mut end = self.id.len().min(64);
        while end > 0 && !self.id.is_char_boundary(end) {
            end -= 1;
        }
        &self.id[..end]
    }

    pub fn id_too_long(&self) -> bool {
        self.id.len() > MAX_REQUEST_ID_LEN
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Response {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub info: Option<Value>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct RpcError {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub launch_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub correlation_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_state: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action: Option<String>,
    /// Authentication methods advertised by an ACP agent that requires login.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_methods: Option<Vec<String>>,
    /// Pending Request IDs when the Session is blocked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_ids: Option<Vec<String>>,
    /// Provider stderr tail and last reported error when a launch failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

impl Response {
    pub fn ok(id: impl Into<String>, result: Value) -> Self {
        Self {
            id: id.into(),
            result: Some(result),
            error: None,
            info: None,
        }
    }

    pub fn error(
        id: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            result: None,
            error: Some(RpcError {
                code: code.into(),
                message: message.into(),
                session_id: None,
                launch_id: None,
                correlation_id: None,
                hint: None,
                session_state: None,
                action: None,
                auth_methods: None,
                request_ids: None,
                detail: None,
            }),
            info: None,
        }
    }

    pub fn session_error(
        id: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
        session_id: Option<String>,
        launch_id: Option<String>,
    ) -> Self {
        Self {
            id: id.into(),
            result: None,
            error: Some(RpcError {
                code: code.into(),
                message: message.into(),
                session_id,
                launch_id,
                correlation_id: None,
                hint: None,
                session_state: None,
                action: None,
                auth_methods: None,
                request_ids: None,
                detail: None,
            }),
            info: None,
        }
    }

    pub fn with_info(mut self, info: Option<Value>) -> Self {
        if self.error.is_none() {
            self.info = info;
        }
        self
    }
}

/// A Session as a caller reads it: its metadata, plus the state and active
/// execution its lifecycle derives at the moment of the read.
#[derive(Debug, Clone)]
pub struct SessionRecord {
    pub meta: SessionMeta,
    pub state: SessionState,
    pub active_turn_id: Option<String>,
}

impl std::ops::Deref for SessionRecord {
    type Target = SessionMeta;

    fn deref(&self) -> &SessionMeta {
        &self.meta
    }
}

/// What a Session was launched with and what its provider reported about
/// itself. Nothing here is derived from the lifecycle.
#[derive(Debug, Clone)]
pub struct SessionMeta {
    pub id: String,
    pub alias: String,
    pub title: String,
    pub agent: String,
    pub cwd: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub harness_options: Vec<String>,
    pub approvals: Approvals,
    /// How the provider said it authenticated, once it has reported it.
    pub auth: Option<Auth>,
    /// Credential-related environment variable names received at launch.
    pub auth_env: Vec<String>,
    /// Resolved provider home directory when configured via `home` / `--home`.
    pub home: Option<String>,
    /// How to run this Session's ACP Harness, retained for restart.
    pub harness_spec: Option<HarnessSpec>,
    /// ACP agent identity, when supplied by initialize.
    pub agent_info: Option<Value>,
    /// Model the provider resolved the launch selection to.
    pub resolved_model: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct TurnRecord {
    pub id: String,
    pub session: SessionKey,
    pub execution_seq: i64,
    pub prompt: String,
    pub state: TurnState,
    pub provider_turn_id: Option<String>,
    pub final_message: Option<String>,
    /// The provider's turn result carried no text and it was recovered from
    /// the assistant messages streamed during this execution instead.
    pub final_text_recovered: bool,
    /// Approvals denied during this execution, by any reviewer.
    pub denied_requests: u32,
    /// Denials dlgt recorded as messages, and the provider's own total.
    /// Claude's total includes the caller's denials, so the public count is
    /// the larger of the two rather than their sum.
    #[serde(skip)]
    pub recorded_denials: u32,
    #[serde(skip)]
    pub provider_denials: u32,
    pub error: Option<Value>,
    pub created_at_ms: i64,
    pub started_at_ms: Option<i64>,
    pub completed_at_ms: Option<i64>,
    pub usage: Option<Value>,
}

/// A lifecycle event. Every field a reader can observe is materialized when
/// the event is recorded: replay must never depend on an evictable turn or on
/// a public Session ID that a later rekey rewrote.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EventRecord {
    pub seq: i64,
    /// The Session the event belongs to, used for scoping reads.
    pub session: Option<SessionKey>,
    /// Public Session ID as published when the event happened.
    pub session_id: Option<String>,
    pub turn_id: Option<String>,
    pub kind: String,
    /// The only event payload retained: retry attempts are exposed by the
    /// public event stream for provider retry notifications.
    pub retry_attempt: Option<u64>,
    pub execution_seq: Option<i64>,
    pub result_status: Option<TurnState>,
}

#[cfg(test)]
mod tests {
    use super::{Request, Response, SessionState, TurnState};
    use serde_json::json;

    #[test]
    fn response_omits_empty_error() {
        let encoded = serde_json::to_value(Response::ok("req_1", json!({"ok": true})))
            .unwrap_or_else(|error| panic!("failed to encode response: {error}"));
        assert_eq!(encoded, json!({"id":"req_1","result":{"ok":true}}));
    }

    #[test]
    fn successful_response_can_include_info() {
        let response = Response::ok("req_1", json!([])).with_info(Some(json!({
            "code": "UPDATE_AVAILABLE",
            "latest_version": "0.2.0"
        })));
        let value = serde_json::to_value(response)
            .unwrap_or_else(|error| panic!("failed to serialize response: {error}"));
        assert_eq!(value["info"]["code"], "UPDATE_AVAILABLE");
        assert!(value.get("error").is_none());
    }

    #[test]
    fn session_error_includes_correlation_ids() {
        let encoded = serde_json::to_value(Response::session_error(
            "req_1",
            "LAUNCH_FAILED",
            "launch failed",
            None,
            Some("internal:ABC12345".to_owned()),
        ))
        .unwrap_or_else(|error| panic!("failed to encode response: {error}"));
        assert_eq!(
            encoded,
            json!({
                "id":"req_1",
                "error":{
                    "code":"LAUNCH_FAILED",
                    "message":"launch failed",
                    "launch_id":"internal:ABC12345"
                }
            })
        );
    }

    #[test]
    fn request_defaults_params() {
        let request: Request = serde_json::from_value(json!({"id":"1","method":"server.ping"}))
            .unwrap_or_else(|error| panic!("failed to decode request: {error}"));
        assert_eq!(request.params, json!(null));
    }

    #[test]
    fn lifecycle_states_keep_wire_names_and_public_session_aliases() {
        assert_eq!(
            serde_json::to_value(SessionState::Restarting)
                .unwrap_or_else(|error| panic!("failed to serialize session state: {error}")),
            "restarting"
        );
        assert_eq!(
            serde_json::to_value(TurnState::Interrupted)
                .unwrap_or_else(|error| panic!("failed to serialize turn state: {error}")),
            "interrupted"
        );
        assert_eq!(SessionState::Running.public_name(), "starting");
        assert_eq!(SessionState::Quiescing.public_name(), "canceling");
    }
}
