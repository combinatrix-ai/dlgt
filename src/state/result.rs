use serde_json::Value;

use super::exec::RunningExecution;
use super::now_ms;
use crate::protocol::TurnState;

/// A finished execution's result. It is frozen the moment it is published
/// and readers share it, so its fields are private to this module and
/// nothing has a method that changes it: a report that arrives after the
/// execution ended has nothing to write to.
pub struct FrozenResult {
    execution_seq: i64,
    /// Always terminal.
    status: TurnState,
    final_message: Option<String>,
    final_text_recovered: bool,
    denied_requests: u32,
    error: Option<Value>,
    created_at_ms: i64,
    started_at_ms: Option<i64>,
    completed_at_ms: i64,
    usage: Option<Value>,
}

/// What ended an execution, beyond what it recorded while it ran.
pub(super) struct Ending {
    pub(super) status: TurnState,
    pub(super) final_message: Option<String>,
    pub(super) final_text_recovered: bool,
    pub(super) error: Option<Value>,
}

impl Ending {
    /// An ending without a body or an error, as a cancel is.
    pub(super) const fn bare(status: TurnState) -> Self {
        Self {
            status,
            final_message: None,
            final_text_recovered: false,
            error: None,
        }
    }
}

impl FrozenResult {
    /// The result `running` becomes. What it recorded moves into the result
    /// rather than being copied: the execution is never read again.
    pub(super) fn new(execution_seq: i64, running: &mut RunningExecution, ending: Ending) -> Self {
        Self {
            execution_seq,
            status: ending.status,
            final_message: ending.final_message,
            final_text_recovered: ending.final_text_recovered,
            denied_requests: running.denied_requests(),
            error: ending.error,
            created_at_ms: running.created_at_ms,
            started_at_ms: running.started_at_ms,
            completed_at_ms: now_ms(),
            usage: running.usage.take(),
        }
    }

    /// A completed result for render tests.
    #[cfg(test)]
    pub fn completed(execution_seq: i64, final_message: &str) -> Self {
        Self {
            execution_seq,
            status: TurnState::Completed,
            final_message: Some(final_message.to_owned()),
            final_text_recovered: false,
            denied_requests: 0,
            error: None,
            created_at_ms: 0,
            started_at_ms: Some(0),
            completed_at_ms: 1,
            usage: None,
        }
    }

    pub const fn execution_seq(&self) -> i64 {
        self.execution_seq
    }

    pub const fn status(&self) -> TurnState {
        self.status
    }

    pub fn final_message(&self) -> Option<&str> {
        self.final_message.as_deref()
    }

    /// The provider's result carried no text, and it was recovered from the
    /// assistant messages streamed during the execution instead.
    pub const fn final_text_recovered(&self) -> bool {
        self.final_text_recovered
    }

    /// Approvals denied during the execution, by any reviewer.
    pub const fn denied_requests(&self) -> u32 {
        self.denied_requests
    }

    pub const fn error(&self) -> Option<&Value> {
        self.error.as_ref()
    }

    pub const fn created_at_ms(&self) -> i64 {
        self.created_at_ms
    }

    pub const fn started_at_ms(&self) -> Option<i64> {
        self.started_at_ms
    }

    pub const fn completed_at_ms(&self) -> i64 {
        self.completed_at_ms
    }

    pub const fn usage(&self) -> Option<&Value> {
        self.usage.as_ref()
    }
}
