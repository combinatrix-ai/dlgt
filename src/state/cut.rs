use anyhow::Result;

use super::{EVENT_RETENTION, Store};
use crate::cursor::Cursor;
use crate::messages::{MessageBody, MessageLog, MessagePage};
use crate::protocol::{EventRecord, TurnRecord};

impl Store {
    pub fn record_event(&self, session_id: Option<&str>, turn_id: Option<&str>, kind: &str) -> i64 {
        self.record_event_with_retry_attempt(session_id, turn_id, kind, None)
    }

    pub fn record_provider_retry_event(
        &self,
        session_id: Option<&str>,
        turn_id: Option<&str>,
        attempt: u64,
    ) -> i64 {
        self.record_event_with_retry_attempt(
            session_id,
            turn_id,
            "provider.error.retrying",
            Some(attempt),
        )
    }

    fn record_event_with_retry_attempt(
        &self,
        session_id: Option<&str>,
        turn_id: Option<&str>,
        kind: &str,
        retry_attempt: Option<u64>,
    ) -> i64 {
        let mut state = self.state.borrow_mut();
        state.next_event_seq += 1;
        let seq = state.next_event_seq;
        let scope = session_id.and_then(|id| {
            state
                .sessions
                .get(id)
                .map(|session| session.uid.clone())
                .or_else(|| state.uid_index.get(id).cloned())
        });
        let turn = turn_id.and_then(|id| state.turns.get(id));
        let execution_seq = turn.map(|turn| turn.execution_seq);
        let result_status = turn
            .map(|turn| turn.state)
            .filter(|state| state.is_terminal());
        state.events.push_back(EventRecord {
            seq,
            session_uid: scope,
            session_id: session_id.map(str::to_owned),
            turn_id: turn_id.map(str::to_owned),
            kind: kind.to_owned(),
            retry_attempt,
            execution_seq,
            result_status,
        });
        while state.events.len() > EVENT_RETENTION {
            if let Some(evicted) = state.events.pop_front() {
                state.evicted_event_seq = state.evicted_event_seq.max(evicted.seq);
            }
        }
        seq
    }

    /// Events after `after`, optionally scoped to one immutable Session UID.
    /// Scoping by UID keeps pre-rekey events readable through the Session's
    /// current address without rewriting what was already published.
    pub fn read_events(&self, uid: Option<&str>, after: i64) -> Vec<EventRecord> {
        self.state
            .borrow()
            .events
            .iter()
            .filter(|event| {
                event.seq > after && uid.is_none_or(|uid| event.session_uid.as_deref() == Some(uid))
            })
            .cloned()
            .collect()
    }

    /// Take the next observation position for a scope.
    pub fn reserve_cursor(&self, scope: &str) -> u64 {
        self.state.borrow_mut().cursors.reserve(scope)
    }

    /// Bind a reserved position to the watermarks it stands for.
    pub fn store_cursor(&self, scope: &str, number: u64, cursor: Cursor) {
        self.state.borrow_mut().cursors.store(scope, number, cursor);
    }

    pub fn resolve_cursor(&self, scope: &str, value: &str) -> Result<Cursor> {
        self.state.borrow().cursors.resolve(scope, value)
    }

    /// Highest lifecycle sequence already dropped by event retention.
    pub fn evicted_event_seq(&self) -> i64 {
        self.state.borrow().evicted_event_seq
    }

    pub fn latest_event_seq(&self) -> i64 {
        self.state.borrow().next_event_seq
    }

    /// Drop one retained result, as result retention eventually does.
    #[cfg(test)]
    pub fn evict_turn_for_test(&self, id: &str) {
        self.state.borrow_mut().turns.remove(id);
    }

    /// Highest execution sequence with a retained terminal result.
    pub fn latest_result_seq(&self, uid: &str) -> i64 {
        let state = self.state.borrow();
        let Some(session_id) = state
            .sessions
            .values()
            .find(|session| session.uid == uid)
            .map(|session| session.record.id.clone())
        else {
            return 0;
        };
        state
            .turns
            .values()
            .filter(|turn| turn.session_id == session_id && turn.state.is_terminal())
            .map(|turn| turn.execution_seq)
            .max()
            .unwrap_or(0)
    }

    /// Terminal results after `after`, oldest first.
    pub fn results_after(&self, uid: &str, after: i64, limit: usize) -> (Vec<TurnRecord>, bool) {
        let state = self.state.borrow();
        let Some(session_id) = state
            .sessions
            .values()
            .find(|session| session.uid == uid)
            .map(|session| session.record.id.clone())
        else {
            return (Vec::new(), false);
        };
        let mut results = state
            .turns
            .values()
            .filter(|turn| {
                turn.session_id == session_id
                    && turn.state.is_terminal()
                    && turn.execution_seq > after
            })
            .cloned()
            .collect::<Vec<_>>();
        results.sort_by_key(|turn| turn.execution_seq);
        let has_more = results.len() > limit;
        results.truncate(limit);
        (results, has_more)
    }

    /// Highest execution sequence whose retained result was evicted.
    pub fn evicted_result_seq(&self, uid: &str) -> i64 {
        self.state
            .borrow()
            .evicted_result_seq
            .get(uid)
            .copied()
            .unwrap_or(0)
    }

    pub fn message_head(&self, uid: &str) -> u64 {
        self.state
            .borrow()
            .messages
            .get(uid)
            .map_or(0, MessageLog::head)
    }

    pub fn messages_after(&self, uid: &str, after: u64, limit: usize) -> MessagePage {
        self.state
            .borrow()
            .messages
            .get(uid)
            .map_or_else(MessagePage::default, |log| log.page_after(after, limit))
    }

    pub fn messages_tail(&self, uid: &str, limit: usize) -> MessagePage {
        self.state
            .borrow()
            .messages
            .get(uid)
            .map_or_else(MessagePage::default, |log| log.tail(limit))
    }

    /// Record a message against the Session's active execution, if any. A
    /// refused approval is counted on that execution's result.
    pub fn append_message(&self, session_id: &str, body: MessageBody) -> Option<u64> {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let mut state = self.state.borrow_mut();
        let session = state.sessions.get(session_id)?;
        let uid = session.uid.clone();
        let turn_id = session.record.active_turn_id.clone();
        let refuses = body.refuses();
        let execution_seq = turn_id.and_then(|id| {
            let turn = state.turns.get_mut(&id)?;
            if refuses && !turn.state.is_terminal() {
                turn.recorded_denials += 1;
                turn.denied_requests = turn
                    .denied_requests
                    .max(turn.recorded_denials.max(turn.provider_denials));
            }
            Some(turn.execution_seq)
        });
        Some(
            state
                .messages
                .entry(uid)
                .or_default()
                .push(execution_seq, body),
        )
    }

    /// Append a message that belongs to a known execution, whatever execution
    /// is active now. A Request's outcome can commit after its execution ended.
    pub fn append_execution_message(
        &self,
        session_id: &str,
        execution_seq: Option<i64>,
        body: MessageBody,
    ) -> Option<u64> {
        let session_id = self.session_key(session_id);
        let session_id = session_id.as_str();
        let Some(execution_seq) = execution_seq else {
            return self.append_message(session_id, body);
        };
        let mut state = self.state.borrow_mut();
        let uid = state.sessions.get(session_id)?.uid.clone();
        if body.refuses()
            && let Some(turn) = state.turns.values_mut().find(|turn| {
                turn.session_id == session_id
                    && turn.execution_seq == execution_seq
                    && !turn.state.is_terminal()
            })
        {
            turn.recorded_denials += 1;
            turn.denied_requests = turn
                .denied_requests
                .max(turn.recorded_denials.max(turn.provider_denials));
        }
        Some(
            state
                .messages
                .entry(uid)
                .or_default()
                .push(Some(execution_seq), body),
        )
    }
}
