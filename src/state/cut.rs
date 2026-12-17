use std::ops::Bound;
use std::sync::Arc;

use anyhow::Result;

use super::{EVENT_RETENTION, ExecLease, ExecutionEntry, FrozenResult, SessionKey, State};
use crate::cursor::Cursor;
use crate::error::fail;
use crate::messages::{MessageBody, MessageLog, MessagePage};
use crate::protocol::EventRecord;

impl State {
    pub fn record_event(
        &mut self,
        key: Option<SessionKey>,
        turn_id: Option<&str>,
        kind: &str,
    ) -> i64 {
        self.record_event_with_retry_attempt(key, turn_id, kind, None)
    }

    /// Record a diagnostic about the execution `lease` names.
    pub fn record_execution_event(&mut self, lease: ExecLease, kind: &str) -> i64 {
        let turn_id = self
            .execution_entry(lease)
            .map(|entry| entry.turn_id.clone());
        self.record_event(Some(lease.key()), turn_id.as_deref(), kind)
    }

    pub fn record_provider_retry_event(
        &mut self,
        key: Option<SessionKey>,
        turn_id: Option<&str>,
        attempt: u64,
    ) -> i64 {
        self.record_event_with_retry_attempt(key, turn_id, "provider.error.retrying", Some(attempt))
    }

    fn record_event_with_retry_attempt(
        &mut self,
        key: Option<SessionKey>,
        turn_id: Option<&str>,
        kind: &str,
        retry_attempt: Option<u64>,
    ) -> i64 {
        self.next_event_seq += 1;
        let seq = self.next_event_seq;
        let session = key.map(|key| self.ids.current(key));
        let slot = session.and_then(|key| self.slots.get(&key));
        let session_id = slot
            .filter(|slot| slot.published)
            .map(|slot| slot.meta.id.clone());
        let hidden_launch = session.is_some() && session_id.is_none();
        let execution = slot
            .zip(turn_id)
            .and_then(|(slot, id)| slot.execution_named(id));
        let execution_seq = execution.map(|(seq, _)| seq);
        let result_status = execution
            .and_then(|(_, entry)| entry.result())
            .map(|result| result.status());
        self.events.push_back(EventRecord {
            seq,
            session,
            session_id,
            turn_id: turn_id.map(str::to_owned),
            kind: kind.to_owned(),
            retry_attempt,
            execution_seq,
            result_status,
        });
        if let Some(slot) = session.and_then(|key| self.slots.get_mut(&key)) {
            slot.latest_event_seq = slot.latest_event_seq.max(seq);
        }
        // Diagnostics and pre-bind launch events are filtered out by `fetch`:
        // neither is observable on its own, though any retention eviction they
        // force is.
        if crate::lifecycle::public_event(kind).is_some() && !hidden_launch {
            self.event_log_changed(session);
        }
        while self.events.len() > EVENT_RETENTION {
            if let Some(evicted) = self.events.pop_front() {
                self.evicted_event_seq = self.evicted_event_seq.max(evicted.seq);
                self.event_log_changed(evicted.session);
            }
        }
        seq
    }

    fn event_log_changed(&mut self, session: Option<SessionKey>) {
        match session {
            Some(key) => self.changed(key),
            None => self.version += 1,
        }
    }

    /// Events after `after`, optionally scoped to one Session. Scoping by
    /// key keeps pre-rekey events readable through the Session's current
    /// address without rewriting what was already published.
    pub fn read_events(&self, key: Option<SessionKey>, after: i64) -> Vec<EventRecord> {
        let key = key.map(|key| self.ids.current(key));
        self.events
            .iter()
            .filter(|event| event.seq > after && key.is_none_or(|key| event.session == Some(key)))
            .cloned()
            .collect()
    }

    // A position names a place in exactly one scope's numbering. These never
    // follow a resume's forward: the launch and the retained Session it
    // continues number their positions independently.

    /// Take the next observation position in `scope`'s numbering.
    pub fn reserve_cursor(&mut self, scope: SessionKey) -> u64 {
        self.cursors.reserve(scope)
    }

    /// Bind a position reserved in `scope` to the watermarks it stands for.
    /// Once a resume forwarded `scope`, the position is refused: storing it
    /// under the forward would replace the retained Session's position of the
    /// same number.
    pub fn store_cursor(&mut self, scope: SessionKey, number: u64, cursor: Cursor) -> Result<()> {
        if self.ids.current(scope) != scope {
            fail!(
                NotFound,
                "session not found: cursor no longer addresses a live Session"
            );
        }
        for evicted in self.cursors.store(scope, number, cursor) {
            self.changed(evicted);
        }
        Ok(())
    }

    pub fn resolve_cursor(&self, scope: SessionKey, value: &str) -> Result<Cursor> {
        self.cursors.resolve(scope, value)
    }

    /// Highest lifecycle sequence already dropped by event retention.
    pub const fn evicted_event_seq(&self) -> i64 {
        self.evicted_event_seq
    }

    pub const fn latest_event_seq(&self) -> i64 {
        self.next_event_seq
    }

    /// Highest lifecycle event sequence recorded for `key`, including hidden
    /// diagnostics.
    pub fn latest_session_event_seq(&self, key: SessionKey) -> i64 {
        self.slot(key).map_or(0, |slot| slot.latest_event_seq)
    }

    /// Drop one retained result, as result retention eventually does.
    #[cfg(test)]
    pub fn evict_turn_for_test(&mut self, id: &str) {
        for slot in self.slots.values_mut() {
            slot.executions.retain(|_, entry| entry.turn_id != id);
        }
    }

    /// Highest execution sequence with a retained result.
    pub fn latest_result_seq(&self, key: SessionKey) -> i64 {
        self.slot(key)
            .and_then(|slot| slot.results().next_back())
            .map_or(0, |result| result.execution_seq())
    }

    /// Results after `after`, oldest first. Readers share each result with
    /// the Session rather than copying its body.
    pub fn results_after(
        &self,
        key: SessionKey,
        after: i64,
        limit: usize,
    ) -> (Vec<Arc<FrozenResult>>, bool) {
        let Some(slot) = self.slot(key) else {
            return (Vec::new(), false);
        };
        let mut results = slot
            .executions
            .range((Bound::Excluded(after), Bound::Unbounded))
            .filter_map(|(_, entry)| entry.result())
            .take(limit.saturating_add(1))
            .cloned()
            .collect::<Vec<_>>();
        let has_more = results.len() > limit;
        results.truncate(limit);
        (results, has_more)
    }

    /// Highest execution sequence whose retained result was evicted.
    pub fn evicted_result_seq(&self, key: SessionKey) -> i64 {
        self.slot(key).map_or(0, |slot| slot.evicted_result_seq)
    }

    pub fn message_head(&self, key: SessionKey) -> u64 {
        self.messages
            .get(&self.ids.current(key))
            .map_or(0, MessageLog::head)
    }

    pub fn messages_after(&self, key: SessionKey, after: u64, limit: usize) -> MessagePage {
        self.messages
            .get(&self.ids.current(key))
            .map_or_else(MessagePage::default, |log| log.page_after(after, limit))
    }

    pub fn messages_tail(&self, key: SessionKey, limit: usize) -> MessagePage {
        self.messages
            .get(&self.ids.current(key))
            .map_or_else(MessagePage::default, |log| log.tail(limit))
    }

    /// Record a message against the Session's active execution, if any. A
    /// refused approval is counted on that execution's result.
    pub fn append_message(&mut self, key: SessionKey, body: MessageBody) -> Option<u64> {
        let key = self.ids.current(key);
        let slot = self.slots.get_mut(&key)?;
        let refuses = body.refuses();
        let active = slot.lifecycle.active().map(|execution| execution.seq);
        let execution_seq = active.and_then(|seq| {
            let entry = slot.executions.get_mut(&seq)?;
            if refuses && let Some(running) = entry.running_mut() {
                running.record_denial();
            }
            Some(seq)
        });
        let position = self
            .messages
            .entry(key)
            .or_default()
            .push(execution_seq, body);
        self.changed(key);
        Some(position)
    }

    /// Append a message that belongs to a known execution, whatever execution
    /// is active now. A Request's outcome can commit after its execution ended.
    pub fn append_execution_message(
        &mut self,
        key: SessionKey,
        execution_seq: Option<i64>,
        body: MessageBody,
    ) -> Option<u64> {
        let Some(execution_seq) = execution_seq else {
            return self.append_message(key, body);
        };
        let key = self.ids.current(key);
        let slot = self.slots.get_mut(&key)?;
        if body.refuses()
            && let Some(running) = slot
                .executions
                .get_mut(&execution_seq)
                .and_then(ExecutionEntry::running_mut)
        {
            running.record_denial();
        }
        let position = self
            .messages
            .entry(key)
            .or_default()
            .push(Some(execution_seq), body);
        self.changed(key);
        Some(position)
    }
}
