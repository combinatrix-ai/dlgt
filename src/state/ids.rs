use anyhow::{Context, Result, bail};

use super::{Store, now_ms};
use crate::error::{Code, WithCode};
use crate::protocol::SessionRecord;

impl Store {
    pub fn rekey_session(&self, from: &str, to: &str) -> Result<()> {
        if from == to {
            return self
                .state
                .borrow()
                .sessions
                .contains_key(from)
                .then_some(())
                .context("session not found")
                .code(Code::NotFound);
        }

        let mut state = self.state.borrow_mut();
        if state
            .sessions
            .get(to)
            .is_some_and(|session| !session.record.state.is_terminal())
        {
            bail!("active session id already exists: {to}");
        }
        // Retained events are append-only. Pre-bind events recorded against an
        // internal launch ID stay exactly as they were written and are never
        // published; the canonical timeline is materialized at bind time.
        let replaced = state.sessions.remove(to);
        let mut session = state
            .sessions
            .remove(from)
            .context("session not found")
            .code(Code::NotFound)?;
        if let Some(replaced) = replaced {
            session.record.created_at_ms = session
                .record
                .created_at_ms
                .min(replaced.record.created_at_ms);
            // Resuming a retained provider conversation continues one logical
            // Session. Adopt its immutable identity so cursors, messages, and
            // retention floors survive the replacement process, and retire
            // the launch identity that was only ever a placeholder.
            let launch_uid = std::mem::replace(&mut session.uid, replaced.uid.clone());
            if let Some(launched) = state.messages.remove(&launch_uid) {
                state
                    .messages
                    .entry(session.uid.clone())
                    .or_default()
                    .absorb(launched);
            }
            state.requests.remove(&launch_uid);
            state.cursors.forget(&launch_uid);
            state.evicted_result_seq.remove(&launch_uid);
            state
                .uid_index
                .retain(|_, uid| uid.as_str() != launch_uid.as_str());
        }
        to.clone_into(&mut session.record.id);
        session.record.updated_at_ms = now_ms();
        // The pre-rekey ID stays resolvable for the daemon lifetime so a
        // concurrent cursor keeps addressing the same logical Session.
        state.uid_index.insert(to.to_owned(), session.uid.clone());
        state.uid_index.insert(from.to_owned(), session.uid.clone());
        state.sessions.insert(to.to_owned(), session);

        for turn in state.turns.values_mut() {
            if turn.session_id == from {
                to.clone_into(&mut turn.session_id);
            }
        }
        Ok(())
    }

    /// Reserve a provider conversation before launching a replacement runtime.
    /// This closes the check/launch race between concurrent `--resume` calls.
    pub fn reserve_provider_session(&self, provider_ref: &str, session_id: &str) -> bool {
        let mut state = self.state.borrow_mut();
        if state.provider_reservations.contains_key(provider_ref)
            || state
                .sessions
                .get(provider_ref)
                .is_some_and(|session| !session.record.state.is_terminal())
        {
            return false;
        }
        state
            .provider_reservations
            .insert(provider_ref.to_owned(), session_id.to_owned());
        true
    }

    pub fn release_provider_session(&self, provider_ref: &str, session_id: &str) {
        let mut state = self.state.borrow_mut();
        if state
            .provider_reservations
            .get(provider_ref)
            .map(String::as_str)
            == Some(session_id)
        {
            state.provider_reservations.remove(provider_ref);
        }
    }

    /// The Session's current key for `session_id`, which may be an ID it had
    /// before a provider rotation. Work that captured the old ID, such as an
    /// answer receipt, still finds its Session.
    pub(super) fn session_key(&self, session_id: &str) -> String {
        let state = self.state.borrow();
        if state.sessions.contains_key(session_id) {
            return session_id.to_owned();
        }
        state
            .uid_index
            .get(session_id)
            .and_then(|uid| state.sessions.values().find(|session| session.uid == *uid))
            .map_or_else(
                || session_id.to_owned(),
                |session| session.record.id.clone(),
            )
    }

    pub fn get_session(&self, selector: &str) -> Option<SessionRecord> {
        let state = self.state.borrow();
        if let Some(session) = state.sessions.get(selector) {
            return Some(session.record.clone());
        }
        // A public ID the Session had before Claude rotated it still
        // addresses it. Internal launch IDs were never published.
        if !selector.starts_with("internal:")
            && let Some(uid) = state.uid_index.get(selector)
            && let Some(session) = state.sessions.values().find(|session| session.uid == *uid)
        {
            return Some(session.record.clone());
        }
        state
            .sessions
            .values()
            .filter(|session| {
                session.record.alias == selector && !session.record.state.is_terminal()
            })
            .max_by_key(|session| session.record.created_at_ms)
            .map(|session| session.record.clone())
    }

    pub fn list_sessions(&self) -> Vec<SessionRecord> {
        let mut sessions = self
            .state
            .borrow()
            .sessions
            .values()
            .map(|session| session.record.clone())
            .collect::<Vec<_>>();
        sessions.sort_by_key(|session| std::cmp::Reverse(session.created_at_ms));
        sessions
    }

    /// Immutable internal identity for any public Session ID or alias,
    /// including identities this daemon has already rekeyed away from.
    pub fn session_uid(&self, selector: &str) -> Option<String> {
        let state = self.state.borrow();
        if let Some(session) = state.sessions.get(selector) {
            return Some(session.uid.clone());
        }
        if let Some(uid) = state.uid_index.get(selector) {
            return Some(uid.clone());
        }
        drop(state);
        self.get_session(selector).and_then(|session| {
            self.state
                .borrow()
                .sessions
                .get(&session.id)
                .map(|s| s.uid.clone())
        })
    }

    pub fn session_for_uid(&self, uid: &str) -> Option<SessionRecord> {
        self.state
            .borrow()
            .sessions
            .values()
            .find(|session| session.uid == uid)
            .map(|session| session.record.clone())
    }
}
