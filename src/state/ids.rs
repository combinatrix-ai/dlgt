use std::collections::HashMap;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use super::{MemoryState, Store, StoredSession, now_ms};
use crate::error::fail;
use crate::lifecycle::Generation;
use crate::protocol::SessionRecord;

/// A Session's identity for the daemon's lifetime. Public Session IDs rotate
/// when Claude reports a new provider session, so everything a Session owns
/// is keyed by this instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Deserialize, Serialize)]
pub struct SessionKey(u64);

/// Every public Session ID this daemon has published, including launch IDs
/// and IDs a Session rotated away from, to the Session it names.
///
/// Nothing is ever removed, and no ID moves to another Session: a launch
/// that resumes the retained Session holding an ID continues under that
/// Session's key instead.
#[derive(Default)]
pub(super) struct IdIndex {
    ids: HashMap<String, SessionKey>,
    /// Launches that resumed a retained Session, to the Session they became.
    resumed: HashMap<SessionKey, SessionKey>,
    issued: u64,
}

impl IdIndex {
    fn issue(&mut self, id: &str) -> SessionKey {
        self.issued += 1;
        let key = SessionKey(self.issued);
        self.ids.insert(id.to_owned(), key);
        key
    }

    /// The key the Session `key` continues under. A launch's callbacks keep
    /// the key they captured, so they must still reach the Session it
    /// resumed.
    pub(super) fn current(&self, mut key: SessionKey) -> SessionKey {
        while let Some(&next) = self.resumed.get(&key) {
            key = next;
        }
        key
    }

    fn get(&self, id: &str) -> Option<SessionKey> {
        self.ids.get(id).map(|&key| self.current(key))
    }
}

impl MemoryState {
    /// The Session whose current public ID is `id`.
    fn holder(&self, id: &str) -> Option<(SessionKey, &StoredSession)> {
        let key = self.ids.get(id)?;
        self.sessions
            .get(&key)
            .filter(|session| session.record.id == id)
            .map(|session| (key, session))
    }

    /// A new key for a Session that starts out named `id`.
    pub(super) fn issue_key(&mut self, id: &str) -> Result<SessionKey> {
        if self.ids.get(id).is_some() {
            bail!("session id already exists");
        }
        Ok(self.ids.issue(id))
    }
}

impl Store {
    /// Publish `id` for the Session `key` names while `generation` still owns
    /// it and the Session has not ended: a late rotation from a replaced or
    /// exited process must not rename the Session. An ID the daemon already
    /// published keeps naming its Session. Only an unpublished launch may
    /// bind the ID a retained terminal Session holds, which resumes it: the
    /// launch continues under the retained key with its cursors, messages,
    /// results, and creation time. Returns the key the Session continues
    /// under.
    pub fn bind_session_id(
        &self,
        key: SessionKey,
        generation: Generation,
        id: &str,
    ) -> Result<SessionKey> {
        let mut state = self.state.borrow_mut();
        let key = state.ids.current(key);
        let Some(session) = state.sessions.get(&key) else {
            fail!(NotFound, "session not found");
        };
        if session.lifecycle.generation() != generation || session.record.state.is_terminal() {
            bail!(
                "Session {} was replaced or ended before its provider ID rotated",
                session.record.id
            );
        }
        if session.record.id == id {
            return Ok(key);
        }
        let unpublished = session.record.id.starts_with("internal:");
        let retained = match state.ids.get(id) {
            Some(named) if named != key => match state.holder(id) {
                Some((retained, holder)) if unpublished && holder.record.state.is_terminal() => {
                    Some(retained)
                }
                _ => bail!("session id already names another Session: {id}"),
            },
            _ => None,
        };
        let Some(retained) = retained else {
            state.ids.ids.insert(id.to_owned(), key);
            if let Some(session) = state.sessions.get_mut(&key) {
                id.clone_into(&mut session.record.id);
                session.record.updated_at_ms = now_ms();
            }
            return Ok(key);
        };
        let (Some(mut launch), Some(previous)) = (
            state.sessions.remove(&key),
            state.sessions.remove(&retained),
        ) else {
            fail!(NotFound, "session not found");
        };
        id.clone_into(&mut launch.record.id);
        launch.record.created_at_ms = launch
            .record
            .created_at_ms
            .min(previous.record.created_at_ms);
        launch.record.updated_at_ms = now_ms();
        state.sessions.insert(retained, launch);
        if let Some(launched) = state.messages.remove(&key) {
            state.messages.entry(retained).or_default().absorb(launched);
        }
        state.requests.remove(&key);
        state.cursors.forget(key);
        state.evicted_result_seq.remove(&key);
        state.ids.resumed.insert(key, retained);
        Ok(retained)
    }

    /// The key the Session `key` continues under.
    pub fn current_key(&self, key: SessionKey) -> SessionKey {
        self.state.borrow().ids.current(key)
    }

    /// Reserve a provider conversation before launching a replacement runtime.
    /// This closes the check/launch race between concurrent `--resume` calls.
    pub fn reserve_provider_session(&self, provider_ref: &str, launch: SessionKey) -> bool {
        let mut state = self.state.borrow_mut();
        if state.provider_reservations.contains_key(provider_ref)
            || state
                .holder(provider_ref)
                .is_some_and(|(_, session)| !session.record.state.is_terminal())
        {
            return false;
        }
        state
            .provider_reservations
            .insert(provider_ref.to_owned(), launch);
        true
    }

    pub fn release_provider_session(&self, provider_ref: &str, launch: SessionKey) {
        let mut state = self.state.borrow_mut();
        if state.provider_reservations.get(provider_ref) == Some(&launch) {
            state.provider_reservations.remove(provider_ref);
        }
    }

    /// The Session a public ID, launch ID, or alias names. An ID the Session
    /// had before Claude rotated it still names it; a launch ID names it only
    /// until it binds a public ID, because launch IDs are never published.
    /// An alias names a launch only once it has bound its public ID.
    pub fn resolve(&self, selector: &str) -> Option<SessionKey> {
        let state = self.state.borrow();
        if let Some(key) = state.ids.get(selector)
            && state.sessions.get(&key).is_some_and(|session| {
                !selector.starts_with("internal:") || session.record.id == selector
            })
        {
            return Some(key);
        }
        state
            .sessions
            .iter()
            .filter(|(_, session)| {
                session.record.alias == selector
                    && !session.record.state.is_terminal()
                    && !session.record.id.starts_with("internal:")
            })
            .max_by_key(|(_, session)| session.record.created_at_ms)
            .map(|(&key, _)| key)
    }

    pub fn session(&self, key: SessionKey) -> Option<SessionRecord> {
        let state = self.state.borrow();
        state
            .sessions
            .get(&state.ids.current(key))
            .map(|session| session.record.clone())
    }

    #[cfg(test)]
    pub fn get_session(&self, selector: &str) -> Option<SessionRecord> {
        self.session(self.resolve(selector)?)
    }

    /// The Session `selector` names, which a test knows exists.
    #[cfg(test)]
    pub fn key(&self, selector: &str) -> SessionKey {
        self.resolve(selector)
            .unwrap_or_else(|| panic!("no Session matches {selector}"))
    }

    pub fn list_sessions(&self) -> Vec<(SessionKey, SessionRecord)> {
        let mut sessions = self
            .state
            .borrow()
            .sessions
            .iter()
            .map(|(&key, session)| (key, session.record.clone()))
            .collect::<Vec<_>>();
        sessions.sort_by_key(|(_, session)| std::cmp::Reverse(session.created_at_ms));
        sessions
    }
}
