use std::collections::HashMap;
use std::fmt;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use super::{MemoryState, Store, StoredSession, now_ms};
use crate::lifecycle::{Generation, Phase};
use crate::protocol::SessionRecord;

/// Why publishing a provider Session ID was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BindError {
    /// The generation no longer owns an active bindable phase (replaced,
    /// restarting, stopping, or already terminal): safe to ignore as a late
    /// event.
    Stale(String),
    /// The owning generation reported an ID that already belongs to another
    /// Session and was not reserved for a resume merge.
    Conflict(String),
}

impl fmt::Display for BindError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stale(message) | Self::Conflict(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for BindError {}

/// A Session's identity for the daemon's lifetime. Public Session IDs rotate
/// when Claude reports a new provider session, so everything a Session owns
/// is keyed by this instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Deserialize, Serialize)]
pub struct SessionKey(u64);

/// Every public Session ID this daemon has published, including IDs a Session
/// rotated away from, to the Session it names. Unpublished launches are
/// indexed temporarily by their launch ID until they bind a public ID, at
/// which point the temporary launch ID is removed. Published IDs are never
/// removed and never move to another Session: a launch that resumes the
/// retained Session holding an ID continues under that Session's key instead.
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
    /// a bindable phase (`Starting`, `Idle`, or `Active`): a late rotation
    /// from a replaced, restarting, stopping, or ended process must not rename
    /// the Session. An ID the daemon already published keeps naming its
    /// Session. Only an unpublished launch that reserved `id` via
    /// `reserve_provider_session` may bind the ID a retained terminal Session
    /// holds, which resumes it under the retained key with its cursors,
    /// messages, results, and creation time. Returns the key the Session
    /// continues under.
    pub fn bind_session_id(
        &self,
        key: SessionKey,
        generation: Generation,
        id: &str,
    ) -> std::result::Result<SessionKey, BindError> {
        let mut state = self.state.borrow_mut();
        let key = state.ids.current(key);
        let Some(session) = state.sessions.get(&key) else {
            return Err(BindError::Stale("session not found".to_owned()));
        };
        let bindable = matches!(
            session.lifecycle.phase(),
            Phase::Starting { .. } | Phase::Idle | Phase::Active(_)
        );
        if session.lifecycle.generation() != generation || !bindable {
            return Err(BindError::Stale(format!(
                "Session {} was replaced or ended before its provider ID rotated",
                session.record.id
            )));
        }
        if session.record.id == id {
            if let Some(session) = state.sessions.get_mut(&key) {
                session.published = true;
            }
            return Ok(key);
        }
        let unpublished = !session.published;
        let previous_id = session.record.id.clone();
        if state
            .provider_reservations
            .get(id)
            .is_some_and(|&owner| owner != key)
        {
            return Err(BindError::Conflict(format!(
                "provider conversation is already reserved: {id}"
            )));
        }
        let retained = match state.ids.get(id) {
            Some(named) if named != key => match state.holder(id) {
                Some((retained, holder))
                    if unpublished
                        && holder.record.state.is_terminal()
                        && state.provider_reservations.get(id) == Some(&key) =>
                {
                    Some(retained)
                }
                _ => {
                    return Err(BindError::Conflict(format!(
                        "session id already names another Session: {id}"
                    )));
                }
            },
            _ => None,
        };
        let Some(retained) = retained else {
            if unpublished {
                // Drop the temporary launch ID once published so it stops
                // resolving, while keeping every published ID append-only.
                state.ids.ids.remove(&previous_id);
            }
            state.ids.ids.insert(id.to_owned(), key);
            if let Some(session) = state.sessions.get_mut(&key) {
                id.clone_into(&mut session.record.id);
                session.published = true;
                session.record.updated_at_ms = now_ms();
            }
            return Ok(key);
        };
        let (Some(mut launch), Some(previous)) = (
            state.sessions.remove(&key),
            state.sessions.remove(&retained),
        ) else {
            return Err(BindError::Stale("session not found".to_owned()));
        };
        state.ids.ids.remove(&previous_id);
        id.clone_into(&mut launch.record.id);
        launch.published = true;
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

    /// Whether `key` has bound a public provider-qualified Session ID.
    pub fn is_published(&self, key: SessionKey) -> bool {
        self.state
            .borrow()
            .session(key)
            .is_some_and(|session| session.published)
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
            && state.sessions.contains_key(&key)
        {
            return Some(key);
        }
        state
            .sessions
            .iter()
            .filter(|(_, session)| {
                session.published
                    && session.record.alias == selector
                    && !session.record.state.is_terminal()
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
