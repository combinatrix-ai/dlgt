use std::collections::HashMap;
use std::fmt;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};

use super::{GenLease, SessionSlot, State, now_ms};
use crate::lifecycle::Phase;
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

impl State {
    /// The Session whose current public ID is `id`.
    fn holder(&self, id: &str) -> Option<(SessionKey, &SessionSlot)> {
        let key = self.ids.get(id)?;
        self.slots
            .get(&key)
            .filter(|slot| slot.meta.id == id)
            .map(|slot| (key, slot))
    }

    /// A new key for a Session that starts out named `id`.
    pub(super) fn issue_key(&mut self, id: &str) -> Result<SessionKey> {
        if self.ids.get(id).is_some() {
            bail!("session id already exists");
        }
        Ok(self.ids.issue(id))
    }

    /// Publish `id` for the Session while the generation `lease` names still
    /// owns a bindable phase (`Starting`, `Idle`, or `Active`): a late
    /// rotation from a replaced, restarting, stopping, or ended process must
    /// not rename the Session. An ID the daemon already published keeps
    /// naming its Session. Only an unpublished launch that reserved `id` via
    /// `reserve_provider_session` may bind the ID a retained terminal Session
    /// holds, which resumes it under the retained key with its cursors,
    /// messages, results, and creation time. Returns the lease under the key
    /// the Session continues under.
    pub fn bind_session_id(
        &mut self,
        lease: GenLease,
        id: &str,
    ) -> std::result::Result<GenLease, BindError> {
        let generation = lease.generation;
        let key = self.ids.current(lease.key);
        let Some(slot) = self.slots.get(&key) else {
            return Err(BindError::Stale("session not found".to_owned()));
        };
        let bindable = matches!(
            slot.lifecycle.phase(),
            Phase::Starting { .. } | Phase::Idle | Phase::Active(_)
        );
        if slot.lifecycle.generation() != generation || !bindable {
            return Err(BindError::Stale(format!(
                "Session {} was replaced or ended before its provider ID rotated",
                slot.meta.id
            )));
        }
        let continued = GenLease { key, generation };
        if slot.meta.id == id {
            if !slot.published {
                if let Some(slot) = self.slots.get_mut(&key) {
                    slot.published = true;
                }
                self.changed(key);
            }
            return Ok(continued);
        }
        let unpublished = !slot.published;
        let previous_id = slot.meta.id.clone();
        if self
            .provider_reservations
            .get(id)
            .is_some_and(|&owner| owner != key)
        {
            return Err(BindError::Conflict(format!(
                "provider conversation is already reserved: {id}"
            )));
        }
        let retained = match self.ids.get(id) {
            Some(named) if named != key => match self.holder(id) {
                Some((retained, holder))
                    if unpublished
                        && holder.state().is_terminal()
                        && self.provider_reservations.get(id) == Some(&key) =>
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
                self.ids.ids.remove(&previous_id);
            }
            self.ids.ids.insert(id.to_owned(), key);
            if let Some(slot) = self.slots.get_mut(&key) {
                id.clone_into(&mut slot.meta.id);
                slot.published = true;
                slot.meta.updated_at_ms = now_ms();
            }
            self.changed(key);
            return Ok(continued);
        };
        let (Some(mut launch), Some(previous)) =
            (self.slots.remove(&key), self.slots.remove(&retained))
        else {
            return Err(BindError::Stale("session not found".to_owned()));
        };
        self.ids.ids.remove(&previous_id);
        id.clone_into(&mut launch.meta.id);
        launch.published = true;
        launch.meta.created_at_ms = launch.meta.created_at_ms.min(previous.meta.created_at_ms);
        launch.meta.updated_at_ms = now_ms();
        // The resumed Session keeps the results it retained, ahead of
        // anything the launch ran before it bound the ID.
        let mut executions = previous.executions;
        executions.append(&mut launch.executions);
        launch.executions = executions;
        launch.evicted_result_seq = previous.evicted_result_seq;
        self.slots.insert(retained, launch);
        // A failed process can outlive its Session's end until it exits.
        self.retire(retained, previous.runtime);
        if let Some(launched) = self.messages.remove(&key) {
            self.messages.entry(retained).or_default().absorb(launched);
        }
        self.requests.remove(&key);
        self.cursors.forget(key);
        self.ids.resumed.insert(key, retained);
        self.changed(retained);
        Ok(GenLease {
            key: retained,
            generation,
        })
    }

    /// Whether `key` has bound a public provider-qualified Session ID.
    pub fn is_published(&self, key: SessionKey) -> bool {
        self.slot(key).is_some_and(|slot| slot.published)
    }

    /// The key the Session `key` continues under.
    pub fn current_key(&self, key: SessionKey) -> SessionKey {
        self.ids.current(key)
    }

    /// Reserve a provider conversation before launching a replacement runtime.
    /// This closes the check/launch race between concurrent `--resume` calls.
    pub fn reserve_provider_session(&mut self, provider_ref: &str, launch: SessionKey) -> bool {
        if self.provider_reservations.contains_key(provider_ref)
            || self
                .holder(provider_ref)
                .is_some_and(|(_, slot)| !slot.state().is_terminal())
        {
            return false;
        }
        self.provider_reservations
            .insert(provider_ref.to_owned(), launch);
        true
    }

    pub fn release_provider_session(&mut self, provider_ref: &str, launch: SessionKey) {
        if self.provider_reservations.get(provider_ref) == Some(&launch) {
            self.provider_reservations.remove(provider_ref);
        }
    }

    /// The Session a public ID, launch ID, or alias names. An ID the Session
    /// had before Claude rotated it still names it; a launch ID names it only
    /// until it binds a public ID, because launch IDs are never published.
    /// An alias names a launch only once it has bound its public ID.
    pub fn resolve(&self, selector: &str) -> Option<SessionKey> {
        if let Some(key) = self.ids.get(selector)
            && self.slots.contains_key(&key)
        {
            return Some(key);
        }
        self.slots
            .iter()
            .filter(|(_, slot)| {
                slot.published && slot.meta.alias == selector && !slot.state().is_terminal()
            })
            .max_by_key(|(_, slot)| slot.meta.created_at_ms)
            .map(|(&key, _)| key)
    }

    pub fn session(&self, key: SessionKey) -> Option<SessionRecord> {
        self.slot(key).map(SessionSlot::record)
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
            .slots
            .iter()
            .map(|(&key, slot)| (key, slot.record()))
            .collect::<Vec<_>>();
        sessions.sort_by_key(|(_, session)| std::cmp::Reverse(session.created_at_ms));
        sessions
    }
}
