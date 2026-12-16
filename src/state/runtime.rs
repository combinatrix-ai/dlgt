use std::sync::Arc;

use super::{SessionKey, State};
use crate::lifecycle::Generation;
use crate::providers::{AgentRuntime, ProviderProjection};

/// The provider process one Session generation runs, and what dlgt carries
/// between its events.
pub struct Runtime {
    generation: Generation,
    /// Set once the provider is ready for prompts. Events can arrive before
    /// that, so the projection exists from the start of the launch.
    handle: Option<Arc<AgentRuntime>>,
    /// Lent out while `with_projection` runs. The handle never leaves with
    /// it: a panic there must reach the Hub's abort with the process still
    /// owned by the Session, not drop it while unwinding.
    projection: Option<ProviderProjection>,
}

/// A ready generation's provider process, as a caller holds it outside the
/// Hub.
#[derive(Clone)]
pub struct LiveRuntime {
    pub generation: Generation,
    pub handle: Arc<AgentRuntime>,
}

impl State {
    /// Give `generation` a projection before its provider starts, so what it
    /// emits while starting has somewhere to land.
    pub fn attach_projection(
        &mut self,
        key: SessionKey,
        generation: Generation,
        projection: ProviderProjection,
    ) {
        if !self.runtime_generation_is_current(key, generation) {
            return;
        }
        let Some(slot) = self.slot_mut(key) else {
            return;
        };
        let previous = slot.runtime.replace(Runtime {
            generation,
            handle: None,
            projection: Some(projection),
        });
        self.retired.extend(previous);
    }

    /// Mark `generation` spawned and ready with `handle` as its process, as
    /// one step: a Session takes prompts exactly while it holds its process.
    /// Refused once the generation lost the Session or its process exited.
    pub fn publish_runtime(
        &mut self,
        key: SessionKey,
        generation: Generation,
        handle: Arc<AgentRuntime>,
    ) -> bool {
        let attached = self
            .slot(key)
            .and_then(|slot| slot.runtime.as_ref())
            .is_some_and(|runtime| runtime.generation == generation);
        if !attached || !self.spawned(key, generation) {
            return false;
        }
        if let Some(runtime) = self.slot_mut(key).and_then(|slot| slot.runtime.as_mut()) {
            runtime.handle = Some(handle);
        }
        self.ready(key, generation);
        true
    }

    /// Hand the process of `generation` to the Hub to drop once the lock is
    /// released: its last handle stops the process group as it goes.
    pub(super) fn retire_runtime(&mut self, key: SessionKey, generation: Generation) {
        let retired = self.slot_mut(key).and_then(|slot| {
            slot.runtime
                .take_if(|runtime| runtime.generation == generation)
        });
        self.retired.extend(retired);
    }

    /// Runtimes left their Session since the last call.
    pub(super) fn take_retired(&mut self) -> Vec<Runtime> {
        std::mem::take(&mut self.retired)
    }

    /// The ready process of the Session's current generation.
    pub fn live_runtime(&self, key: SessionKey) -> Option<LiveRuntime> {
        let runtime = self.slot(key)?.runtime.as_ref()?;
        Some(LiveRuntime {
            generation: runtime.generation,
            handle: Arc::clone(runtime.handle.as_ref()?),
        })
    }

    /// Whether the Session holds a ready provider process.
    pub fn runtime_is_live(&self, key: SessionKey) -> bool {
        self.slot(key)
            .and_then(|slot| slot.runtime.as_ref())
            .is_some_and(|runtime| runtime.handle.is_some())
    }

    /// Whether `generation` still owns the Session and holds its ready
    /// process.
    pub fn runtime_is_current(&self, key: SessionKey, generation: Generation) -> bool {
        self.runtime_generation_is_current(key, generation)
            && self
                .slot(key)
                .and_then(|slot| slot.runtime.as_ref())
                .is_some_and(|runtime| runtime.generation == generation && runtime.handle.is_some())
    }

    /// Every ready provider process, for a shutdown that must stop them all.
    pub fn live_handles(&self) -> Vec<Arc<AgentRuntime>> {
        self.slots
            .values()
            .filter_map(|slot| slot.runtime.as_ref()?.handle.clone())
            .collect()
    }

    pub fn has_live_runtimes(&self) -> bool {
        self.slots.values().any(|slot| {
            slot.runtime
                .as_ref()
                .is_some_and(|runtime| runtime.handle.is_some())
        })
    }

    /// The projection of `generation`, while that generation owns the
    /// Session and its process has not exited.
    pub fn projection(
        &self,
        key: SessionKey,
        generation: Generation,
    ) -> Option<&ProviderProjection> {
        if !self.runtime_generation_is_current(key, generation) {
            return None;
        }
        self.slot(key)?
            .runtime
            .as_ref()
            .filter(|runtime| runtime.generation == generation)?
            .projection
            .as_ref()
    }

    pub fn projection_mut(
        &mut self,
        key: SessionKey,
        generation: Generation,
    ) -> Option<&mut ProviderProjection> {
        self.runtime_mut(key, generation)?.projection.as_mut()
    }

    /// Run `f` on the Session together with the part of `generation`'s
    /// projection that `pick` selects. `f` changes the Session through
    /// `State` while it holds the projection, so the projection leaves its
    /// runtime for the duration; the process handle stays in the slot.
    pub fn with_projection<P, R>(
        &mut self,
        key: SessionKey,
        generation: Generation,
        pick: fn(&mut ProviderProjection) -> Option<&mut P>,
        f: impl FnOnce(&mut Self, &mut P) -> R,
    ) -> Option<R> {
        let mut projection = self.runtime_mut(key, generation)?.projection.take()?;
        let result = pick(&mut projection).map(|part| f(self, part));
        // A runtime `f` retired or replaced takes no projection back.
        if let Some(runtime) = self.runtime_mut(key, generation)
            && runtime.projection.is_none()
        {
            runtime.projection = Some(projection);
        }
        result
    }

    /// The runtime of `generation`, while that generation owns the Session.
    fn runtime_mut(&mut self, key: SessionKey, generation: Generation) -> Option<&mut Runtime> {
        if !self.runtime_generation_is_current(key, generation) {
            return None;
        }
        self.slot_mut(key)?
            .runtime
            .as_mut()
            .filter(|runtime| runtime.generation == generation)
    }
}
