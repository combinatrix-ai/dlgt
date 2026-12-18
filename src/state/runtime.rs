use std::sync::Arc;

use super::{GenLease, SessionKey, State};
use crate::lifecycle::{Generation, Lifecycle};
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
/// Hub, with the lease every change it makes for that generation goes
/// through.
#[derive(Clone)]
pub struct LiveRuntime {
    pub lease: GenLease,
    pub handle: Arc<AgentRuntime>,
}

impl State {
    /// Give the generation `lease` names a projection before its provider
    /// starts, so what it emits while starting has somewhere to land.
    pub fn attach_projection(&mut self, lease: GenLease, projection: ProviderProjection) {
        if !self.is_current(lease) {
            return;
        }
        let Some(slot) = self.slot_mut(lease.key) else {
            return;
        };
        let previous = slot.runtime.replace(Runtime {
            generation: lease.generation,
            handle: None,
            projection: Some(projection),
        });
        self.retire(lease.key, previous);
    }

    /// Mark the generation `lease` names spawned and ready with `handle` as
    /// its process, as one step: a Session takes prompts exactly while it
    /// holds its process. Refused once the generation lost the Session or
    /// its process exited.
    pub fn publish_runtime(&mut self, lease: GenLease, handle: Arc<AgentRuntime>) -> bool {
        let attached = self
            .slot(lease.key)
            .and_then(|slot| slot.runtime.as_ref())
            .is_some_and(|runtime| runtime.generation == lease.generation);
        if !attached || !self.spawned(lease) {
            return false;
        }
        if let Some(runtime) = self.runtime_mut(lease) {
            runtime.handle = Some(handle);
        }
        self.ready(lease);
        true
    }

    /// Hand the process of the generation `lease` names to the Hub to drop
    /// once the lock is released: its last handle stops the process group as
    /// it goes.
    pub(super) fn retire_runtime(&mut self, lease: GenLease) {
        let retired = self.slot_mut(lease.key).and_then(|slot| {
            slot.runtime
                .take_if(|runtime| runtime.generation == lease.generation)
        });
        self.retire(lease.key, retired);
    }

    /// Hand a runtime that left the Session `key` names to the Hub to drop
    /// once the lock is released. Leaving is an observable change on its
    /// own, whatever else the same step changes: a restart waits for the old
    /// process to go.
    pub(super) fn retire(&mut self, key: SessionKey, runtime: Option<Runtime>) {
        if let Some(runtime) = runtime {
            self.retired.push(runtime);
            self.changed(key);
        }
    }

    /// Runtimes left their Session since the last call.
    pub(super) fn take_retired(&mut self) -> Vec<Runtime> {
        std::mem::take(&mut self.retired)
    }

    /// The ready process of the Session's current generation, leased to the
    /// operation that takes it.
    pub fn live_runtime(&self, key: SessionKey) -> Option<LiveRuntime> {
        let lease = self.gen_lease(key)?;
        let runtime = self.runtime(lease)?;
        Some(LiveRuntime {
            lease,
            handle: Arc::clone(runtime.handle.as_ref()?),
        })
    }

    /// Whether the Session holds a ready provider process.
    pub fn runtime_is_live(&self, key: SessionKey) -> bool {
        self.slot(key)
            .and_then(|slot| slot.runtime.as_ref())
            .is_some_and(|runtime| runtime.handle.is_some())
    }

    /// Whether the generation `lease` names still owns the Session and holds
    /// its ready process.
    pub fn runtime_is_current(&self, lease: GenLease) -> bool {
        self.runtime(lease)
            .is_some_and(|runtime| runtime.handle.is_some())
    }

    /// The lifecycle of the Session, while the generation `lease` names owns
    /// it.
    pub fn lifecycle_of(&self, lease: GenLease) -> Option<&Lifecycle> {
        self.slot(lease.key)
            .map(|slot| &slot.lifecycle)
            .filter(|lifecycle| lifecycle.generation() == lease.generation)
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

    /// The projection of the generation `lease` names, while that
    /// generation owns the Session and its process has not exited.
    pub fn projection(&self, lease: GenLease) -> Option<&ProviderProjection> {
        self.runtime(lease)?.projection.as_ref()
    }

    pub fn projection_mut(&mut self, lease: GenLease) -> Option<&mut ProviderProjection> {
        self.runtime_mut(lease)?.projection.as_mut()
    }

    /// Run `f` on the Session together with the part of the projection of
    /// the generation `lease` names that `pick` selects. `f` changes the
    /// Session through `State` while it holds the projection, so the
    /// projection leaves its runtime for the duration; the process handle
    /// stays in the slot.
    pub fn with_projection<P, R>(
        &mut self,
        lease: GenLease,
        pick: fn(&mut ProviderProjection) -> Option<&mut P>,
        f: impl FnOnce(&mut Self, &mut P) -> R,
    ) -> Option<R> {
        let mut projection = self.runtime_mut(lease)?.projection.take()?;
        let result = pick(&mut projection).map(|part| f(self, part));
        // A runtime `f` retired or replaced takes no projection back.
        if let Some(runtime) = self.runtime_mut(lease)
            && runtime.projection.is_none()
        {
            runtime.projection = Some(projection);
        }
        result
    }

    /// The runtime of the generation `lease` names, while that generation
    /// owns the Session.
    fn runtime(&self, lease: GenLease) -> Option<&Runtime> {
        if !self.is_current(lease) {
            return None;
        }
        self.slot(lease.key)?
            .runtime
            .as_ref()
            .filter(|runtime| runtime.generation == lease.generation)
    }

    fn runtime_mut(&mut self, lease: GenLease) -> Option<&mut Runtime> {
        if !self.is_current(lease) {
            return None;
        }
        self.slot_mut(lease.key)?
            .runtime
            .as_mut()
            .filter(|runtime| runtime.generation == lease.generation)
    }
}
