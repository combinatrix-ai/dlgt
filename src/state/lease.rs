use super::SessionKey;
use crate::lifecycle::Generation;

/// Proof that one provider generation owned a Session when an operation, or
/// the provider runtime that holds it, began. Only `State` issues one, so a
/// change made with it after I/O lands on that generation or is refused; it
/// never lands on whichever generation owns the Session by then.
///
/// Generations are unique across the daemon, so a lease is its generation:
/// the key only says where to find it, and a launch's key keeps finding the
/// retained Session that launch resumed.
#[derive(Clone, Copy, Debug)]
pub struct GenLease {
    pub(super) key: SessionKey,
    pub(super) generation: Generation,
}

impl GenLease {
    pub const fn key(self) -> SessionKey {
        self.key
    }
}

impl PartialEq for GenLease {
    fn eq(&self, other: &Self) -> bool {
        self.generation == other.generation
    }
}

impl Eq for GenLease {}

/// Proof that one execution was the active execution of a generation when
/// the operation, or the provider turn that runs it, began.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExecLease {
    pub(super) owner: GenLease,
    pub(super) seq: i64,
}

impl ExecLease {
    pub const fn gen_lease(self) -> GenLease {
        self.owner
    }

    pub const fn key(self) -> SessionKey {
        self.owner.key
    }

    pub const fn seq(self) -> i64 {
        self.seq
    }
}
