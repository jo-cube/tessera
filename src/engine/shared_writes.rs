//! Writes an operation makes to memory that other threads of the engine
//! also use, counted on the calling thread. Each such write can move a
//! cache line between cores, so these counts bound how well an operation
//! scales with cores. A lock acquisition counts once (its release writes
//! the same line). Counted only with the `diagnostics` feature; otherwise
//! [`note`] does nothing.

/// Where a counted write lands.
#[derive(Clone, Copy)]
pub(crate) enum Scope {
    /// An engine-wide atomic, lock word or reference count.
    Global,
    /// One partition's lock, gate, write queue or charge mirror.
    Partition,
    /// One of several stripes or shards, chosen by thread or key.
    Striped,
}

/// Records `count` writes in `scope` made by this thread.
#[inline]
pub(crate) fn note(scope: Scope, count: u64) {
    #[cfg(feature = "diagnostics")]
    WRITES.with(|writes| {
        let mut sum = writes.get();
        match scope {
            Scope::Global => sum.global += count,
            Scope::Partition => sum.partition += count,
            Scope::Striped => sum.striped += count,
        }
        writes.set(sum);
    });
    #[cfg(not(feature = "diagnostics"))]
    let _ = (scope, count);
}

/// Shared-memory writes this thread has made, by [`Scope`]. Subtract two
/// samples taken around one operation to get its own.
#[cfg(feature = "diagnostics")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SharedWrites {
    /// To engine-wide atomics, lock words and reference counts.
    pub global: u64,
    /// To one partition's lock, gate, write queue or charge mirror.
    pub partition: u64,
    /// To one of several stripes or shards.
    pub striped: u64,
}

#[cfg(feature = "diagnostics")]
impl std::ops::Sub for SharedWrites {
    type Output = Self;
    fn sub(self, earlier: Self) -> Self {
        Self {
            global: self.global - earlier.global,
            partition: self.partition - earlier.partition,
            striped: self.striped - earlier.striped,
        }
    }
}

#[cfg(feature = "diagnostics")]
thread_local! {
    static WRITES: std::cell::Cell<SharedWrites> = const {
        std::cell::Cell::new(SharedWrites { global: 0, partition: 0, striped: 0 })
    };
}

/// This thread's counts so far.
#[cfg(feature = "diagnostics")]
pub(super) fn this_thread() -> SharedWrites {
    WRITES.with(std::cell::Cell::get)
}
