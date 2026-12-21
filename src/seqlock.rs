//! A version that lets readers notice a change made beside them instead of
//! keeping it out: the writer makes it odd, changes the data and makes it
//! even again; a reader repeats what it read if the version moved meanwhile.
//! Readers write nothing. The data itself is atomic, so a read that is thrown
//! away was still a read of values that had been stored there.
use std::sync::atomic::{AtomicU64, Ordering, fence};

#[derive(Debug, Default)]
pub(crate) struct SeqLock(AtomicU64);

impl SeqLock {
    #[cfg(test)]
    pub(crate) fn at(version: u64) -> Self {
        Self(AtomicU64::new(version))
    }

    /// Begins a change. Changes must not overlap: the caller is the only
    /// writer of the data.
    #[inline]
    pub(crate) fn begin(&self) {
        let version = self.0.load(Ordering::Relaxed);
        debug_assert!(version.is_multiple_of(2), "changes do not overlap");
        self.0.store(version + 1, Ordering::Relaxed);
        // Whoever reads a value stored from here on sees the odd version.
        fence(Ordering::Release);
    }

    #[inline]
    pub(crate) fn end(&self) {
        self.end_cycle(1);
    }

    /// When the change number also selects a circular log entry, keep
    /// the next slot in order even if the counter wraps mid-cycle.
    #[inline]
    pub(crate) fn end_cycle(&self, slots: u64) {
        let version = self.0.load(Ordering::Relaxed);
        let next = version.wrapping_add(1);
        let wrapped = 2 * ((1u64 << 63) % slots);
        self.0
            .store(if next == 0 { wrapped } else { next }, Ordering::Release);
    }

    /// The version as the writer left it, odd during a change.
    #[inline]
    pub(crate) fn version(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// The version between two changes, waiting for a change under way.
    #[inline]
    pub(crate) fn stable(&self) -> u64 {
        let version = self.0.load(Ordering::Acquire);
        if version.is_multiple_of(2) {
            version
        } else {
            self.wait()
        }
    }

    #[cold]
    fn wait(&self) -> u64 {
        let mut turns = 0u32;
        loop {
            // A change takes well under a microsecond unless its thread lost
            // its core, which then needs one to go on.
            if turns < 128 {
                std::hint::spin_loop();
            } else {
                std::thread::yield_now();
            }
            turns = turns.saturating_add(1);
            let version = self.0.load(Ordering::Acquire);
            if version.is_multiple_of(2) {
                return version;
            }
        }
    }

    /// Whether everything read since [`stable`](Self::stable) returned
    /// `version` belongs to that version.
    #[inline]
    pub(crate) fn unchanged(&self, version: u64) -> bool {
        fence(Ordering::Acquire);
        self.0.load(Ordering::Relaxed) == version
    }
}

#[test]
fn readers_notice_a_change_across_version_rollover() {
    let lock = SeqLock::at(u64::MAX - 1);
    let before = lock.stable();
    lock.begin();
    assert!(!lock.unchanged(before));
    lock.end();
    assert_eq!(lock.stable(), 0);
    assert!(!lock.unchanged(before));
}
