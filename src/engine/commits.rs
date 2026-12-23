//! When writes become visible.
//!
//! A writer holds the locks of its partitions, adds its records to their
//! tables, where no reader looks yet, and then commits: all its partitions
//! get one entry with the same commit number, saying up to which sequence
//! number their tables may be read. Readers take no lock and write nothing:
//!
//! - A point read takes the newest entry of its partition.
//! - A read of several partitions loads the commit counter and takes from
//!   each partition the newest entry not above it. That is one cut: it holds
//!   every commit up to that number and nothing of a later one.
//!
//! The log of a partition is closed from before its writer draws the number
//! until its entry is in. Whoever saw the number therefore finds the entry,
//! or a closed log, and waits for a few stores, never for the insertion.
use std::sync::atomic::{AtomicU64, Ordering};

use super::{Core, PartWriteGuard, SEQUENCES, Scope, shared_writes};
use crate::seqlock::SeqLock;

/// Commits a log remembers. A reader starts again if it was held up between
/// two partitions for as long as the second took to make this many.
const KEPT: u64 = 7;

/// The number of the last commit, on a cache line of its own.
#[repr(align(128))]
#[derive(Default)]
pub(super) struct Counter(AtomicU64);

/// A partition's last commits: number and last sequence number of each. The
/// count of changes to the log also says where its newest entry is. One
/// cache line, or two of the small ones.
#[repr(align(128))]
#[derive(Default)]
pub(super) struct Log {
    changes: SeqLock,
    entries: [[AtomicU64; 2]; KEPT as usize],
}

impl Log {
    /// Makes sequence numbers up to `seq` visible in an engine no reader has
    /// yet.
    pub(super) fn start_at(&self, seq: u64) {
        for [number, bound] in &self.entries {
            number.store(0, Ordering::Relaxed);
            bound.store(seq, Ordering::Relaxed);
        }
    }

    /// The entry `age` changes before the newest at `version`.
    #[inline]
    fn entry(&self, version: u64, age: u64) -> &[AtomicU64; 2] {
        &self.entries[((version / 2 + 2 * KEPT - 1 - age) % KEPT) as usize]
    }

    /// The last sequence number of the newest commit.
    #[inline]
    pub(super) fn latest(&self) -> u64 {
        loop {
            let version = self.changes.stable();
            let seq = self.entry(version, 0)[1].load(Ordering::Relaxed);
            if self.changes.unchanged(version) {
                return seq;
            }
        }
    }

    /// The last sequence number of the newest commit up to `number`, unless
    /// newer ones have replaced it.
    #[inline]
    fn at(&self, number: u64) -> Option<u64> {
        loop {
            let version = self.changes.stable();
            let seq = (0..KEPT).find_map(|age| {
                let [entry, seq] = self.entry(version, age);
                (entry.load(Ordering::Relaxed) <= number).then(|| seq.load(Ordering::Relaxed))
            });
            if self.changes.unchanged(version) {
                return seq;
            }
        }
    }
}

impl Counter {
    /// Commits the writes of `parts`, each a partition's log and its last
    /// sequence number, as one. The caller holds the partitions' locks.
    pub(super) fn commit<'l>(&self, parts: impl Iterator<Item = (&'l Log, u64)> + Clone) {
        for (log, _) in parts.clone() {
            log.changes.begin();
        }
        // Release: whoever loads the new number sees these logs closed.
        let number = self.0.fetch_add(1, Ordering::AcqRel) + 1;
        for (log, seq) in parts {
            // `begin` counted half a change.
            let oldest = log.entry(log.changes.version() - 1, KEPT - 1);
            oldest[0].store(number, Ordering::Relaxed);
            oldest[1].store(seq, Ordering::Relaxed);
            log.changes.end_cycle(KEPT);
        }
    }

    /// Calls `set` for each of `logs` in turn with the last sequence number
    /// one cut holds of it, perhaps several times, the last call counting.
    #[inline]
    pub(super) fn cut<'l>(
        &self,
        logs: impl Iterator<Item = &'l Log> + Clone,
        mut set: impl FnMut(usize, u64),
    ) {
        'cut: loop {
            let number = self.0.load(Ordering::Acquire);
            for (i, log) in logs.clone().enumerate() {
                match log.at(number) {
                    Some(seq) => set(i, seq),
                    None => continue 'cut,
                }
            }
            return;
        }
    }
}

impl Core {
    /// Reserve the whole range or leave the counter unchanged. Writers
    /// holding disjoint partitions can race for the last numbers.
    pub(super) fn try_alloc_seqs(&self, count: u64) -> Option<u64> {
        debug_assert!(count > 0);
        let previous = self
            .writes
            .last_seq
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |old| {
                old.checked_add(count)
            })
            .ok()?;
        shared_writes::note(Scope::Global, 1);
        Some(previous + 1)
    }

    pub(super) fn alloc_seqs(&self, count: u64) -> u64 {
        self.try_alloc_seqs(count).expect(SEQUENCES)
    }

    pub(super) fn current_seq(&self) -> u64 {
        self.writes.last_seq.load(Ordering::Acquire)
    }

    /// Makes what was written to `parts`, up to the sequence number given for
    /// each, visible at once. The caller holds their write locks and has not
    /// yet answered for any of the writes.
    pub(super) fn commit(&self, parts: impl Iterator<Item = (usize, u64)> + Clone) {
        shared_writes::note(Scope::Global, 1);
        self.commits
            .commit(parts.map(|(p, seq)| (&self.partitions[p].commits, seq)));
    }

    /// [`commit`](Self::commit) for all that was written to `parts`.
    pub(super) fn commit_parts(&self, parts: &[usize], guards: &[PartWriteGuard<'_>]) {
        self.commit(
            parts
                .iter()
                .zip(guards)
                .map(|(&p, part)| (p, part.last_seq)),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(counter: &Counter, logs: &[Log]) -> Vec<u64> {
        let mut seqs = vec![0; logs.len()];
        counter.cut(logs.iter(), |i, seq| seqs[i] = seq);
        seqs
    }

    #[test]
    fn the_latest_commit_stays_visible_across_version_rollover() {
        let log = Log {
            changes: SeqLock::at(u64::MAX - 1 - 2 * KEPT),
            ..Log::default()
        };
        let counter = Counter::default();
        for n in 1..=3 * KEPT {
            counter.commit([(&log, n)].into_iter());
            assert_eq!(log.latest(), n);
            for age in 0..KEPT.min(n) {
                assert_eq!(log.at(n - age), Some(n - age));
            }
        }
    }

    #[test]
    fn a_log_answers_for_its_last_commits_and_no_others() {
        let (counter, log) = (Counter::default(), Log::default());
        log.start_at(3);
        assert_eq!((log.latest(), log.at(0)), (3, Some(3)));
        for number in 1..=20 {
            counter.commit([(&log, 10 * number)].into_iter());
            assert_eq!(log.latest(), 10 * number);
            for old in 0..=number {
                let kept = (old + KEPT > number).then_some(if old == 0 { 3 } else { 10 * old });
                assert_eq!(log.at(old), kept, "{old} of {number}");
            }
        }
    }

    /// A cut taken while a commit is at any of its steps holds all of it or
    /// nothing.
    #[test]
    fn a_cut_holds_whole_commits() {
        let logs: [Log; 3] = Default::default();
        let counter = Counter::default();
        std::thread::scope(|scope| {
            let (logs, counter) = (&logs, &counter);
            scope.spawn(move || {
                for seq in 1..=200_000u64 {
                    // All logs, or the first two in turn between them.
                    let some = if seq % 3 == 0 { 0..3 } else { 0..2 };
                    counter.commit(logs[some].iter().map(move |log| (log, seq)));
                }
            });
            for _ in 0..2 {
                scope.spawn(|| {
                    let mut last = vec![0; 3];
                    while last[0] < 200_000 {
                        let now = cut(counter, logs);
                        assert_eq!(now[0], now[1]);
                        assert_eq!(now[2], now[0] / 3 * 3, "{now:?}");
                        assert!(now[0] >= last[0]);
                        last = now;
                    }
                });
            }
        });
    }
}
