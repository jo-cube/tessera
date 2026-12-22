//! What a memory limit asks of the pool: room set aside for each running
//! task, and relief for writers that reach their ceiling.
use super::*;

/// Reserve for what a worker can add, without counting on the inputs
/// going away. The ledger already charges files, cached pages and builder
/// output as they appear. Reservations only gate dispatch.
#[derive(Clone, Copy)]
pub(super) struct Budget {
    pub(super) usable: usize,
    pub(super) piece: usize,
    pub(super) cache: usize,
    pub(super) slot: usize,
}

impl Budget {
    pub(super) fn new(chunks: &ChunkPool, block_size: usize, limit: usize) -> Self {
        let piece = (limit / 48).min(64 << 20);
        // Each page slot also buys one more short rotation before a
        // gather. Give the cache room for repeated updates to meet while
        // still reserving it in full beside every concurrent output.
        let cache = (limit / 32).min(40 << 20);
        let usable = limit - chunks.reserve_limit();
        // The weighted cuts aim for less than twice the mean. Include
        // an open output chunk and scratch before starting any sibling.
        let slot =
            2 * piece + cache + crate::chunk::CHUNK_BYTES + scratch_bytes(block_size, Some(limit));
        Self {
            usable,
            piece,
            cache,
            slot,
        }
    }
}

pub(super) fn scratch_bytes(block_size: usize, limit: Option<usize>) -> usize {
    // Block builder, frame and codec scratch. Oversized blocks and
    // the gather cache have their own charges. Include the key hashes
    // and the filter that briefly coexists with them before publication.
    (512 << 10) + 6 * crate::run::raw_block_cap(block_size) + limit.map_or(0, filter_workspace)
}

pub(super) fn filter_workspace(limit: usize) -> usize {
    (limit / 512).min(1 << 20)
}

impl Core {
    /// Queued copies are outside the ledger. With 256 waiting writers,
    /// keep their combined input charge within one fortieth of the limit.
    /// Larger requests can still write directly from the caller's buffers.
    pub(in crate::engine) fn may_copy_request(&self, charge: usize) -> bool {
        self.memory_limit
            .is_none_or(|limit| charge <= limit / (256 * 40))
    }

    /// One credit step always fits the small-write allowance. Only
    /// larger writes need to divide the available room among partitions.
    pub(in crate::engine) fn needs_large_turn(&self, bytes: usize) -> bool {
        bytes > crate::memtable::credit::STEP
            && self
                .waves
                .budget
                .is_some_and(|budget| bytes > budget.usable / (64 * self.partitions.len()))
    }

    /// Large requests on disjoint partitions must not all spend the same
    /// headroom. Take this turn before queuing or locking any partition.
    pub(in crate::engine) fn large_write(
        &self,
        bytes: usize,
    ) -> Option<std::sync::MutexGuard<'_, ()>> {
        // The turn protects no data, so a writer that panicked left none broken.
        self.needs_large_turn(bytes).then(|| {
            self.waves
                .large
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        })
    }
}

impl Pool {
    /// The caller holds no partition locks. Let already admitted work
    /// finish before spending a rotation or an extra pass. Return the
    /// charge at refusal, or `None` to retry admission under partition locks.
    pub(in crate::engine) fn relieve(
        &self,
        core: &Core,
        ceiling: usize,
        delete: bool,
    ) -> Result<Option<usize>, UpdateError> {
        let _witness = Witness(self, core);
        let _turn = self.relief.lock().unwrap_or_else(PoisonError::into_inner);
        let used = || core.chunks.ledger().totals().used();
        let drain = |seal, reclaim| {
            let mut s = self.lock();
            if !s.failed() {
                s.unpark();
                if seal {
                    s.planner.seal_wave();
                }
                if reclaim {
                    s.planner.reclaim();
                }
                self.work.notify_one();
            }
            while !s.is_idle() && !s.stop && !core.is_closing() && !s.failed() && used() >= ceiling
            {
                #[cfg(test)]
                {
                    crate::ledger::Ledger::note_wait();
                    if let Some(tx) = self.on_memory_wait.lock().unwrap().take() {
                        tx.send(()).unwrap();
                    }
                }
                s = usable(self.done.wait(s));
            }
            // Sample while the scheduler still excludes new claims. A
            // later sample could include a build we never waited for.
            let charge = used();
            let blocked = (charge >= ceiling && s.is_idle()).then_some(charge);
            drop(s);
            core.check_writing()?;
            Ok::<_, UpdateError>(blocked)
        };
        let made_room = || -> Result<bool, UpdateError> {
            Ok(drain(false, false)?.is_none() || drain(true, false)?.is_none())
        };
        if used() < ceiling || made_room()? {
            return Ok(None);
        }
        let floor = core.rotation_budget().div_ceil(16);
        if core.freeze_if(|bytes| delete || bytes >= floor).is_some() && made_room()? {
            return Ok(None);
        }
        core.reclaim_buffers(ceiling);
        if used() < ceiling {
            return Ok(None);
        }
        drain(true, true)
    }
}
