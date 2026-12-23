//! Writer admission and accounting of temporary maintenance allocations.
//! Shared sources are charged once; workspace bounds reserve transient room.
//! Maintenance can finish above the budget so it can reclaim writer space.

use super::*;
use crate::ledger::Account;
#[cfg(test)]
use crate::ledger::Ledger;

/// What a writer asks admission for. Deletes whose keyspace holds data may use
/// the engine-wide delete reserve above the writer ceiling.
#[derive(Clone, Copy)]
pub(super) enum WriteKind<'a> {
    /// Put or mixed batch: admitted only below the writer ceiling `W`.
    Put,
    /// Single delete: may use the delete reserve `D` if `keyspace` holds data.
    DeleteOne(u32),
    /// Delete-only batch: may use `D` if every referenced keyspace holds data.
    DeleteBatch(&'a WriteBatch),
    /// One partition of a delete-only write_each call.
    DeleteKeyspaces(&'a [u32]),
}

impl<'a> WriteKind<'a> {
    pub(super) fn for_single(keyspace: u32, value: Value<'_>) -> Self {
        match value {
            Value::Bytes(_) => Self::Put,
            Value::Tombstone => Self::DeleteOne(keyspace),
        }
    }

    pub(super) fn for_batch(batch: &'a WriteBatch) -> Self {
        if batch.is_all_deletes() {
            Self::DeleteBatch(batch)
        } else {
            Self::Put
        }
    }

    pub(super) fn is_delete(self) -> bool {
        !matches!(self, Self::Put)
    }
}

#[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
#[derive(Default)]
pub(super) struct Usage {
    pub used: usize,
    pub dictionaries: usize,
    pub memtables: usize,
    pub snapshots: usize,
    pub pool_unaccounted: usize,
    pub pool_reserve: usize,
    pub pool_in_use: usize,
    pub pool_cap: usize,
    pub build_output: usize,
    pub build_workspace: usize,
    pub directory: usize,
    pub readers: usize,
}

impl Core {
    /// Samples accounting without partition, catalog, or pool locks.
    pub(super) fn usage_all(&self) -> Usage {
        let ledger = self.chunks.ledger().totals();
        Usage {
            used: ledger.used(),
            dictionaries: ledger.held(Account::Dictionaries),
            memtables: ledger.held(Account::Memtables),
            snapshots: ledger.held(Account::Retained),
            pool_unaccounted: ledger.held(Account::PoolSlack),
            build_output: ledger.held(Account::BuildOutput),
            build_workspace: ledger.held(Account::BuildWorkspace),
            directory: ledger.held(Account::Directory),
            readers: ledger.held(Account::Readers),
            ..Usage::default()
        }
    }

    pub(super) fn usage_stats(&self, _shared: &SharedState) -> Usage {
        let mut usage = self.usage_all();
        let (free, in_use, cap) = self.chunks.stats();
        usage.pool_reserve = free;
        usage.pool_in_use = in_use;
        usage.pool_cap = cap;
        usage
    }

    pub(super) fn validate_record(
        &self,
        prefix: KeyPrefix,
        key: &[u8],
        value: Value<'_>,
    ) -> Result<(), UpdateError> {
        let len = match value {
            Value::Bytes(bytes) => bytes.len(),
            Value::Tombstone => 0,
        };
        let error = if key.len() > MAX_KEY_LEN {
            Some(WriteError::KeyTooLong { len: key.len() })
        } else if len > MAX_VALUE_LEN {
            Some(WriteError::ValueTooLong { len })
        } else {
            let charge = prefix.as_bytes().len() + key.len() + len + ENTRY_OVERHEAD;
            (charge > self.memtable_budget).then_some(WriteError::RecordExceedsBudget {
                charge,
                budget: self.memtable_budget,
            })
        };
        error.map_or(Ok(()), |error| Err(UpdateError::Rejected(error)))
    }

    /// Whether every keyspace referenced by a delete `kind` holds data in the
    /// given active partition(s), frozen cohorts, or published runs.
    fn delete_keyspaces_have_data<G: std::ops::Deref<Target = PartState>>(
        &self,
        kind: WriteKind<'_>,
        parts: &[G],
    ) -> bool {
        let check_all = |ids: &mut dyn Iterator<Item = u32>| {
            let mut missing = Vec::new();
            for ks in ids {
                if !parts.iter().any(|part| part.accepted.contains_key(&ks)) {
                    missing.push(ks);
                }
            }
            if missing.is_empty() {
                return true;
            }
            if self.cohorts.has_frozen() {
                let frozen = self.cohorts.visible();
                missing.retain(|ks| !frozen.iter().any(|c| c.accepted.contains_key(ks)));
                if missing.is_empty() {
                    return true;
                }
            }
            let pool = &self.waves;
            missing.into_iter().all(|id| {
                pool.picture(id)
                    .is_some_and(|pic| pic.newest().any(|row| row.at_or_after(&[]).is_some()))
            })
        };
        match kind {
            WriteKind::Put => false,
            WriteKind::DeleteOne(ks) => check_all(&mut std::iter::once(ks)),
            WriteKind::DeleteBatch(batch) => check_all(&mut batch.keyspace_ids()),
            WriteKind::DeleteKeyspaces(ids) => check_all(&mut ids.iter().copied()),
        }
    }

    /// The same strict ceilings apply before and after relief. Allow one
    /// credit step, then price the rest of the request and two extra copies
    /// of any excess over a rotation (flush and compression scratch).
    fn writer_ceilings(&self, need: usize) -> (usize, usize) {
        let (ordinary, reserve) = self.chunks.ledger().writer_limits();
        let extra = need
            .saturating_sub(crate::memtable::credit::STEP)
            .saturating_add(
                need.saturating_sub(self.rotation_budget())
                    .saturating_mul(2),
            );
        (
            ordinary.saturating_sub(extra),
            ordinary.saturating_add(reserve).saturating_sub(extra),
        )
    }

    /// A group may spend only ordinary headroom. Otherwise try its
    /// members separately, each with its own charge and keyspaces.
    pub(super) fn admits_group(&self, charge: usize) -> bool {
        if self.memory_limit.is_none() {
            return true;
        }
        let (ordinary, _) = self.writer_ceilings(charge);
        !self.needs_large_turn(charge) && self.chunks.ledger().admission_used(ordinary) < ordinary
    }

    /// Recheck under the partition locks. Only the all-partition check
    /// outside these locks can see data in another active partition.
    pub(super) fn memory_admits(
        &self,
        parts: &[PartWriteGuard<'_>],
        kind: WriteKind<'_>,
        ceiling: Option<usize>,
        need: usize,
    ) -> bool {
        if self.memory_limit.is_none() {
            return true;
        }
        let ledger = self.chunks.ledger();
        if let Some(ceiling) = ceiling {
            return ledger.admission_used(ceiling) < ceiling;
        }
        let (ordinary, deletes) = self.writer_ceilings(need);
        let used = ledger.admission_used(ordinary);
        used < ordinary || used < deletes && self.delete_keyspaces_have_data(kind, parts)
    }

    /// Evicts cached records and blocks worth the usage above `ceiling`, the
    /// first memory a writer at its ceiling takes back, from each cache in
    /// proportion to its charge; returns the bytes freed.
    pub(super) fn shed_caches(&self, used: usize, ceiling: usize) -> usize {
        let Some(excess) = used.checked_sub(ceiling) else {
            return 0;
        };
        // Admission requires usage strictly below the ceiling.
        let excess = excess.saturating_add(1);
        let records = self.records.as_ref().map_or(0, |cache| cache.charged());
        let blocks = self.blocks.as_ref().map_or(0, |cache| cache.stats().bytes);
        let total = records + blocks;
        if total == 0 {
            return 0;
        }
        let from_records = ((excess as u128 * records as u128) / total as u128) as usize;
        let mut freed = 0;
        if let Some(cache) = &self.records
            && records != 0
        {
            freed += cache.shed(from_records);
        }
        if let Some(cache) = &self.blocks
            && blocks != 0
        {
            freed += cache.shed(excess - from_records);
        }
        freed
    }

    /// Proportional eviction can leave a partially occupied shard charged
    /// for a whole step. Recover the remaining optional buffers before the
    /// last attempt to dispatch work that may have parked for lack of room.
    pub(super) fn reclaim_buffers(&self, ceiling: usize) {
        let ledger = self.chunks.ledger();
        let totals = ledger.totals();
        if totals.used() >= ceiling && totals.held(Account::Cache) != 0 {
            if let Some(cache) = &self.records {
                cache.shed(usize::MAX);
            }
            if let Some(cache) = &self.blocks {
                cache.shed(usize::MAX);
            }
        }
        if totals.held(Account::Readers) != 0 && ledger.totals().used() >= ceiling {
            self.reader_pool.reclaim_idle(ceiling);
        }
    }

    #[cfg(test)]
    pub(super) fn admit_unlocked(&self, kind: WriteKind<'_>) -> Result<usize, UpdateError> {
        self.admit_sized(kind, 0)
    }

    /// With no partition locks held, try relief and return the ceiling
    /// this request must still meet after reacquiring its locks.
    pub(super) fn admit_sized(
        &self,
        kind: WriteKind<'_>,
        need: usize,
    ) -> Result<usize, UpdateError> {
        self.check_writing()?;
        let Some(limit) = self.memory_limit else {
            return Ok(usize::MAX);
        };
        let reserve =
            kind.is_delete() && self.delete_keyspaces_have_data(kind, &self.read_all_partitions());
        let (ordinary, deletes) = self.writer_ceilings(need);
        let ceiling = if reserve { deletes } else { ordinary };
        self.admit_below(ceiling, limit, reserve)?;
        Ok(ceiling)
    }

    /// Called without partition locks, including between bulk build steps.
    pub(super) fn admit_below(
        &self,
        ceiling: usize,
        limit: usize,
        reserve_eligible: bool,
    ) -> Result<(), UpdateError> {
        let ledger = self.chunks.ledger();
        let used = ledger.admission_used(ceiling);
        #[cfg(test)]
        self.hooks.after_admit_sample.run(());
        // Nothing, even an empty engine, can get below zero.
        if ceiling == 0 {
            return Err(UpdateError::MemoryLimit { used, limit });
        }
        // Cache charges can grow between the sample and eviction. A
        // drain can return more than we sampled, so check current usage.
        if used < ceiling
            || self.shed_caches(used, ceiling) != 0 && ledger.totals().used() < ceiling
        {
            return Ok(());
        }
        let pool = &self.waves;
        #[cfg(feature = "diagnostics")]
        let _wait = (self.resources.waiting(), self.resources.memory_waiting());
        if let Some(used) = pool.relieve(self, ceiling, reserve_eligible)? {
            return Err(UpdateError::MemoryLimit { used, limit });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
