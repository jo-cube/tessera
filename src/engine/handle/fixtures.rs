//! Short forms that the crate's own tests use on an engine.

use super::*;

impl Engine {
    pub(crate) fn engine_stats(&self) -> EngineStats {
        self.core.stats()
    }

    pub(crate) fn flush(&self) -> Result<FlushReport, BackgroundError> {
        self.core.flush()
    }

    pub(crate) fn wait_for_compaction(&self) -> Result<(), BackgroundError> {
        self.core.complete_compaction()
    }

    pub(crate) fn background_status(&self) -> BackgroundStatus {
        self.core.waves.status()
    }

    /// Writes `batch`, strictly sorted, directly into runs, returning its
    /// one publication sequence.
    pub(crate) fn ingest_sorted(&self, batch: &WriteBatch) -> Result<u64, UpdateError> {
        assert!(batch.is_sorted(), "ingestion needs strictly sorted keys");
        if batch.is_empty() {
            let _parts = self.core.read_all_partitions();
            return Ok(self.core.current_seq());
        }
        let size = batch.validate(self.core.memtable_budget)?;
        self.core.ingest_batch(batch, true, size)
    }

    /// The keyspace most tests write to, created if it is missing.
    pub(crate) fn ks(&self) -> Keyspace {
        self.keyspace("test").unwrap()
    }

    /// Commits a checkpoint of this engine into `dir`, which nothing else
    /// holds, with the metadata of the committed checkpoint, if any. This
    /// moves an in-memory engine onto disk, for [`Engine::open`] to recover.
    pub(crate) fn checkpoint_to(&self, dir: &Path) -> Result<checkpoint::CheckpointReport> {
        self.checkpoint_to_with(dir, None)
    }

    /// [`Engine::checkpoint_to`] with application metadata.
    pub(crate) fn checkpoint_to_with(
        &self,
        dir: &Path,
        metadata: Option<&[u8]>,
    ) -> Result<checkpoint::CheckpointReport> {
        let _open = self.shared.enter()?;
        checkpoint::create_dir(dir)
            .map_err(|error| Error::io("cannot create or sync", error).at(dir))?;
        let _serial = self.core.lock_checkpointing();
        let mut carried = None;
        let request = match metadata {
            Some(metadata) => checkpoint::Metadata::New(metadata),
            None => checkpoint::Metadata::Carried(&mut carried),
        };
        self.core.checkpoint_into(dir, request)
    }

    /// [`Engine::write`], returning the batch's last sequence number.
    pub(crate) fn write_seq(&self, batch: &WriteBatch) -> Result<u64, UpdateError> {
        self.core.write_batch(batch)
    }

    /// Inverts a byte in the largest packed run of `keyspace`.
    pub(crate) fn damage_largest_run(&self, keyspace: &Keyspace) {
        let pool = &self.core.waves;
        self.wait_for_compaction().unwrap();
        pool.damage_largest_run(keyspace.id());
        self.core.gates.dir_version.fetch_add(1, Ordering::Release);
    }
}

/// Writes that return their sequence numbers.
impl Keyspace {
    pub(crate) fn put_seq(&self, key: &[u8], value: &[u8]) -> Result<u64, UpdateError> {
        self.shared.core.update(
            self.partition_of(key),
            self.id,
            &self.live,
            key,
            Value::Bytes(value),
        )
    }

    pub(crate) fn delete_seq(&self, key: &[u8]) -> Result<u64, UpdateError> {
        self.shared.core.update(
            self.partition_of(key),
            self.id,
            &self.live,
            key,
            Value::Tombstone,
        )
    }
}
