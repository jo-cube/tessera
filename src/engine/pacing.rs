//! Work-coupled writer grants. Only published level-0 drain replenishes
//! the finite credit bucket; no elapsed time enters admission.

use super::*;

pub(super) struct Credits {
    available: AtomicUsize,
    capacity: usize,
    #[cfg(test)]
    before_wait: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl Credits {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            available: AtomicUsize::new(capacity),
            capacity,
            #[cfg(test)]
            before_wait: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(super) fn reset(&self) {
        self.available.store(0, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn available(&self) -> usize {
        self.available.load(Ordering::Acquire)
    }

    fn take(&self, bytes: usize) -> bool {
        self.available
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |available| {
                available.checked_sub(bytes)
            })
            .is_ok()
    }

    /// Called under the catalog lock after level-0 input has been removed.
    /// Idle progress cannot accumulate an unbounded burst allowance.
    pub(super) fn release(&self, bytes: usize) {
        if bytes != 0 {
            self.available
                .fetch_update(Ordering::Release, Ordering::Relaxed, |available| {
                    Some(available.saturating_add(bytes).min(self.capacity))
                })
                .unwrap();
        }
    }
}

impl Core {
    pub(super) fn level0_paced(&self) -> bool {
        self.gates.level0_flushes.load(Ordering::Acquire) > COMPACTION_TRIGGER
    }

    /// Pays prior input in credit-sized grants. A request can overshoot by
    /// its own input; its successor pays before using a sequence number.
    /// Returns the first grant that needs published compaction progress.
    pub(super) fn pacing_due(&self, part: &mut PartState) -> Option<usize> {
        let depth = self.gates.level0_flushes.load(Ordering::Acquire);
        if depth <= COMPACTION_TRIGGER {
            part.pace_pending = 0;
            return None;
        }
        let band = LEVEL0_PACE_END - COMPACTION_TRIGGER;
        let weight = (depth - COMPACTION_TRIGGER).min(band);
        let step = crate::memtable::credit::STEP.min(self.pacing.capacity.max(1));
        while part.pace_pending >= step {
            let cost = step.saturating_mul(weight).div_ceil(band);
            if !self.pacing.take(cost) {
                return Some(cost);
            }
            part.pace_pending -= step;
        }
        None
    }

    pub(super) fn pace_at<'s>(
        &'s self,
        mut part: PartWriteGuard<'s>,
        p: usize,
    ) -> Result<PartWriteGuard<'s>, UpdateError> {
        loop {
            if self.level0_full() {
                drop(part);
                self.wait_for_level0_unlocked()
                    .map_err(UpdateError::Compaction)?;
            } else if let Some(cost) = self.pacing_due(&mut part) {
                drop(part);
                self.wait_for_pacing(cost)
                    .map_err(UpdateError::Compaction)?;
            } else {
                return Ok(part);
            }
            part = self.write_partition_at(p);
        }
    }

    /// Direct ingestion pays its input before building, without holding a
    /// partition lock or a builder permit while waiting for compaction.
    pub(super) fn pace_input(&self, mut bytes: usize) -> Result<(), CompactionError> {
        while bytes != 0 {
            self.wait_for_level0_unlocked()?;
            let depth = self.gates.level0_flushes.load(Ordering::Acquire);
            if depth <= COMPACTION_TRIGGER {
                return Ok(());
            }
            let step = bytes
                .min(crate::memtable::credit::STEP)
                .min(self.pacing.capacity.max(1));
            let band = LEVEL0_PACE_END - COMPACTION_TRIGGER;
            let weight = (depth - COMPACTION_TRIGGER).min(band);
            let cost = step.saturating_mul(weight).div_ceil(band);
            if self.pacing.take(cost) {
                bytes -= step;
            } else {
                self.wait_for_pacing(cost)?;
            }
        }
        Ok(())
    }

    pub(super) fn wait_for_pacing(&self, cost: usize) -> Result<(), CompactionError> {
        let ready =
            || !self.level0_paced() || self.pacing.available.load(Ordering::Acquire) >= cost;
        let Some(signal) = &self.background else {
            // Cores without a worker still have synchronous maintenance.
            while !ready() {
                self.compact(self.policy, &mut MergeWorkspace::new())?;
            }
            return Ok(());
        };
        let target = signal.request();
        while !ready() {
            if signal.failed_or_stopped(target) {
                self.compact(self.policy, &mut MergeWorkspace::new())?;
                continue;
            }
            self.chunks.ledger().wait(
                |_| ready() || signal.failed_or_stopped(target),
                None,
                || {
                    #[cfg(test)]
                    if let Some(hook) = self.pacing.before_wait.lock().unwrap().clone() {
                        hook();
                    }
                    #[cfg(feature = "diagnostics")]
                    return self.resources.waiting();
                },
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn ingestion_spends_credit_before_building() {
        let engine = Engine::in_memory(Options {
            bulk_ingest_min: Some(1),
            ..Options::default()
        })
        .unwrap();
        let ks = engine.ks();
        let core = &engine.core;
        let held = core.compacting.lock().unwrap();
        core.gates.level0_flushes.store(20, Ordering::Release);
        core.pacing.reset();
        let bytes = crate::run::input_len(b"bulk", Value::Bytes(b"value"));
        core.pacing.release(bytes);
        let weak = Arc::downgrade(core);
        *core.after_ingest_build.lock().unwrap() = Some(Arc::new(move || {
            assert_eq!(weak.upgrade().unwrap().pacing.available(), 0);
        }));
        let mut batch = WriteBatch::new();
        batch.put(&ks, b"bulk", b"value");
        engine.write(&batch).unwrap();
        assert_eq!(ks.get(b"bulk").unwrap().as_deref(), Some(&b"value"[..]));
        drop(held);
    }

    #[test]
    fn paced_grants_wait_for_drain_and_recheck_depth() {
        let engine = Engine::in_memory(Options {
            partitions: Some(2),
            ..Options::default()
        })
        .unwrap();
        let ks = &engine.ks();
        let core = &engine.core;
        let held = core.compacting.lock().unwrap();
        let step = crate::memtable::credit::STEP;
        let mut part = core.write_partition_at(0);
        core.pacing.available.store(0, Ordering::Release);
        core.gates.level0_flushes.store(8, Ordering::Release);
        part.pace_pending = step;
        assert_eq!(core.pacing_due(&mut part), None);
        core.gates.level0_flushes.store(9, Ordering::Release);
        part.pace_pending = step;
        let cost = step.div_ceil(12);
        assert_eq!(core.pacing_due(&mut part), Some(cost));
        drop(part);

        let (park_tx, park_rx) = mpsc::channel();
        *core.pacing.before_wait.lock().unwrap() = Some(Arc::new(move || {
            park_tx.send(()).unwrap();
        }));
        std::thread::scope(|scope| {
            let (done_tx, done_rx) = mpsc::channel();
            let writer = scope.spawn(move || {
                done_tx.send(ks.put_seq(b"paced", b"v")).unwrap();
            });
            park_rx.recv().unwrap();
            assert!(done_rx.try_recv().is_err());
            core.resources.changed(); // A notification alone pays no work.
            park_rx.recv().unwrap();
            assert!(done_rx.try_recv().is_err());
            core.pacing.release(cost - 1);
            core.resources.changed();
            park_rx.recv().unwrap();
            assert!(done_rx.try_recv().is_err());
            core.pacing.release(1);
            core.resources.changed();
            assert_eq!(done_rx.recv().unwrap(), Ok(1));
            writer.join().unwrap();
        });
        // At 20 one drained step pays exactly one grant, even if the next
        // request asks for the same progress.
        core.gates.level0_flushes.store(20, Ordering::Release);
        let mut first = core.write_partition_at(0);
        first.pace_pending = 2 * step;
        core.pacing.release(step);
        assert_eq!(core.pacing_due(&mut first), Some(step));
        assert_eq!(first.pace_pending, step);
        drop(first);
        let mut second = core.write_partition_at(1);
        second.pace_pending = step;
        assert_eq!(core.pacing_due(&mut second), Some(step));
        drop(second);
        std::thread::scope(|scope| {
            let (done_tx, done_rx) = mpsc::channel();
            let writer = scope.spawn(move || {
                done_tx.send(ks.put_seq(b"open", b"v")).unwrap();
            });
            park_rx.recv().unwrap();
            assert!(done_rx.try_recv().is_err());
            core.gates.level0_flushes.store(8, Ordering::Release);
            core.resources.changed();
            assert_eq!(done_rx.recv().unwrap(), Ok(2));
            writer.join().unwrap();
        });
        core.pacing.release(usize::MAX);
        assert_eq!(
            core.pacing.available.load(Ordering::Acquire),
            core.pacing.capacity
        );
        assert_eq!(LEVEL0_STOP, 40);
        // The original hard wait still gates every write before pacing.
        core.gates.level0_flushes.store(40, Ordering::Release);
        std::thread::scope(|scope| {
            let (done_tx, done_rx) = mpsc::channel();
            let writer = scope.spawn(move || {
                let result = ks.put_seq(b"backstop", b"v");
                done_tx.send(result).unwrap();
            });
            crate::test_support::wait_until(|| {
                assert!(!writer.is_finished(), "writer passed the backstop");
                core.level0_waits.load(Ordering::SeqCst) > 0
            });
            assert!(done_rx.try_recv().is_err());
            core.gates.level0_flushes.store(8, Ordering::Release);
            // Ending a real worker pass publishes its progress predicate;
            // a notification by itself cannot stand in for publication.
            drop(held);
            core.background.as_ref().unwrap().request();
            assert_eq!(done_rx.recv().unwrap(), Ok(3));
            writer.join().unwrap();
        });
        // A stopped worker invokes synchronous maintenance, propagating its
        // error without taking a sequence number.
        core.background.as_ref().unwrap().stop();
        crate::test_support::wait_until(|| !core.background.as_ref().unwrap().is_running());
        core.gates.level0_flushes.store(9, Ordering::Release);
        core.pacing.available.store(0, Ordering::Release);
        core.write_partition_at(0).pace_pending = step;
        core.fail_compaction.store(true, Ordering::SeqCst);
        assert_eq!(
            ks.put_seq(b"failed", b"v"),
            Err(UpdateError::Compaction(CompactionError::Stale))
        );
        assert_eq!(core.writes.last_seq.load(Ordering::Acquire), 3);
        core.gates.level0_flushes.store(0, Ordering::Release);
        core.fail_compaction.store(false, Ordering::SeqCst);
    }
}
