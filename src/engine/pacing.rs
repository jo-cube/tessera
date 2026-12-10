//! Work-coupled writer grants. Only published level-0 drain replenishes
//! the finite credit bucket; no elapsed time enters admission.

use super::*;

pub(super) struct Credits {
    available: AtomicUsize,
    capacity: usize,
    #[cfg(test)]
    pub(super) before_wait: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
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
        self.background.is_some()
            && self.gates.level0_flushes.load(Ordering::Acquire) > LEVEL0_PACE_START
    }

    /// Even a double-cost grant fits the shared burst allowance.
    fn pacing_step(&self) -> usize {
        crate::memtable::credit::STEP.min(self.pacing.capacity / 2)
    }

    fn pacing_cost(bytes: usize, depth: usize) -> usize {
        if depth <= LEVEL0_PACE_START {
            0
        } else if depth < LEVEL0_PACE_DRAIN {
            bytes.div_ceil(4)
        } else {
            bytes.saturating_mul(2)
        }
    }

    /// Pays prior input in credit-sized grants. A request can overshoot by
    /// its own input; its successor pays before using a sequence number.
    /// Returns the first grant that needs published compaction progress.
    pub(super) fn pacing_due(&self, part: &mut PartState) -> Option<usize> {
        let depth = self.gates.level0_flushes.load(Ordering::Acquire);
        if self.background.is_none() || depth <= LEVEL0_PACE_START {
            part.pace_pending = 0;
            return None;
        }
        let step = self.pacing_step();
        while part.pace_pending >= step {
            let cost = Self::pacing_cost(step, depth);
            if !self.pacing.take(cost) {
                return Some(cost);
            }
            part.pace_pending -= step;
        }
        None
    }

    /// Direct ingestion pays its input before building, without holding a
    /// partition lock or a builder permit while waiting for compaction.
    pub(super) fn pace_input(&self, mut bytes: usize) -> Result<(), UpdateError> {
        self.check_writing()?;
        if self.background.is_none() {
            return Ok(());
        }
        while bytes != 0 {
            self.wait_for_progress(Hold::Stop)?;
            let depth = self.gates.level0_flushes.load(Ordering::Acquire);
            if depth <= LEVEL0_PACE_START {
                return Ok(());
            }
            let step = bytes.min(self.pacing_step());
            let cost = Self::pacing_cost(step, depth);
            if self.pacing.take(cost) {
                bytes -= step;
            } else {
                self.wait_for_progress(Hold::Credit(cost))?;
            }
        }
        Ok(())
    }

    fn holds(&self, hold: Hold) -> bool {
        match hold {
            Hold::Stop => self.level0_full(),
            Hold::Credit(cost) => {
                self.level0_paced() && self.pacing.available.load(Ordering::Acquire) < cost
            }
        }
    }

    /// Waits, holding no partition lock, until `hold` no longer holds back a
    /// writer. Only compaction lifts either hold, so the wait asks for a pass
    /// and for another whenever one ends with the hold in place; after a
    /// failed pass or with the worker stopped, the writer compacts itself.
    /// Its error goes to the caller, which has used no sequence number:
    /// a damaged input or two copies of one update that disagree
    /// ([`CompactionError::Read`]), a single range larger than the output
    /// allowance under a tight `memory_limit` ([`CompactionError::OutputLimit`]),
    /// or a defect ([`CompactionError::Stale`]).
    ///
    /// Every step, published piece and pass end notifies the ledger's wait.
    /// Shutdown wakes the same wait and returns `Stopped` before more work.
    pub(super) fn wait_for_progress(&self, hold: Hold) -> Result<(), UpdateError> {
        self.check_writing()?;
        if !self.holds(hold) {
            return Ok(());
        }
        #[cfg(feature = "diagnostics")]
        let _waiting = self.resources.waiting();
        #[cfg(feature = "diagnostics")]
        let _level0 = matches!(hold, Hold::Stop).then(|| self.resources.level0_waiting());
        #[cfg(test)]
        if matches!(hold, Hold::Stop) {
            self.level0_waits.fetch_add(1, Ordering::SeqCst);
        }
        let signal = self.background.as_ref().expect(WORKER);
        let mut target = signal.request();
        while self.holds(hold) {
            self.check_writing()?;
            if signal.pass_ended_or_stopped(target) {
                if signal.failed_or_stopped(target) {
                    self.compact(self.policy, &mut MergeWorkspace::new())
                        .map_err(UpdateError::Compaction)?;
                }
                target = signal.request();
                continue;
            }
            self.chunks.ledger().wait(
                |_| self.is_closing() || !self.holds(hold) || signal.pass_ended_or_stopped(target),
                None,
                || {
                    #[cfg(test)]
                    if let Some(hook) = self.pacing.before_wait.lock().unwrap().clone() {
                        hook();
                    }
                },
            );
        }
        self.check_writing()
    }
}

/// What holds a writer back until compaction makes progress.
#[derive(Clone, Copy)]
pub(super) enum Hold {
    /// Level 0 is at its stop: no grant until a step lowers it.
    Stop,
    /// Level 0 paces writes and the bucket holds less than this grant.
    Credit(usize),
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
        core.gates.level0_flushes.store(16, Ordering::Release);
        core.pacing.reset();
        let bytes = crate::run::input_len(b"bulk", Value::Bytes(b"value"));
        core.pacing.release(2 * bytes);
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
    fn writer_grants_are_paced_by_level_0_depth() {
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
        core.gates.level0_flushes.store(12, Ordering::Release);
        part.pace_pending = step;
        assert_eq!(core.pacing_due(&mut part), None);
        core.gates.level0_flushes.store(13, Ordering::Release);
        part.pace_pending = step;
        let cost = step.div_ceil(4);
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
        // At 16 two drained steps pay exactly one grant, even if the next
        // request asks for the same progress.
        core.gates.level0_flushes.store(16, Ordering::Release);
        let mut first = core.write_partition_at(0);
        first.pace_pending = 2 * step;
        core.pacing.release(2 * step);
        assert_eq!(core.pacing_due(&mut first), Some(2 * step));
        assert_eq!(first.pace_pending, step);
        drop(first);
        let mut second = core.write_partition_at(1);
        second.pace_pending = step;
        assert_eq!(core.pacing_due(&mut second), Some(2 * step));
        drop(second);
        std::thread::scope(|scope| {
            let (done_tx, done_rx) = mpsc::channel();
            let writer = scope.spawn(move || {
                done_tx.send(ks.put_seq(b"open", b"v")).unwrap();
            });
            park_rx.recv().unwrap();
            assert!(done_rx.try_recv().is_err());
            core.gates.level0_flushes.store(12, Ordering::Release);
            core.resources.changed();
            assert_eq!(done_rx.recv().unwrap(), Ok(2));
            writer.join().unwrap();
        });
        core.pacing.release(usize::MAX);
        assert_eq!(
            core.pacing.available.load(Ordering::Acquire),
            core.pacing.capacity
        );
        assert_eq!(core.pacing.capacity, core.memtable_budget);
        assert_eq!(LEVEL0_STOP, 20);
        // The original hard wait still gates every write before pacing.
        core.gates.level0_flushes.store(20, Ordering::Release);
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
            core.gates.level0_flushes.store(12, Ordering::Release);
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
        core.gates.level0_flushes.store(13, Ordering::Release);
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

    /// A write admitted for memory and then paced is admitted again after
    /// its wait: memory can reach the writer ceiling meanwhile, here with
    /// bytes nothing can reclaim, so the write is refused.
    #[test]
    fn a_paced_write_is_admitted_for_memory_after_its_wait() {
        let engine = Engine::in_memory(Options {
            memory_limit: Some(64 << 20),
            partitions: Some(1),
            ..Options::default()
        })
        .unwrap();
        let ks = &engine.ks();
        let core = &engine.core;
        let ledger = core.chunks.ledger();
        let (writer_ceiling, _) = ledger.writer_limits();
        let step = crate::memtable::credit::STEP;
        core.gates.level0_flushes.store(13, Ordering::Release);
        core.pacing.reset();
        core.write_partition_at(0).pace_pending = step;
        let (park_tx, park_rx) = mpsc::channel();
        *core.pacing.before_wait.lock().unwrap() = Some(Arc::new(move || {
            let _ = park_tx.send(());
        }));
        let result = std::thread::scope(|scope| {
            let (done_tx, done_rx) = mpsc::channel();
            scope.spawn(move || done_tx.send(ks.put_seq(b"paced", b"v")).unwrap());
            park_rx.recv().unwrap();
            assert!(ledger.used() < writer_ceiling);
            let _full = ledger.charge(crate::ledger::Account::Runs, writer_ceiling - ledger.used());
            core.pacing.release(step.div_ceil(4));
            core.resources.changed();
            done_rx.recv().unwrap()
        });
        core.gates.level0_flushes.store(0, Ordering::Release);
        assert!(
            matches!(result, Err(UpdateError::MemoryLimit { .. })),
            "a paced write landed at the writer ceiling: {result:?}"
        );
    }
}
