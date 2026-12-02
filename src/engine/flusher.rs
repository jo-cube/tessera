//! Dedicated flush worker and condition-variable notifications. Requests
//! wake a serial builder; publication replaces frozen tables atomically,
//! and waiters observe progress or a captured worker failure.

use super::*;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Condvar;

/// Aligned so that the flusher's and waiters' locking shares no line with
/// the engine's read-only settings.
#[repr(align(128))]
pub(super) struct Signal {
    progress: Mutex<Progress>,
    changed: Condvar,
}
#[derive(Default)]
pub(super) struct Progress {
    requested: bool,
    stop: bool,
    /// Flushes whose tables have been dropped after publication.
    completed: u64,
    failure: Option<BackgroundError>,
}
impl Signal {
    pub(super) fn new() -> Self {
        Self {
            progress: Mutex::new(Progress::default()),
            changed: Condvar::new(),
        }
    }
    pub(super) fn lock(&self) -> MutexGuard<'_, Progress> {
        super::shared_writes::note(super::Scope::Global, 1);
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub(super) fn failed(&self, progress: &Progress) -> bool {
        progress.failure.is_some()
    }
    pub(super) fn wait<'a>(&self, guard: MutexGuard<'a, Progress>) -> MutexGuard<'a, Progress> {
        self.changed
            .wait(guard)
            .unwrap_or_else(PoisonError::into_inner)
    }
    pub(super) fn request(&self) {
        self.lock().requested = true;
        self.changed.notify_all();
    }
    pub(super) fn complete(&self) {
        self.lock().completed += 1;
        self.changed.notify_all();
    }
    pub(super) fn completion_pending(&self, target: u64) -> bool {
        let progress = self.lock();
        progress.completed < target && progress.failure.is_none()
    }
    pub(super) fn wait_completed(&self, target: u64) {
        let mut progress = self.lock();
        while progress.completed < target && progress.failure.is_none() {
            progress = self.wait(progress);
        }
    }
    pub(super) fn changed(&self) {
        drop(self.lock());
        self.changed.notify_all();
    }
    pub(super) fn stop(&self) {
        self.lock().stop = true;
        self.changed.notify_all();
    }
    pub(super) fn failure(&self) -> Option<BackgroundError> {
        self.lock().failure.clone()
    }
}

pub(super) fn start(core: Arc<Core>) -> std::io::Result<std::thread::JoinHandle<()>> {
    std::thread::Builder::new()
        .name("tessera-flush".into())
        .spawn(move || {
            let result = panic::catch_unwind(AssertUnwindSafe(|| run(&core)));
            if let Err(payload) = result {
                core.flush_signal.lock().failure =
                    Some(BackgroundError::Panicked(worker::message(&*payload)));
            }
            core.flush_signal.changed();
        })
}

fn run(core: &Core) {
    loop {
        {
            let mut progress = core.flush_signal.lock();
            while !progress.requested && !progress.stop {
                progress = core.flush_signal.wait(progress);
            }
            if progress.stop {
                return;
            }
            progress.requested = false;
        }
        #[cfg(test)]
        {
            if core.gates.frozen_cohorts.load(Ordering::Acquire) == 0 {
                continue;
            }
            let hook = core.before_flush_select.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let serial = core.serialize_flush();
        let parts = core.read_all_partitions();
        if parts.iter().all(|part| part.frozen.is_empty()) {
            continue;
        }
        #[cfg(feature = "diagnostics")]
        let started = std::time::Instant::now();
        let shared = core.read_shared();
        let job = FlushJob::new(core, serial, &parts, &shared);
        drop(shared);
        drop(parts);
        #[cfg(test)]
        if let Some(hook) = core.before_flush_build.lock().unwrap().take() {
            hook();
        }
        job.build().publish();
        #[cfg(feature = "diagnostics")]
        core.resources.flush_busy_ns.fetch_add(
            started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
            Ordering::Relaxed,
        );
    }
}

impl FlushReport {
    pub(super) fn add(&mut self, report: Self) {
        self.tables += report.tables;
        self.records += report.records;
        self.runs += report.runs;
        self.run_bytes += report.run_bytes;
        self.held_bytes += report.held_bytes;
        self.filter_build_bytes = self.filter_build_bytes.max(report.filter_build_bytes);
    }
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn since(self, before: Self) -> Self {
        Self {
            tables: self.tables - before.tables,
            records: self.records - before.records,
            runs: self.runs - before.runs,
            run_bytes: self.run_bytes - before.run_bytes,
            held_bytes: self.held_bytes - before.held_bytes,
            filter_build_bytes: if self.tables == before.tables {
                0
            } else {
                self.filter_build_bytes
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Barrier, mpsc};
    use std::time::Duration;

    #[test]
    fn writers_continue_during_build_until_the_frozen_limit() {
        let engine = Engine::in_memory(Options {
            // One record per table: a 1-byte prefix, key and 3-byte value.
            memtable_size: ENTRY_OVERHEAD + 5,
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        let started = Arc::new(Barrier::new(2));
        let resume = Arc::new(Barrier::new(2));
        let (a, b) = (Arc::clone(&started), Arc::clone(&resume));
        *engine.core.before_flush_build.lock().unwrap() = Some(Arc::new(move || {
            a.wait();
            b.wait();
        }));
        engine.ks().put(b"a", b"vvv").unwrap();
        engine.ks().put(b"b", b"vvv").unwrap();
        started.wait();
        std::thread::scope(|scope| {
            let (tx, rx) = mpsc::channel();
            let engine = &engine;
            let writer = scope.spawn(move || {
                engine.ks().put(b"c", b"vvv").unwrap();
                tx.send(()).unwrap();
                engine.ks().put(b"d", b"vvv").unwrap();
                tx.send(()).unwrap();
            });
            rx.recv_timeout(Duration::from_secs(2)).unwrap();
            crate::test_support::wait_until(|| {
                engine
                    .core
                    .flush_waits
                    .load(std::sync::atomic::Ordering::SeqCst)
                    == 1
            });
            assert_eq!(engine.core.read_partition().frozen.len(), 2);
            assert_eq!(engine.engine_stats().last_seq, 3);
            assert!(rx.try_recv().is_err());
            resume.wait();
            rx.recv_timeout(Duration::from_secs(2)).unwrap();
            assert_eq!(engine.engine_stats().last_seq, 4);
            writer.join().unwrap();
        });
        engine.flush().unwrap();
    }

    #[test]
    fn a_failed_background_build_is_readable_and_writers_flush_synchronously() {
        let engine = Engine::in_memory(Options {
            // One record per table: a 1-byte prefix, key and 3-byte value.
            memtable_size: ENTRY_OVERHEAD + 5,
            max_frozen_memtables: 1,
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        *engine.core.before_flush_build.lock().unwrap() =
            Some(Arc::new(|| panic!("injected flush failure")));
        engine.ks().put(b"a", b"vvv").unwrap();
        engine.ks().put(b"b", b"vvv").unwrap();
        engine.ks().put(b"c", b"vvv").unwrap();
        assert!(matches!(engine.flush(), Err(BackgroundError::Panicked(_))));
        assert_eq!(engine.ks().get(b"a").unwrap().unwrap(), b"vvv");
        assert_eq!(engine.ks().get(b"b").unwrap().unwrap(), b"vvv");
        assert!(engine.close().is_err());
    }

    #[test]
    fn flush_waits_until_the_publishing_job_drops_its_tables() {
        let engine = Engine::in_memory(Options {
            background_compaction: None,
            ..Options::default()
        })
        .unwrap();
        engine.ks().put(b"k", &[7; 1024]).unwrap();

        let (published_tx, published_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        *engine.core.after_flush_publish.lock().unwrap() = Some(Arc::new(move || {
            published_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(5))
                .unwrap();
        }));

        std::thread::scope(|scope| {
            let (done_tx, done_rx) = mpsc::channel();
            let engine_ref = &engine;
            let flusher = scope.spawn(move || {
                let report = engine_ref.flush().unwrap();
                done_tx.send(report).unwrap();
            });
            published_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            // Frozen tables are drained, yet `job` still holds them, so
            // `flush()` must stay blocked until `job` drops them.
            assert!(engine.core.read_partition().frozen.is_empty());
            assert!(engine.engine_stats().retained_sources > 0);
            assert!(done_rx.try_recv().is_err());
            release_tx.send(()).unwrap();
            let report = done_rx.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(report.tables, 1);
            flusher.join().unwrap();
        });

        let stats = engine.engine_stats();
        assert_eq!(stats.retained_sources, 0);
        assert_eq!(stats.snapshot_bytes, 0);
    }
}
