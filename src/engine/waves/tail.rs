//! The watch over an active table that no writer fills up, so that it is
//! flushed too.
use super::*;

/// The watch over an active table that writers may leave unflushed.
pub(super) enum Tail {
    /// The table is too small to matter, or a frozen one comes first.
    Off,
    Armed(TailWatch),
    /// A worker looks at the table without the lock. It decides what is next.
    Checking,
}

#[derive(Clone, Copy)]
pub(super) struct TailWatch {
    pub(super) next_check: Instant,
    silent_since: Instant,
    last_seq: u64,
    rate_since: Instant,
    rate_bytes: usize,
}

impl TailWatch {
    fn new(now: Instant, period: Duration, seq: u64, bytes: usize) -> Self {
        let step = (period / 5).max(Duration::from_millis(1));
        Self {
            next_check: now + step,
            silent_since: now,
            last_seq: seq,
            rate_since: now,
            rate_bytes: bytes,
        }
    }
}

/// Idle or trickle period after which an active table above the quiet-tail
/// threshold is frozen and flushed.
pub(super) const TAIL_PERIOD: Duration = Duration::from_secs(5);

impl Pool {
    pub(super) fn set_tail(&self, s: &mut State, tail: Tail) {
        let on = !matches!(tail, Tail::Off);
        self.tail_armed.store(on, Ordering::Release);
        s.tail = tail;
    }

    pub(in crate::engine) fn tail_armed(&self) -> bool {
        self.tail_armed.load(Ordering::Relaxed)
    }

    /// Arms the active-tail watch when active memtable memory crosses the
    /// quiet-tail floor and no watch is already pending.
    pub(in crate::engine) fn arm_tail(&self, seq: u64, bytes: usize) {
        let mut s = self.lock();
        if !s.stop && matches!(s.tail, Tail::Off) {
            let watch = TailWatch::new(Instant::now(), self.tail_period, seq, bytes);
            self.set_tail(&mut s, Tail::Armed(watch));
            self.work.notify_one();
        }
    }

    /// Arms the watch over what writers left in the active tables while a
    /// frozen one kept them from it, or before this pool started.
    pub(super) fn watch_tail(&self, core: &Core) {
        if core.cohorts.has_frozen() || self.tail_armed() {
            return;
        }
        let (active, slack) = core.active_charged_approx();
        if active.saturating_add(slack) >= core.quiet_tail_min() {
            self.arm_tail(core.current_seq(), active);
        }
    }

    pub(super) fn check_tail(&self, core: &Core, watch: TailWatch) {
        let next = self.freeze_quiet_tail(core, watch);
        let mut s = self.lock();
        let next = next.filter(|_| !s.stop);
        self.set_tail(&mut s, next.map_or(Tail::Off, Tail::Armed));
        self.changed(&mut s);
    }

    /// Freezes the active memtable when it exceeds the quiet-tail floor and
    /// writers have either been silent for `tail_period` or trickled below a
    /// quarter of the floor over `tail_period`. Otherwise returns the watch
    /// to go on with, if any, without taking partition locks while writes
    /// continue at a normal rate.
    fn freeze_quiet_tail(&self, core: &Core, mut watch: TailWatch) -> Option<TailWatch> {
        let now = Instant::now();
        let period = self.tail_period;
        let step = (period / 5).max(Duration::from_millis(1));
        let min = core.quiet_tail_min();
        let (active_est, slack) = core.active_charged_approx();
        if core.is_closing() || core.cohorts.has_frozen() || active_est.saturating_add(slack) < min
        {
            return None;
        }
        let seq_now = core.current_seq();
        if seq_now != watch.last_seq {
            watch.last_seq = seq_now;
            watch.silent_since = now;
        }
        let silent = now.duration_since(watch.silent_since) >= period;
        let rate_elapsed = now.duration_since(watch.rate_since) >= period;
        let trickle = rate_elapsed && active_est.saturating_sub(watch.rate_bytes) < min.div_ceil(4);
        if !silent && !trickle {
            if rate_elapsed {
                watch.rate_since = now;
                watch.rate_bytes = active_est;
            }
            watch.next_check = now + step;
            return Some(watch);
        }
        // Acquire partition locks first to respect lock order:
        // partitions -> shared metadata -> pool -> cohort queue.
        let mut parts = core.write_all_partitions();
        let total = core.sync_all_active_charged(&mut parts);
        let seq_locked = core.current_seq();
        if core.cohorts.has_frozen() || total < min {
            return None;
        }
        let still_silent = silent && seq_locked == watch.last_seq;
        let still_trickle = trickle && total.saturating_sub(watch.rate_bytes) < min.div_ceil(4);
        let ready = || {
            let s = self.lock();
            !s.stop && !s.failed() && s.planner.stop().is_none()
        };
        if (still_silent || still_trickle)
            && !core.is_closing()
            && core.cohorts.has_room()
            && ready()
        {
            core.freeze_cohort(&mut parts, false);
            return None;
        }
        Some(TailWatch::new(Instant::now(), period, seq_locked, total))
    }
}
