//! The background compaction worker: one thread per engine that compacts
//! when requested, promotes level-0 residue after a quiet period, and
//! relieves writers at the memory ceiling.
//!
//! Requests are counted, not queued. A request made while a pass is running
//! causes one more pass after it, however many requests arrive. Writers at the
//! memory ceiling ask for relief in rounds the same way: one relief, run
//! before the worker's next step, answers every round asked before it began.

use std::any::Any;
use std::fmt;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::run::MergeWorkspace;

use super::builders::{Batch, Priority};
use super::{CompactionError, CompactionPolicy, CompactionReport, Core, WriteActivity};

/// How relief answers writers waiting at the memory ceiling.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Relief {
    /// Memory was freed, or relief was cut short: writers check again.
    Retry,
    /// Nothing is in flight and nothing more can be freed: a writer still
    /// over its ceiling is refused.
    Refused,
    /// A flush or compaction that would have freed memory failed.
    Failed(CompactionError),
}

/// Allow short read-only intervals between write phases to pass while
/// their pending runs can still collect more updates.
const QUIET_PERIOD: Duration = Duration::from_secs(5);

/// What the background worker has done since the engine was created.
/// On the wave path `running` means the pool can accept work and `busy`
/// includes waiting files and parked jobs. Future quiet folds are excluded.
/// Each published merge, gather or fold interval counts as a compaction.
/// A pass ends when the pool has drained or a task fails. A panic remains
/// visible after the pool resumes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct BackgroundStatus {
    /// Whether the worker thread is running.
    pub running: bool,
    /// Whether it is in a pass now.
    pub busy: bool,
    /// Passes finished. A pass compacts until nothing is eligible, a
    /// compaction fails, or the engine is closed or dropped.
    pub passes: u64,
    /// Compaction steps published, moves included.
    pub compactions: u64,
    /// Stored bytes of the runs those compactions replaced.
    pub input_bytes: u64,
    /// Stored bytes of the runs they published.
    pub output_bytes: u64,
    /// Passes that ended on a failure.
    pub failures: u64,
    /// The failure that ended the most recent pass, if it failed. A
    /// read failure is not terminal: the next request starts another pass.
    pub(crate) last_failure: Option<CompactionError>,
    /// The message of the panic that stopped the worker, if it panicked. A
    /// stopped worker is not restarted; the engine works on without it.
    pub panic: Option<String>,
}

/// Why waiting for background compaction did not end in success.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum BackgroundError {
    /// The worker panicked and has stopped for good, with this message.
    Panicked(String),
    /// The pass waited for ended on this failure. Nothing is retried until
    /// the next publication or explicit wait.
    Failed(CompactionError),
}

impl fmt::Display for BackgroundError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Panicked(message) => {
                write!(f, "the background worker panicked: {message}")
            }
            Self::Failed(error) => write!(f, "background compaction failed: {error}"),
        }
    }
}

impl std::error::Error for BackgroundError {}

/// The worker's mailbox, shared through the engine's core. Aligned so that
/// the worker's and waiters' locking shares no line with the engine's
/// read-only settings.
#[repr(align(128))]
pub(super) struct Signal {
    progress: Mutex<Progress>,
    changed: Condvar,
}

/// Lifecycle phase of the background compaction worker.
enum Phase {
    Parked,
    Quiet {
        deadline: Instant,
        activity: WriteActivity,
    },
    Pass {
        crossed: Option<WriteActivity>,
    },
    Stopped {
        panic: Option<String>,
    },
}

impl Default for Phase {
    fn default() -> Self {
        Self::Stopped { panic: None }
    }
}

impl Phase {
    fn is_running(&self) -> bool {
        !matches!(self, Self::Stopped { .. })
    }

    fn panic(&self) -> Option<&str> {
        match self {
            Self::Stopped { panic } => panic.as_deref(),
            _ => None,
        }
    }
}

#[derive(Default)]
struct Progress {
    /// Requests made. A pass starts while this is ahead of `started`.
    requested: u64,
    /// The value of `requested` when the latest pass started.
    started: u64,
    /// The value of `requested` when the latest finished pass started.
    finished: u64,
    stop: bool,
    phase: Phase,
    passes: u64,
    compactions: u64,
    input_bytes: u64,
    output_bytes: u64,
    failures: u64,
    last_failure: Option<CompactionError>,
    /// Relief rounds asked for by writers at the memory ceiling.
    pressed: u64,
    /// The value of `pressed` when the latest finished relief started, and
    /// its answer.
    answered: (u64, Option<Relief>),
    /// Whether a waiting round holds a delete that may use the delete
    /// reserve, for which relief rotates any non-empty table.
    any_table: bool,
    /// Reliefs finished.
    #[cfg(test)]
    reliefs: u64,
    #[cfg(test)]
    clock: Option<Instant>,
    #[cfg(test)]
    parked: bool,
}

impl Progress {
    fn now(&self) -> Instant {
        #[cfg(test)]
        return self.clock.expect("the worker has a test clock");
        #[cfg(not(test))]
        Instant::now()
    }

    fn arm_quiet(&mut self, activity: WriteActivity) -> bool {
        if self.stop || !matches!(self.phase, Phase::Parked) {
            return false;
        }
        self.phase = Phase::Quiet {
            deadline: self.now() + QUIET_PERIOD,
            activity,
        };
        true
    }

    fn finish_pass(&mut self, activity: Option<WriteActivity>, failure: Option<CompactionError>) {
        let mut next = activity;
        if let Phase::Pass { crossed } = self.phase {
            next = next.or(crossed);
        }
        self.phase = Phase::Parked;
        if let Some(activity) = next {
            self.arm_quiet(activity);
        }
        self.finished = self.started;
        self.passes += 1;
        self.failures += u64::from(failure.is_some());
        self.last_failure = failure;
    }

    /// Whether a relief round waits for an answer.
    fn pressing(&self) -> bool {
        self.pressed != self.answered.0
    }

    /// Whether a pass is due for a request or a pending relief round.
    fn work_due(&self) -> bool {
        self.requested != self.started || self.pressing()
    }

    fn is_idle(&self) -> bool {
        matches!(self.phase, Phase::Parked) && !self.work_due()
    }

    #[cfg(test)]
    fn quiet_deadline(&self) -> Option<Instant> {
        match self.phase {
            Phase::Quiet { deadline, .. } => Some(deadline),
            _ => None,
        }
    }
}

impl Signal {
    pub(super) fn new() -> Self {
        Self {
            progress: Mutex::new(Progress {
                #[cfg(test)]
                clock: Some(Instant::now()),
                ..Progress::default()
            }),
            changed: Condvar::new(),
        }
    }

    /// Asks for a pass after any in progress. Never blocks on compaction.
    pub(super) fn request(&self) -> u64 {
        let mut progress = self.lock();
        progress.requested += 1;
        self.changed.notify_all();
        progress.requested
    }

    /// Asks for relief at the memory ceiling, after any relief in progress;
    /// `any_table` for a delete that may use the delete reserve. Returns the
    /// round whose answer [`Signal::relief`] gives. Never blocks on relief.
    pub(super) fn press(&self, any_table: bool) -> u64 {
        let mut progress = self.lock();
        progress.pressed += 1;
        progress.any_table |= any_table;
        self.changed.notify_all();
        progress.pressed
    }

    /// The answer of a relief that started after `round` was asked for.
    pub(super) fn relief(&self, round: u64) -> Option<Relief> {
        let (answered, relief) = &self.lock().answered;
        relief.clone().filter(|_| *answered >= round)
    }

    /// Takes the rounds asked for so far: their number and whether any of
    /// them may rotate any table.
    fn take_pressure(&self) -> (u64, bool) {
        let mut progress = self.lock();
        (progress.pressed, std::mem::take(&mut progress.any_table))
    }

    /// Counts a published compaction step and wakes a writer waiting for
    /// level 0 to check again.
    pub(super) fn stepped(&self, report: &CompactionReport) {
        let mut progress = self.lock();
        progress.compactions += 1;
        progress.input_bytes += report.input_bytes as u64;
        progress.output_bytes += report.output_bytes as u64;
        self.changed.notify_all();
    }

    fn answer(&self, round: u64, relief: Relief) {
        let mut progress = self.lock();
        progress.answered = (round, Some(relief));
        #[cfg(test)]
        {
            progress.reliefs += 1;
        }
        self.changed.notify_all();
    }

    /// Relief rounds asked for, and reliefs finished.
    #[cfg(test)]
    pub(super) fn relief_counts(&self) -> (u64, u64) {
        let progress = self.lock();
        (progress.pressed, progress.reliefs)
    }

    /// Arms the quiet deadline when the worker is idle with no deadline set,
    /// or records the crossing for the end of an in-flight pass.
    pub(super) fn arm_quiet_if_idle(&self, activity: WriteActivity) {
        let mut progress = self.lock();
        if progress.is_idle() {
            if progress.arm_quiet(activity) {
                self.changed.notify_all();
            }
        } else if !progress.stop
            && let Phase::Pass { crossed } = &mut progress.phase
        {
            *crossed = Some(activity);
        }
    }

    /// Tells the worker to exit once the compaction it is running, if any,
    /// is published or fails.
    pub(super) fn stop(&self) {
        self.lock().stop = true;
        self.changed.notify_all();
    }

    pub(super) fn status(&self) -> BackgroundStatus {
        let p = self.lock();
        BackgroundStatus {
            running: p.phase.is_running(),
            busy: matches!(p.phase, Phase::Pass { .. }),
            passes: p.passes,
            compactions: p.compactions,
            input_bytes: p.input_bytes,
            output_bytes: p.output_bytes,
            failures: p.failures,
            last_failure: p.last_failure.clone(),
            panic: p.phase.panic().map(str::to_owned),
        }
    }

    pub(super) fn is_running(&self) -> bool {
        self.lock().phase.is_running()
    }

    /// Whether the pass started after `target` has finished, or the worker has stopped.
    pub(super) fn pass_ended_or_stopped(&self, target: u64) -> bool {
        let progress = self.lock();
        !progress.phase.is_running() || progress.finished >= target
    }

    /// Whether the worker stopped or the pass for `target` ended with a failure.
    pub(super) fn failed_or_stopped(&self, target: u64) -> bool {
        let progress = self.lock();
        !progress.phase.is_running()
            || (progress.finished >= target && progress.last_failure.is_some())
    }

    pub(super) fn stop_requested(&self) -> bool {
        self.lock().stop
    }

    #[cfg(test)]
    pub(super) fn is_idle_parked(&self) -> bool {
        let progress = self.lock();
        progress.parked && progress.is_idle()
    }

    /// Requests a pass and waits until one started after the request has
    /// finished, or the worker has stopped.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn wait(&self) -> Result<(), BackgroundError> {
        let target = self.request();
        let mut progress = self.lock();
        while progress.phase.is_running() && progress.finished < target {
            progress = self.wait_on(progress);
        }
        if progress.finished < target {
            let message = progress.phase.panic().unwrap_or_default().to_owned();
            return Err(BackgroundError::Panicked(message));
        }
        match &progress.last_failure {
            Some(error) => Err(BackgroundError::Failed(error.clone())),
            None => Ok(()),
        }
    }

    fn start_pass(&self) -> Option<Option<WriteActivity>> {
        let mut progress = self.lock();
        let quiet = loop {
            if progress.stop {
                return None;
            }
            if progress.work_due() {
                break None;
            }
            let Phase::Quiet { deadline, activity } = progress.phase else {
                #[cfg(test)]
                {
                    progress.parked = true;
                }
                progress = self.wait_on(progress);
                #[cfg(test)]
                {
                    progress.parked = false;
                }
                continue;
            };
            let remaining = deadline.saturating_duration_since(progress.now());
            if remaining.is_zero() {
                break Some(activity);
            }
            #[cfg(not(test))]
            {
                progress = self
                    .changed
                    .wait_timeout(progress, remaining)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
            }
            #[cfg(test)]
            {
                progress = self.wait_on(progress);
            }
        };
        progress.started = progress.requested;
        progress.phase = Phase::Pass { crossed: None };
        Some(quiet)
    }

    /// Waits until the training attempt in flight ends, returning `true`, or
    /// until `enough` holds or the worker is told to stop. Every publication
    /// wakes the wait to ask `enough` again.
    fn await_training(
        &self,
        batch: &Batch<'_, Result<(), CompactionError>>,
        enough: impl Fn(&Progress) -> bool,
    ) -> bool {
        let mut progress = self.lock();
        while !batch.is_done() && !progress.stop && !enough(&progress) {
            progress = self.wait_on(progress);
        }
        batch.is_done()
    }

    fn lock(&self) -> MutexGuard<'_, Progress> {
        // Every update to the progress is a few assignments that cannot panic
        // part way, so a poisoned lock still holds consistent counters.
        super::shared_writes::note(super::Scope::Global, 1);
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wait_on<'a>(&self, progress: MutexGuard<'a, Progress>) -> MutexGuard<'a, Progress> {
        self.changed
            .wait(progress)
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Starts the worker. Its thread holds the core, not the engine, so closing
/// or dropping the engine can stop and join it. Fails, leaving the worker
/// marked as not running, if the operating system cannot create the thread.
pub(super) fn start(core: Arc<Core>) -> io::Result<JoinHandle<()>> {
    signal(&core).lock().phase = Phase::Parked;
    let thread = Arc::clone(&core);
    #[cfg(test)]
    let spawned = if tests::FAIL_SPAWN.with(|fail| fail.replace(false)) {
        Err(io::Error::other("injected spawn failure"))
    } else {
        spawn(thread)
    };
    #[cfg(not(test))]
    let spawned = spawn(thread);
    if spawned.is_err() {
        signal(&core).lock().phase = Phase::Stopped { panic: None };
    }
    spawned
}

fn spawn(core: Arc<Core>) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name("tessera-compaction".into())
        .spawn(move || {
            // A panic is caught here, after unwinding released every lock
            // it held, so that its message is kept for `wait` and `close`.
            let outcome = panic::catch_unwind(AssertUnwindSafe(|| run(&core)));
            let signal = signal(&core);
            let mut progress = signal.lock();
            progress.phase = Phase::Stopped {
                panic: outcome.err().map(|payload| message(&*payload)),
            };
            signal.changed.notify_all();
            drop(progress);
            core.resources.changed();
        })
}

/// A panic payload's message, as `std` prints it.
pub(super) fn message(payload: &(dyn Any + Send)) -> String {
    match (
        payload.downcast_ref::<&str>(),
        payload.downcast_ref::<String>(),
    ) {
        (Some(message), _) => (*message).to_owned(),
        (_, Some(message)) => message.clone(),
        _ => String::from("a panic without a message"),
    }
}

fn signal(core: &Core) -> &Arc<Signal> {
    core.background
        .as_ref()
        .expect("an engine with a worker has its signal")
}

fn run(core: &Arc<Core>) {
    let signal = signal(core);
    // Recovered engines can start with published level-0 runs.
    if let Some(activity) = core.idle_activity() {
        signal.lock().arm_quiet(activity);
    }
    let mut training = Attempt::None;
    while let Some(quiet) = signal.start_pass() {
        let failure = pass(core, signal, quiet, &mut training).err();
        let activity = if failure.is_none() {
            // Clear crossings already reflected by the snapshot below; any
            // crossing arriving while `idle_activity` runs is kept in
            // `Phase::Pass::crossed` and picked up on re-lock.
            if let Phase::Pass { crossed } = &mut signal.lock().phase {
                *crossed = None;
            }
            core.idle_activity()
        } else {
            None
        };
        let mut progress = signal.lock();
        // A training attempt may still be in flight: what it adopts changes
        // only later builds, so waiters do not wait for it.
        progress.finish_pass(activity, failure);
        signal.changed.notify_all();
        drop(progress);
        core.resources.changed();
    }
}

/// Compacts until nothing is eligible, a compaction fails, or the worker is
/// told to stop. Each step lowers a level's excess, moves data down or lowers
/// the run count, which only new flushes undo, so without them the pass
/// ends; with them it ends once flushes stop, which the level-0 stop forces
/// if compaction falls behind. A read failure ends the pass and is retried
/// only after another publication or request.
fn pass<'a>(
    core: &'a Arc<Core>,
    signal: &Arc<Signal>,
    mut quiet: Option<WriteActivity>,
    training: &mut Attempt<'a>,
) -> Result<(), CompactionError> {
    #[cfg(test)]
    tests::fault_point(core);
    if let Some(activity) = quiet {
        let progress = signal.lock();
        if progress.stop || progress.work_due() {
            return Ok(());
        }
        drop(progress);
        let Some(next) = core.flush_quiet_tail(activity) else {
            return Ok(());
        };
        quiet = Some(next);
    }
    let options = core.policy;
    loop {
        let progress = signal.lock();
        if progress.stop || quiet.is_some() && progress.work_due() {
            break;
        }
        let pressing = progress.pressing();
        drop(progress);
        if pressing {
            // Its own training attempt ends first, so that relief never
            // waits for a build that only this thread would run.
            training.join()?;
            #[cfg(test)]
            tests::before_relief(core);
            let (round, any_table) = signal.take_pressure();
            let relief = core.relieve(any_table, Some(signal));
            signal.answer(round, relief.clone());
            core.resources.changed();
            if let Relief::Failed(error) = relief {
                return Err(error);
            }
            continue;
        }
        // Keep no uncharged decode buffers or native contexts while idle.
        let mut workspace = MergeWorkspace::new();
        let result = core.compact_before(options, &mut workspace, quiet, || {
            training.finish(core, signal, options)
        });
        drop(workspace);
        // Writers stop at the level-0 stop until a step publishes, so a
        // claim after every step bounds the flushes an eligible keyspace
        // waits for, however busy level 0 is. With nothing due, the pass
        // ends without waiting for the attempt it claims: only a later step
        // would encode with what it adopts.
        if training.collect()? {
            training.start(core, signal);
        }
        let Some(report) = result? else {
            break;
        };
        signal.stepped(&report);
        core.resources.changed();
    }
    Ok(())
}

/// A dictionary training attempt on the builder pool; one at a time.
enum Attempt<'a> {
    None,
    Running(Batch<'a, Result<(), CompactionError>>),
}

impl<'a> Attempt<'a> {
    /// Takes the result of the attempt in flight if it has ended. Returns
    /// whether no attempt is left in flight.
    fn collect(&mut self) -> Result<bool, CompactionError> {
        if let Self::Running(batch) = self {
            if !batch.is_done() {
                return Ok(false);
            }
            self.join()?;
        }
        Ok(true)
    }

    /// Waits for the attempt in flight, if any, to finish and takes its result.
    fn join(&mut self) -> Result<(), CompactionError> {
        if let Self::Running(batch) = std::mem::replace(self, Self::None) {
            batch.next().transpose()?;
        }
        Ok(())
    }

    /// Waits for the attempt in flight, if any, before a step that builds runs,
    /// so that the step encodes with what it adopts, unless waiting would hold
    /// up writers: level 0 at the compaction trigger, well before the stop, or
    /// a writer asking for relief. Returns whether no attempt is left in flight.
    fn finish(
        &mut self,
        core: &Core,
        signal: &Signal,
        options: CompactionPolicy,
    ) -> Result<(), CompactionError> {
        let Self::Running(batch) = self else {
            return Ok(());
        };
        let trigger = options.max_overlap.min(core.level0_stop());
        let urgent = |progress: &Progress| {
            core.gates.level0_flushes.load(Ordering::Acquire) >= trigger || progress.pressing()
        };
        if signal.await_training(batch, urgent) {
            self.join()?;
        }
        Ok(())
    }

    /// Claims the next eligible keyspace's dictionary training and hands it to
    /// the builder pool in the compaction queue: flush tasks go first, and
    /// compaction tasks submitted later wait behind it. A coordinator builds its
    /// own tasks when no thread is free, so no job waits for it; the worker
    /// waits for it only while that holds up no writer (see [`Self::finish`]).
    fn start(&mut self, core: &'a Arc<Core>, signal: &Arc<Signal>) {
        #[cfg(test)]
        if core.manual_training.load(Ordering::Relaxed) {
            return;
        }
        let Some(job) = core.claim_training() else {
            return;
        };
        let trainer = Arc::clone(core);
        let wake = Arc::clone(signal);
        let batch = Batch::new(&core.builders, Priority::Compaction);
        batch.submit_notifying(
            move || trainer.train(job),
            move || {
                let _progress = wake.lock();
                wake.changed.notify_all();
            },
        );
        *self = Self::Running(batch);
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::cell::Cell;
    use std::sync::atomic::Ordering;

    use super::Core;

    thread_local! {
        /// Makes the next worker start on this thread fail as if the
        /// operating system had refused the thread.
        pub(in crate::engine) static FAIL_SPAWN: Cell<bool> = const { Cell::new(false) };
    }

    /// Panics the worker at the start of a pass when the test asks.
    pub(super) fn fault_point(core: &Core) {
        if core.panic_worker.load(Ordering::Relaxed) {
            panic!("injected worker failure");
        }
    }

    /// Runs the test's hook when relief is asked for.
    pub(super) fn before_relief(core: &Core) {
        let hook = core.before_relief.lock().unwrap().clone();
        if let Some(hook) = hook {
            hook();
        }
    }
}

#[cfg(test)]
mod idle_tests;
