//! Independently published disjoint ranges, with reservations covering every
//! builder's unpublished output before it allocates stored frames.
use super::*;
use std::collections::HashMap;
#[cfg(any(test, feature = "diagnostics"))]
use std::sync::atomic::Ordering::Relaxed;

struct Piece {
    index: usize,
    inputs: Vec<SharedRun>,
    request: usize,
    /// The workspace its build needs, which is all it charges.
    need: usize,
    #[cfg(feature = "diagnostics")]
    waited: bool,
}
struct Queue {
    pending: VecDeque<Piece>,
    reserved: usize,
    running: usize,
    stopped: bool,
    error: Option<CompactionError>,
    report: CompactionReport,
    completed: usize,
    peak_output: usize,
    #[cfg(any(test, feature = "diagnostics"))]
    peak_reserved: usize,
    #[cfg(any(test, feature = "diagnostics"))]
    peak_running: usize,
    #[cfg(feature = "diagnostics")]
    waited_pieces: usize,
    #[cfg(feature = "diagnostics")]
    take_wait_ns: u64,
    #[cfg(feature = "diagnostics")]
    piece_build_ns: u64,
    #[cfg(feature = "diagnostics")]
    thread_busy_ns: u64,
    #[cfg(feature = "diagnostics")]
    retries: usize,
    #[cfg(feature = "diagnostics")]
    wait_started: Option<std::time::Instant>,
}
impl Queue {
    /// Admits the next piece if fewer than `workers` build, its request fits
    /// beside those reserved, and `charge` admits its workspace through the
    /// ledger. When nothing is running in this job, `charge` blocks until the
    /// ledger admits it (progress rule); otherwise it is non-blocking so the
    /// coordinator can collect and publish finished pieces.
    fn admit<C>(
        &mut self,
        capacity: usize,
        workers: usize,
        charge: impl FnOnce(&Piece, bool) -> Option<C>,
    ) -> Option<(Piece, C)> {
        let next = self.pending.front()?;
        if self.stopped || self.running >= workers {
            return None;
        }
        let fits = next.request <= capacity - self.reserved.min(capacity) || self.reserved == 0;
        let blocking = self.running == 0;
        let Some(charged) = fits.then(|| charge(next, blocking)).flatten() else {
            #[cfg(feature = "diagnostics")]
            {
                self.pending[0].waited = true;
                self.wait_started
                    .get_or_insert_with(std::time::Instant::now);
            }
            return None;
        };
        let piece = self.pending.pop_front()?;
        self.reserved += piece.request;
        self.running += 1;
        #[cfg(any(test, feature = "diagnostics"))]
        {
            self.peak_reserved = self.peak_reserved.max(self.reserved);
            self.peak_running = self.peak_running.max(self.running);
        }
        #[cfg(feature = "diagnostics")]
        {
            if piece.waited {
                self.waited_pieces += 1;
            }
            if let Some(started) = self.wait_started.take() {
                self.take_wait_ns = self
                    .take_wait_ns
                    .saturating_add(started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64);
            }
        }
        Some((piece, charged))
    }
}

impl CompactionJob<'_> {
    pub(super) fn execute_concurrent(mut self) -> Result<CompactionReport, CompactionError> {
        #[cfg(feature = "diagnostics")]
        let job_started = std::time::Instant::now();
        let mut report = self.begin_report();
        let bottom_bytes: usize = self.inputs[self.source_count..]
            .iter()
            .map(|r| r.run.stored_len())
            .sum();
        let bottom_budget = self.piece_budget();
        // Each piece's allowance has the same floor as its input group, so
        // that one group always fits. Tests can force smaller input groups
        // without reducing the allowance to a few bytes.
        let output_budget = self
            .estimated_run_bytes
            .saturating_mul(PIECE_RUNS)
            .max(MIN_PIECE_BUDGET);
        #[cfg(test)]
        let forced = self.engine.piece_output_budget.load(Relaxed);
        #[cfg(test)]
        let output_budget = if forced == 0 { output_budget } else { forced };
        #[cfg(test)]
        let forced_capacity = output_budget.saturating_mul(self.engine.background_threads);
        let sources: Vec<_> = self.inputs.drain(..self.source_count).collect();
        let mut bottom: VecDeque<_> = std::mem::take(&mut self.inputs).into();
        let mut groups: Vec<Vec<SharedRun>> = Vec::new();
        while !bottom.is_empty() {
            let mut bytes = 0usize;
            let mut group = Vec::new();
            while let Some(next) = bottom.front() {
                if !group.is_empty() && bytes >= bottom_budget {
                    break;
                }
                bytes = bytes.saturating_add(next.run.stored_len());
                group.push(bottom.pop_front().unwrap());
            }
            groups.push(group);
        }
        let starts: Vec<_> = groups
            .iter()
            .skip(1)
            .map(|g| g[0].run.key_range().unwrap().min.to_vec())
            .collect();
        #[cfg(test)]
        self.trace_cuts
            .lock()
            .unwrap()
            .extend(starts.iter().cloned());
        let mut tasks: Vec<_> = groups
            .into_iter()
            .enumerate()
            .map(|(index, inputs)| Piece {
                index,
                inputs,
                request: 0,
                need: 0,
                #[cfg(feature = "diagnostics")]
                waited: false,
            })
            .collect();
        if self.dropped() {
            return Ok(report);
        }
        let mut split = Vec::with_capacity(sources.len());
        let workspace_charge = self.read_charge(&sources);
        let mut workspace = crate::run::ReadWorkspace::new();
        for source in sources {
            let mut aliases = Vec::new();
            for piece in &mut tasks {
                let lo = piece.index.checked_sub(1).map(|i| starts[i].as_slice());
                let hi = starts.get(piece.index).map(Vec::as_slice);
                if let Some(run) = source
                    .run
                    .bounded(lo, hi, &mut workspace)
                    .map_err(ReadError::from)?
                {
                    let alias = view_of(&source, run);
                    aliases.push(alias.clone());
                    piece.inputs.push(alias);
                }
            }
            split.push((source, aliases));
        }
        // Metadata-only publication partitions each source exactly once, so
        // every piece owns its own directory entries and can finish in any order.
        {
            let mut state = self.engine.write_shared();
            let Some(space) = state.keyspaces.get_mut(&self.keyspace) else {
                return Ok(report);
            };
            space
                .levels
                .split_sources(&split)
                .map_err(|_| CompactionError::Stale)?;
            space
                .runs
                .remove_named(&split.iter().map(|(old, _)| old.clone()).collect::<Vec<_>>());
            space
                .runs
                .extend(split.iter().flat_map(|(_, views)| views.iter().cloned()));
            state.published(
                [self.keyspace],
                &self.engine.gates.level0_flushes,
                &self.engine.gates.dir_version,
            );
        }
        drop(split);
        drop(starts);
        drop(workspace);
        drop(workspace_charge);
        for piece in &mut tasks {
            let (estimate, blocks) = piece.inputs.iter().fold((0usize, 0usize), |sum, r| {
                let (bytes, blocks) = r.run.range_estimate();
                (sum.0.saturating_add(bytes), sum.1.saturating_add(blocks))
            });
            // What the builder reserves, from the inputs: their stored bytes
            // and an eighth for recompression, their blocks' held metadata,
            // and each output run's fixed part and two whole keys, as long as
            // the inputs' longest bounds. It is not capped by the capacity: a
            // piece above it waits to run alone.
            let runs = estimate / self.estimated_run_bytes.max(1) + piece.inputs.len() + 1;
            let key_len = piece.inputs.iter().filter_map(|r| r.run.key_range());
            let key_len = key_len.map(|k| k.min.len().max(k.max.len())).max();
            piece.request = crate::run::reservation_bound(
                estimate.saturating_add(estimate / 8),
                blocks,
                runs,
                key_len.unwrap_or(0),
            )
            .max(output_budget);
            piece.need = self.workspace_need(&piece.inputs);
            #[cfg(test)]
            if forced != 0 {
                piece.request = piece.request.min(forced_capacity);
            }
            #[cfg(test)]
            match self.engine.piece_request.load(Relaxed) {
                0 => {}
                n => piece.request = n,
            }
        }
        let workers = self.engine.background_threads.min(tasks.len()).max(1);
        // Admit up to `workers` pieces at once by sizing the shared output
        // capacity to the sum of the `workers` largest piece requests,
        // bounded by `memory_limit` when configured. Unpublished output stays
        // within `capacity` because each running piece is capped by its
        // `OutputBudget` and charged through `resources`. Workspace is
        // admitted per piece against the engine-wide bound.
        let mut requests: Vec<usize> = tasks.iter().map(|p| p.request).collect();
        requests.sort_unstable_by(|a, b| b.cmp(a));
        let sum = requests[..workers]
            .iter()
            .copied()
            .fold(0usize, usize::saturating_add)
            .max(output_budget.saturating_mul(workers));
        let capacity = self.engine.memory_limit.map_or(sum, |limit| sum.min(limit));
        #[cfg(test)]
        let capacity = if forced != 0 {
            forced_capacity
        } else {
            capacity
        };
        #[cfg(test)]
        let hard_cap = forced != 0;
        #[cfg(not(test))]
        let hard_cap = false;
        #[cfg(feature = "diagnostics")]
        let initial_requests: Vec<usize> = tasks.iter().map(|p| p.request).collect();
        let mut queue = Queue {
            pending: tasks.into(),
            reserved: 0,
            running: 0,
            stopped: false,
            error: None,
            report,
            completed: 0,
            peak_output: 0,
            #[cfg(any(test, feature = "diagnostics"))]
            peak_reserved: 0,
            #[cfg(any(test, feature = "diagnostics"))]
            peak_running: 0,
            #[cfg(feature = "diagnostics")]
            waited_pieces: 0,
            #[cfg(feature = "diagnostics")]
            take_wait_ns: 0,
            #[cfg(feature = "diagnostics")]
            piece_build_ns: 0,
            #[cfg(feature = "diagnostics")]
            thread_busy_ns: 0,
            #[cfg(feature = "diagnostics")]
            retries: 0,
            #[cfg(feature = "diagnostics")]
            wait_started: None,
        };
        #[cfg(feature = "diagnostics")]
        self.engine
            .resources
            .output_limit
            .fetch_max(capacity, Relaxed);
        self.run_pieces(&mut queue, capacity, workers, hard_cap);
        #[cfg(any(test, feature = "diagnostics"))]
        {
            self.engine
                .resources
                .peak_reserved
                .fetch_max(queue.peak_reserved, Relaxed);
            self.engine
                .resources
                .peak_active
                .fetch_max(queue.peak_running, Relaxed);
        }
        if let Some(error) = queue.error {
            return Err(error);
        }
        report = queue.report;
        #[cfg(feature = "diagnostics")]
        {
            let wall_ns = job_started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            self.engine
                .resources
                .merge_busy_ns
                .fetch_add(wall_ns, Relaxed);
            self.engine
                .resources
                .merge_thread_busy_ns
                .fetch_add(queue.thread_busy_ns, Relaxed);
            diagnostics::bottom_job(
                queue.completed,
                bottom_bytes,
                report.output_bytes,
                queue.peak_output,
            );
            diagnostics::piece_job(diagnostics::PieceJob {
                mode: "concurrent",
                dest_level: dest_level(self.dest),
                bottom: self.zero_seq,
                pieces: initial_requests.len(),
                max_active: queue.peak_running,
                wall_ns,
                piece_build_ns: queue.piece_build_ns,
                waited_pieces: queue.waited_pieces,
                take_wait_ns: queue.take_wait_ns,
                capacity,
                output_budget,
                requests: initial_requests,
                retries: queue.retries,
                input_bytes: report.input_bytes,
                output_bytes: report.output_bytes,
            });
        }
        #[cfg(test)]
        self.emit_trace(report.output_bytes);
        let _ = bottom_bytes;
        Ok(report)
    }

    /// Builds the queued pieces on the builder pool, `workers` at once
    /// within `capacity`, and publishes each as it finishes, in any order.
    fn run_pieces(&self, queue: &mut Queue, capacity: usize, workers: usize, hard_cap: bool) {
        let mut held: HashMap<usize, (Piece, resources::BuildCharge)> = HashMap::new();
        // Join running tasks before releasing their charges when unwinding.
        let batch = builders::Batch::new(&self.engine.builders, builders::Priority::Compaction);
        let class = self.build_class();
        loop {
            let resources = &self.engine.resources;
            let charge = |piece: &Piece, blocking| {
                if blocking {
                    Some(resources.admit_build(class, piece.need))
                } else {
                    resources.try_admit_build(class, piece.need)
                }
            };
            while let Some((piece, charge)) = queue.admit(capacity, workers, charge) {
                let budget = crate::run::OutputBudget::new(&resources.outputs, piece.request);
                let spec = self.spec(&piece.inputs, piece.need, Some(&budget));
                let (index, live) = (piece.index, Arc::clone(&self.live));
                #[cfg(test)]
                let hook = self.engine.before_piece.lock().unwrap().clone();
                batch.submit(move || {
                    #[cfg(test)]
                    if let Some(hook) = hook {
                        hook(index);
                    }
                    #[cfg(feature = "diagnostics")]
                    let started = std::time::Instant::now();
                    // A dropped keyspace's pieces are not built.
                    let built = live
                        .load(Ordering::Acquire)
                        .then(|| spec.build(&mut MergeWorkspace::new(), None));
                    #[cfg(not(feature = "diagnostics"))]
                    let ns = 0u64;
                    #[cfg(feature = "diagnostics")]
                    let ns = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                    (index, built, ns)
                });
                held.insert(index, (piece, charge));
            }
            let Some((index, built, _build_ns)) = batch.next() else {
                return;
            };
            #[cfg(feature = "diagnostics")]
            let published = std::time::Instant::now();
            let (mut piece, mut charge) = held.remove(&index).expect("admitted");
            queue.reserved -= piece.request;
            queue.running -= 1;
            #[cfg(feature = "diagnostics")]
            {
                queue.piece_build_ns = queue.piece_build_ns.saturating_add(_build_ns);
            }
            match built {
                _ if queue.stopped => {}
                None => queue.stopped = true,
                Some(Err(CompactionError::OutputLimit { .. }))
                    if !hard_cap || piece.request < capacity =>
                {
                    // Drop failed output, then retry with at least the
                    // whole allowance, so alone, and double the request
                    // each time. Output is finite, so this ends. The
                    // shared cap is unchanged, and no partial range was exposed.
                    piece.request = piece.request.saturating_mul(2).max(capacity);
                    #[cfg(any(test, feature = "diagnostics"))]
                    self.engine.resources.piece_retries.fetch_add(1, Relaxed);
                    #[cfg(feature = "diagnostics")]
                    {
                        piece.waited = false;
                        queue.retries += 1;
                    }
                    queue.pending.push_front(piece);
                }
                Some(Err(error)) => {
                    queue.error = Some(error);
                    queue.stopped = true;
                }
                Some(Ok(output)) => {
                    let bytes = output.output_bytes + output.held_bytes;
                    self.built(&mut charge);
                    let result = self.publish_inputs(&piece.inputs, output, false);
                    drop(piece);
                    drop(charge);
                    self.engine.resources.changed();
                    match result {
                        Ok(part) => {
                            queue.completed += 1;
                            queue.peak_output = queue.peak_output.max(bytes);
                            add_report(&mut queue.report, part);
                            if self.dropped() {
                                queue.stopped = true;
                            }
                        }
                        Err(error) => {
                            queue.error = Some(error);
                            queue.stopped = true;
                        }
                    }
                }
            }
            #[cfg(feature = "diagnostics")]
            {
                queue.thread_busy_ns =
                    queue
                        .thread_busy_ns
                        .saturating_add(_build_ns.saturating_add(
                            published.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
                        ));
            }
        }
    }
}
