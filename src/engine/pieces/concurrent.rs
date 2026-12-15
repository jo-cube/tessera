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
    pub(super) fn execute_concurrent(
        mut self,
        starts: Vec<Vec<u8>>,
    ) -> Result<CompactionReport, CompactionError> {
        #[cfg(feature = "diagnostics")]
        let job_started = std::time::Instant::now();
        let mut report = self.begin_report();
        let bottom_bytes: usize = self.inputs[self.source_count..]
            .iter()
            .map(|r| r.run.stored_len())
            .sum();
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
        let bottom: Vec<_> = std::mem::take(&mut self.inputs);
        #[cfg(test)]
        self.trace_cuts
            .lock()
            .unwrap()
            .extend(starts.iter().cloned());
        let mut tasks: Vec<_> = (0..=starts.len())
            .map(|index| Piece {
                index,
                inputs: Vec::new(),
                request: 0,
                need: 0,
                #[cfg(feature = "diagnostics")]
                waited: false,
            })
            .collect();
        for run in bottom {
            let range = run.run.key_range().expect(NOT_EMPTY);
            let idx = starts.partition_point(|s| s.as_slice() <= range.min);
            debug_assert!(idx == 0 || starts[idx - 1].as_slice() <= range.min);
            debug_assert!(idx == starts.len() || range.max < starts[idx].as_slice());
            tasks[idx].inputs.push(run);
        }
        if self.dropped() {
            return Ok(report);
        }
        if starts.is_empty() {
            tasks[0].inputs.extend(sources);
        } else {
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
            drop(workspace);
            drop(workspace_charge);
            tasks.retain(|piece| !piece.inputs.is_empty());
            for (index, piece) in tasks.iter_mut().enumerate() {
                piece.index = index;
            }
        }
        drop(starts);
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
        // With one publication there are no peers to admit. Reserve the
        // ordinary parallel allowance once, including partition scratch.
        if let [only] = tasks.as_mut_slice() {
            only.need = only.need.max(
                self.options
                    .max_workspace_bytes
                    .min(self.engine.resources.piece_bound()),
            );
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
            diagnostics::bottom_job(
                queue.completed,
                bottom_bytes,
                report.output_bytes,
                queue.peak_output,
            );
            let mut job = diagnostics::PieceJob {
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
            };
            self.activity.record(&mut job);
            let publish_ns = queue.thread_busy_ns.saturating_sub(queue.piece_build_ns);
            self.engine
                .resources
                .merge_thread_busy_ns
                .fetch_add(job.piece_build_ns.saturating_add(publish_ns), Relaxed);
            diagnostics::piece_job(job);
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
            let mut ready = None;
            while let Some((piece, charge)) = queue.admit(capacity, workers, charge) {
                let budget = crate::run::OutputBudget::new(&resources.outputs, piece.request);
                let spec = self.spec(&piece.inputs, piece.need, Some(&budget));
                let (index, live) = (piece.index, Arc::clone(&self.live));
                #[cfg(test)]
                let hook = self.engine.before_piece.lock().unwrap().clone();
                let build = move |parallel: Option<&CompactionJob<'_>>| {
                    #[cfg(test)]
                    if let Some(hook) = hook {
                        hook(index);
                    }
                    #[cfg(feature = "diagnostics")]
                    let started = std::time::Instant::now();
                    // A dropped keyspace's pieces are not built.
                    let built = live.load(Ordering::Acquire).then(|| {
                        let mut workspace = MergeWorkspace::new();
                        match parallel {
                            Some(job) => job.build_parallel(
                                Arc::new(spec),
                                &mut workspace,
                                Some(job.engine.background_threads),
                            ),
                            None => spec.build(&mut workspace, None),
                        }
                    });
                    #[cfg(not(feature = "diagnostics"))]
                    let ns = 0u64;
                    #[cfg(feature = "diagnostics")]
                    let ns = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                    (index, built, ns)
                };
                held.insert(index, (piece, charge));
                if workers == 1 {
                    // Coordinate parallel parts here, without occupying a
                    // pool thread or changing retry and publication order.
                    ready = Some(build(Some(self)));
                    break;
                }
                batch.submit(move || build(None));
            }
            // Waiting rather than building a piece here keeps admission and
            // publication going while other pieces build.
            let Some((index, built, _build_ns)) = ready.or_else(|| batch.next_finished()) else {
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

/// One atomic unit along the sorted key range of a concurrent bottom merge:
/// either an indivisible bottom run (weighted by itself plus its overlapping
/// level-0 blocks) or a bucketed level-0 sample key strictly outside every
/// bottom run.
enum PlanItem {
    Bottom {
        index: usize,
        weight: usize,
    },
    L0 {
        key: std::ops::Range<usize>,
        weight: usize,
    },
}

impl PlanItem {
    fn weight(&self) -> usize {
        match *self {
            Self::Bottom { weight, .. } | Self::L0 { weight, .. } => weight,
        }
    }
}

/// Plans strictly ascending piece boundary keys across both `bottom` runs and
/// level-0 `sources`. No cut falls inside any bottom run's `[min, max]`, so
/// every bottom run belongs wholly to one piece, while level-0 ranges below,
/// between, or above bottom runs are split into balanced pieces near
/// `l0_budget`. Every key in `mandatory` (separating active windows across
/// skipped bottom runs) is always emitted, and index fence keys inside
/// `skipped` ranges are not used as split keys.
pub(super) fn plan_cuts(
    sources: &[SharedRun],
    bottom: &[SharedRun],
    bottom_budget: usize,
    l0_budget: usize,
    max_metadata: usize,
    mandatory: &[Vec<u8>],
    skipped: &[(Vec<u8>, Vec<u8>)],
) -> Vec<Vec<u8>> {
    let bottom_ranges: Vec<_> = bottom
        .iter()
        .map(|r| r.run.key_range().expect(NOT_EMPTY))
        .collect();
    let mut bottom_weights: Vec<usize> = bottom.iter().map(|r| r.run.stored_len()).collect();

    let step = (l0_budget / 64).max(1);
    let entry_size = std::mem::size_of::<(usize, std::ops::Range<usize>, usize)>();
    let mut key_buf = Vec::new();
    let mut outside: Vec<(usize, std::ops::Range<usize>, usize)> = Vec::new();
    let mut meta_bytes = 0usize;
    let mut pending_key = Vec::new();

    for source in sources {
        let mut pending_gap: Option<(usize, usize)> = None;
        let mut pending_bytes = 0usize;

        let flush = |pending_gap: &mut Option<(usize, usize)>,
                     pending_key: &Vec<u8>,
                     pending_bytes: &mut usize,
                     key_buf: &mut Vec<u8>,
                     outside: &mut Vec<(usize, std::ops::Range<usize>, usize)>,
                     meta_bytes: &mut usize| {
            let Some((gap, _)) = pending_gap.take() else {
                return;
            };
            let bytes = std::mem::take(pending_bytes);
            if bytes == 0 {
                return;
            }
            let add = pending_key.len().saturating_add(entry_size);
            if meta_bytes.saturating_add(add) <= max_metadata {
                let start = key_buf.len();
                key_buf.extend_from_slice(pending_key);
                outside.push((gap, start..key_buf.len(), bytes));
                *meta_bytes = meta_bytes.saturating_add(add);
            } else if let Some(last) = outside.last_mut().filter(|e| e.0 == gap) {
                last.2 = last.2.saturating_add(bytes);
            }
        };

        source.run.visit_block_weights(|key, weight| {
            if !skipped.is_empty() {
                let skip_pos = skipped.partition_point(|(_, hi)| hi.as_slice() < key);
                if skip_pos < skipped.len() && skipped[skip_pos].0.as_slice() <= key {
                    if pending_gap.is_some() {
                        pending_bytes = pending_bytes.saturating_add(weight);
                    }
                    return;
                }
            }
            let pos = bottom_ranges.partition_point(|r| r.max < key);
            if pos < bottom_ranges.len() && bottom_ranges[pos].min <= key {
                flush(
                    &mut pending_gap,
                    &pending_key,
                    &mut pending_bytes,
                    &mut key_buf,
                    &mut outside,
                    &mut meta_bytes,
                );
                bottom_weights[pos] = bottom_weights[pos].saturating_add(weight);
            } else {
                let window = mandatory.partition_point(|m| m.as_slice() <= key);
                if pending_gap != Some((pos, window)) {
                    flush(
                        &mut pending_gap,
                        &pending_key,
                        &mut pending_bytes,
                        &mut key_buf,
                        &mut outside,
                        &mut meta_bytes,
                    );
                    pending_gap = Some((pos, window));
                }
                pending_key.clear();
                pending_key.extend_from_slice(key);
                pending_bytes = pending_bytes.saturating_add(weight);
                if pending_bytes >= step {
                    flush(
                        &mut pending_gap,
                        &pending_key,
                        &mut pending_bytes,
                        &mut key_buf,
                        &mut outside,
                        &mut meta_bytes,
                    );
                }
            }
        });
        flush(
            &mut pending_gap,
            &pending_key,
            &mut pending_bytes,
            &mut key_buf,
            &mut outside,
            &mut meta_bytes,
        );
    }

    outside.sort_unstable_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| key_buf[a.1.clone()].cmp(&key_buf[b.1.clone()]))
    });

    let mut items = Vec::with_capacity(bottom.len() + outside.len());
    let mut out_idx = 0usize;
    let mut push_gap = |gap: usize, items: &mut Vec<PlanItem>| {
        while out_idx < outside.len() && outside[out_idx].0 == gap {
            let range = outside[out_idx].1.clone();
            let mut weight = outside[out_idx].2;
            out_idx += 1;
            while out_idx < outside.len()
                && outside[out_idx].0 == gap
                && key_buf[outside[out_idx].1.clone()] == key_buf[range.clone()]
            {
                weight = weight.saturating_add(outside[out_idx].2);
                out_idx += 1;
            }
            items.push(PlanItem::L0 { key: range, weight });
        }
    };
    for (index, weight) in bottom_weights.into_iter().enumerate() {
        push_gap(index, &mut items);
        items.push(PlanItem::Bottom { index, weight });
    }
    push_gap(bottom.len(), &mut items);

    let item_key = |item: &PlanItem| -> &[u8] {
        match item {
            PlanItem::Bottom { index, .. } => bottom_ranges[*index].min,
            PlanItem::L0 { key, .. } => &key_buf[key.clone()],
        }
    };
    let mut starts: Vec<Vec<u8>> = Vec::new();
    let mut item_at = 0usize;
    for win in 0..=mandatory.len() {
        if win > 0 {
            let barrier = &mandatory[win - 1];
            if starts
                .last()
                .is_none_or(|prev| prev.as_slice() < barrier.as_slice())
            {
                starts.push(barrier.clone());
            }
        }
        let win_start = item_at;
        while item_at < items.len()
            && (win == mandatory.len() || item_key(&items[item_at]) < mandatory[win].as_slice())
        {
            item_at += 1;
        }
        let window_items = &items[win_start..item_at];
        let total: usize = window_items
            .iter()
            .map(PlanItem::weight)
            .fold(0usize, usize::saturating_add);
        let mut cur_weight = 0usize;
        let mut cur_has_bottom = false;
        let mut cur_has_l0 = false;
        let mut seen = 0usize;

        for item in window_items {
            let weight = item.weight();
            let rem = total.saturating_sub(seen);
            if cur_weight > 0 {
                let cut = match item {
                    PlanItem::Bottom { .. } => {
                        cur_weight >= bottom_budget
                            || (cur_weight >= bottom_budget / 2
                                && cur_weight.saturating_add(weight) > bottom_budget
                                && rem >= bottom_budget / 2)
                    }
                    PlanItem::L0 { .. } => {
                        if cur_has_bottom && !cur_has_l0 && cur_weight >= bottom_budget {
                            rem >= l0_budget
                        } else {
                            let span = cur_weight.saturating_add(rem);
                            let min_split = l0_budget.saturating_add(l0_budget / 2);
                            if span >= min_split {
                                let pieces_left = span.div_ceil(l0_budget).max(2);
                                let target = span / pieces_left;
                                cur_weight >= target && rem >= l0_budget / 2
                            } else {
                                false
                            }
                        }
                    }
                };
                if cut {
                    let key = item_key(item).to_vec();
                    if starts
                        .last()
                        .is_none_or(|prev| prev.as_slice() < key.as_slice())
                    {
                        starts.push(key);
                        cur_weight = 0;
                        cur_has_bottom = false;
                        cur_has_l0 = false;
                    }
                }
            }
            cur_weight = cur_weight.saturating_add(weight);
            match item {
                PlanItem::Bottom { .. } => cur_has_bottom = true,
                PlanItem::L0 { .. } => cur_has_l0 = true,
            }
            seen = seen.saturating_add(weight);
        }
    }

    starts
}
