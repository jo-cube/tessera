//! Bounded bottom-level jobs. Each publication retires one consecutive range.
use super::*;
use std::collections::VecDeque;
mod concurrent;

/// Bottom input bytes a piece reaches, in estimated full stored runs. A
/// single oversized bottom run is indivisible and is always accepted on its own.
const PIECE_RUNS: usize = 1;
/// One ordinary maximum block, a dictionary and ownership/index metadata must
/// fit even when tiny private test runs make the ratio estimate much smaller.
const MIN_PIECE_BUDGET: usize = 128 << 10;

#[cfg(feature = "diagnostics")]
fn dest_level(dest: Dest) -> usize {
    #[allow(irrefutable_let_patterns, reason = "test-only destinations")]
    if let Dest::Level(level) = dest {
        level
    } else {
        usize::MAX
    }
}

impl<'e> CompactionJob<'e> {
    fn piece_budget(&self) -> usize {
        #[cfg(test)]
        {
            let override_bytes = self
                .engine
                .piece_budget
                .load(std::sync::atomic::Ordering::Relaxed);
            if override_bytes != 0 {
                return override_bytes;
            }
        }
        self.estimated_run_bytes.saturating_mul(PIECE_RUNS).max(1)
    }

    /// Charges a read workspace that bounds `runs`, for as long as it is held.
    fn read_charge(&self, runs: &[SharedRun]) -> resources::BuildCharge {
        let largest = runs.iter().map(|run| run.largest_block).max().unwrap_or(0);
        let estimate = crate::run::ReadWorkspace::estimate(largest);
        self.engine
            .resources
            .admit_build(self.build_class(), estimate)
    }

    pub(super) fn execute(
        self,
        workspace: &mut MergeWorkspace,
    ) -> Result<CompactionReport, CompactionError> {
        let bottom_bytes: usize = self.inputs[self.source_count..]
            .iter()
            .map(|r| r.run.stored_len())
            .sum();
        let budget = self.piece_budget();
        let l0_budget = budget.max(MIN_PIECE_BUDGET);
        let oversized = bottom_bytes > budget;
        let piecewise = self.source_count > 0
            && self.zero_seq
            && (oversized
                || (bottom_bytes > 0
                    && self.input_bytes() >= l0_budget.saturating_add(l0_budget / 2)));
        // A bottom input within budget that has no cut is one piece, which the
        // single path builds in parallel parts.
        let starts = piecewise
            .then(|| {
                let max_metadata = self.engine.resources.piece_bound().clamp(64 << 10, 4 << 20);
                let (sources, bottom) = self.inputs.split_at(self.source_count);
                concurrent::plan_cuts(sources, bottom, budget, l0_budget, max_metadata)
            })
            .filter(|starts| oversized || !starts.is_empty());
        let Some(starts) = starts else {
            #[cfg(feature = "diagnostics")]
            let (engine, level, bottom, started) = (
                self.engine,
                dest_level(self.dest),
                self.zero_seq,
                std::time::Instant::now(),
            );
            #[cfg(feature = "diagnostics")]
            let activity = Arc::clone(&self.activity);
            let report = self.build(workspace)?.publish()?;
            #[cfg(feature = "diagnostics")]
            {
                let wall_ns = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
                engine
                    .resources
                    .merge_busy_ns
                    .fetch_add(wall_ns, std::sync::atomic::Ordering::Relaxed);
                let mut job = diagnostics::PieceJob {
                    mode: "single",
                    dest_level: level,
                    bottom,
                    pieces: 1,
                    max_active: 1,
                    wall_ns,
                    piece_build_ns: wall_ns,
                    waited_pieces: 0,
                    take_wait_ns: 0,
                    capacity: 0,
                    output_budget: 0,
                    requests: Vec::new(),
                    retries: 0,
                    input_bytes: report.input_bytes,
                    output_bytes: report.output_bytes,
                };
                activity.record(&mut job);
                engine
                    .resources
                    .merge_thread_busy_ns
                    .fetch_add(job.piece_build_ns, std::sync::atomic::Ordering::Relaxed);
                diagnostics::piece_job(job);
            }
            return Ok(report);
        };
        if self.engine.background_threads > 1 {
            self.execute_concurrent(starts)
        } else {
            self.execute_pieces(workspace, starts)
        }
    }

    /// Builds and publishes the pieces that `starts` begin, one at a time.
    fn execute_pieces(
        mut self,
        workspace: &mut MergeWorkspace,
        starts: Vec<Vec<u8>>,
    ) -> Result<CompactionReport, CompactionError> {
        #[cfg(feature = "diagnostics")]
        let job_started = std::time::Instant::now();
        #[cfg(feature = "diagnostics")]
        let mut piece_build_ns = 0u64;
        #[cfg(feature = "diagnostics")]
        let mut thread_busy_ns = 0u64;
        let mut report = self.begin_report();
        let mut sources: Vec<_> = self.inputs.drain(..self.source_count).collect();
        let bottom: Vec<_> = std::mem::take(&mut self.inputs);
        #[cfg(feature = "diagnostics")]
        let rewritten_bottom = bottom.iter().map(|r| r.run.stored_len()).sum::<usize>();
        let mut pieces_bottom: VecDeque<Vec<SharedRun>> =
            (0..=starts.len()).map(|_| Vec::new()).collect();
        for run in bottom {
            let range = run.run.key_range().expect(NOT_EMPTY);
            let idx = starts.partition_point(|s| s.as_slice() <= range.min);
            debug_assert!(idx == 0 || starts[idx - 1].as_slice() <= range.min);
            debug_assert!(idx == starts.len() || range.max < starts[idx].as_slice());
            pieces_bottom[idx].push(run);
        }
        // A lone publication uses the same build boundaries at every thread count.
        let threads = starts.is_empty().then_some(1);
        let mut ends = starts.into_iter().map(Some).chain(std::iter::once(None));
        let mut piece_count = 0;
        #[cfg(feature = "diagnostics")]
        let mut peak_output = 0;
        while let Some(selected) = pieces_bottom.pop_front() {
            // A dropped keyspace retired every piece published so far.
            if self.dropped() {
                break;
            }
            let end = ends.next().unwrap();
            // Charged for the split only, so never beside this piece's build.
            let reader_charge = self.read_charge(&sources);
            let mut reader = crate::run::ReadWorkspace::new();
            let mut replacements = Vec::with_capacity(sources.len());
            for source in sources.drain(..) {
                if let Some(run) = source
                    .run
                    .bounded(None, end.as_deref(), &mut reader)
                    .map_err(ReadError::from)?
                {
                    self.inputs.push(view_of(&source, run));
                }
                let remainder = if let Some(end) = &end {
                    source
                        .run
                        .bounded(Some(end), None, &mut reader)
                        .map_err(ReadError::from)?
                        .map(|run| view_of(&source, run))
                } else {
                    None
                };
                replacements.push((source, remainder));
            }
            drop(reader);
            drop(reader_charge);
            if self.inputs.is_empty() && selected.is_empty() {
                sources.extend(replacements.into_iter().map(|(source, _)| source));
                continue;
            }
            #[cfg(test)]
            if self
                .engine
                .fail_piece
                .load(std::sync::atomic::Ordering::Relaxed)
                == piece_count + 1
            {
                return Err(CompactionError::Stale);
            }
            self.inputs.extend(selected.iter().cloned());
            #[cfg(test)]
            self.trace_cuts.lock().unwrap().extend(end.clone());
            #[cfg(feature = "diagnostics")]
            let build_started = std::time::Instant::now();
            let BuiltCompaction {
                job,
                output,
                charge,
            } = self.build_with_threads(workspace, threads)?;
            self = job;
            #[cfg(feature = "diagnostics")]
            {
                piece_build_ns = piece_build_ns.saturating_add(
                    build_started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
                );
            }
            let part = self.publish_piece(output, &replacements, &selected)?;
            #[cfg(feature = "diagnostics")]
            {
                thread_busy_ns = thread_busy_ns.saturating_add(
                    build_started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64,
                );
            }
            #[cfg(test)]
            if replacements.iter().all(|(_, r)| r.is_none())
                && pieces_bottom.iter().all(Vec::is_empty)
            {
                let hook = self.engine.after_piece_publish.lock().unwrap().take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            // The selected bottom runs and old sources also pin inputs.
            self.inputs.clear();
            drop(selected);
            sources.extend(
                replacements
                    .into_iter()
                    .filter_map(|(_, remainder)| remainder),
            );
            drop(charge);
            #[cfg(feature = "diagnostics")]
            diagnostics::observe("piece_after_publish", self.engine.stats());
            piece_count += 1;
            #[cfg(feature = "diagnostics")]
            {
                peak_output = peak_output.max(part.output_bytes + part.output_held_bytes);
            }
            add_report(&mut report, part);
        }
        #[cfg(feature = "diagnostics")]
        {
            let wall_ns = job_started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
            self.engine
                .resources
                .merge_busy_ns
                .fetch_add(wall_ns, std::sync::atomic::Ordering::Relaxed);
            self.engine
                .resources
                .merge_thread_busy_ns
                .fetch_add(thread_busy_ns, std::sync::atomic::Ordering::Relaxed);
            diagnostics::bottom_job(
                piece_count,
                rewritten_bottom,
                report.output_bytes,
                peak_output,
            );
            diagnostics::piece_job(diagnostics::PieceJob {
                mode: "serial",
                dest_level: dest_level(self.dest),
                bottom: self.zero_seq,
                pieces: piece_count,
                max_active: usize::from(piece_count > 0),
                wall_ns,
                piece_build_ns,
                waited_pieces: 0,
                take_wait_ns: 0,
                capacity: 0,
                output_budget: 0,
                requests: Vec::new(),
                retries: 0,
                input_bytes: report.input_bytes,
                output_bytes: report.output_bytes,
            });
        }
        #[cfg(test)]
        self.emit_trace(report.output_bytes);
        let _ = piece_count;
        Ok(report)
    }
}

/// A new directory entry shares physical storage and its checkpoint identity.
fn view_of(source: &SharedRun, run: Run<Vec<u8>>) -> SharedRun {
    Arc::new(Published {
        id: source.id,
        checkpoint_crc: source.checkpoint_crc.clone(),
        run,
        largest_block: source.largest_block,
    })
}

fn add_report(sum: &mut CompactionReport, part: CompactionReport) {
    sum.output_bytes += part.output_bytes;
    sum.output_held_bytes += part.output_held_bytes;
    #[cfg(test)]
    {
        sum.outputs += part.outputs;
        sum.stats.records_read += part.stats.records_read;
        sum.stats.records_written += part.stats.records_written;
        sum.stats.versions_dropped += part.stats.versions_dropped;
        sum.stats.copies_collapsed += part.stats.copies_collapsed;
        sum.stats.tombstones_dropped += part.stats.tombstones_dropped;
    }
}

impl CompactionJob<'_> {
    fn publish_piece(
        &self,
        output: crate::run::Compacted,
        sources: &[(SharedRun, Option<SharedRun>)],
        bottom: &[SharedRun],
    ) -> Result<CompactionReport, CompactionError> {
        let report = self.report(&self.inputs, &output);
        #[cfg(feature = "diagnostics")]
        diagnostics::observe("piece_before_publish", self.engine.stats());
        let outputs: Vec<_> = published(output.runs).collect();
        let mut state = self.engine.write_shared();
        let Some(space) = state.keyspaces.get_mut(&self.keyspace) else {
            return Ok(CompactionReport::default());
        };
        space
            .levels
            .replace_piece(sources, bottom, &outputs, self.dest)
            .map_err(|_| CompactionError::Stale)?;
        #[allow(irrefutable_let_patterns, reason = "test-only destinations")]
        if let Dest::Level(level) = self.dest {
            let stored = output.output_bytes + output.held_bytes;
            space
                .levels
                .record_merge(level, output.logical_bytes, stored);
        }
        let removed: Vec<_> = bottom
            .iter()
            .chain(sources.iter().map(|(run, _)| run))
            .cloned()
            .collect();
        space.runs.remove_named(&removed);
        space
            .runs
            .extend(sources.iter().filter_map(|(_, r)| r.clone()));
        space.runs.extend(outputs.iter().cloned());
        #[cfg(test)]
        self.trace_outputs
            .lock()
            .unwrap()
            .extend(outputs.iter().cloned());
        state.published(
            [self.keyspace],
            &self.engine.gates.level0_flushes,
            &self.engine.gates.dir_version,
        );
        self.engine.pacing.release(output.stats.source_input_bytes);
        state.retire_runs(self.keyspace, &removed);
        #[cfg(feature = "diagnostics")]
        {
            let (mut blocks, mut raw, mut segments) = (0, 0, 0);
            for run in bottom {
                let view = run.run.view();
                blocks += view.block_count() as u64;
                raw += run.run.merged_raw_len() as u64;
                segments += view.segment_count() as u64;
            }
            self.engine.chunks.bottom_inputs(blocks, raw, segments);
            let copied_raw = output.copied.raw as usize;
            #[allow(irrefutable_let_patterns, reason = "test-only destinations")]
            if let Dest::Level(level) = self.dest {
                self.engine.chunks.work(
                    crate::chunk::work_slot(Some(level), true),
                    self.inputs
                        .iter()
                        .map(|r| r.run.merged_raw_len())
                        .sum::<usize>()
                        - copied_raw,
                    outputs.iter().map(|r| r.run.raw_len()).sum::<usize>() - copied_raw,
                    report.output_bytes,
                );
            }
        }
        drop(state);
        self.engine.evict_reader_caches();
        Ok(report)
    }
}

#[cfg(test)]
mod tests;
