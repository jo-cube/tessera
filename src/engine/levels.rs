//! Scheduling metadata and shared run pages, owned under the state lock.
//!
//! Level 0 holds flushed runs in publication order and may overlap. Deeper
//! levels are sorted and strictly disjoint. Every live run belongs to one
//! level. Readers share immutable versions of these pages through the run
//! directory, resolving versions by sequence rather than level number.
//! Checkpoints preserve membership and level-0 flush tags. Scheduling cursors
//! and size estimates restart on recovery, except that a multi-level store
//! seeds its bottom merge ratio from the recovered bottom runs. Level 0 is
//! kept by its own owner,
//! [`Level0`]; named edits maintain physical backing counts per deeper level
//! without whole-level walks.

use std::collections::{BTreeSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use crate::memtable::FlushCuts;
use crate::run::workspace_estimate_for;

use super::backings::Backings;
use super::level0::Level0;
use super::pages::Pages;
use super::{NOT_EMPTY, SharedRun, physical_runs};

/// Level 1's least target, in segments.
const BASE_SEGMENTS: usize = 4;

/// A flush is split at level 1's boundaries into pieces of at least this
/// fraction of a run length of input...
const FLUSH_MIN_PIECE: usize = 8;

/// ... and at most this many pieces per run length.
const FLUSH_MAX_PIECES: usize = 8;

/// What one compaction step does, chosen from metadata alone.
#[derive(Debug)]
pub(super) enum Plan {
    /// Nothing is due.
    Idle,
    /// Merge level 0's oldest `sources`, the tickets of a tail, with each
    /// other only, into one tail run that stays in level 0.
    Tail { sources: Vec<SharedRun> },
    /// Relabel `run` from `level` to the next, which it overlaps nowhere.
    Move { level: usize, run: SharedRun },
    /// Merge `sources` of `level` with the runs `dests` of the next level
    /// that they overlap, into the next level.
    Merge {
        level: usize,
        sources: Vec<SharedRun>,
        dests: Vec<SharedRun>,
        /// Smallest keys of the runs below the destination within the
        /// job's range, at which outputs are cut to bound their next job.
        below: Vec<Vec<u8>>,
    },
    /// Merge adjacent small runs of `level` whose sum fits one target run.
    Neighbours { level: usize, runs: Vec<SharedRun> },
    /// Rewrite an isolated run to discard its tombstones or old versions.
    Clean { level: usize, run: SharedRun },
}

/// What a requested tail generation becomes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Tail {
    /// One tail run in level 0, merged from the tail's tickets only: a
    /// complete pass. It counts as those tickets.
    Level0,
    /// Merged below level 0, rewritten if that discards filters or
    /// tombstones: a quiet period.
    Promote,
}

/// The level-0 cascade: the tickets being merged down together.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cascade {
    /// No cascade is open.
    Idle,
    /// A full generation of tickets, up to flush tag `end`.
    Generation { end: u64 },
    /// A requested tail: the tickets up to flush tag `end`, merged as `kind`.
    Tail { end: u64, kind: Tail },
}

impl Cascade {
    /// The highest level-0 flush tag the open cascade covers.
    fn end(self) -> Option<u64> {
        match self {
            Self::Idle => None,
            Self::Generation { end } | Self::Tail { end, .. } => Some(end),
        }
    }

    /// The kind of tail the open cascade is, if it is one.
    fn tail(self) -> Option<Tail> {
        match self {
            Self::Tail { kind, .. } => Some(kind),
            _ => None,
        }
    }
}

/// Scheduling bounds on optional fan-in, from the internal policy.
#[derive(Clone, Copy, Debug)]
pub(super) struct Fit {
    pub(super) max_inputs: usize,
    /// Soft bytes of optional inputs.
    pub(super) max_bytes: usize,
    pub(super) max_workspace_bytes: usize,
    /// Level 0 is compacted once it holds runs of this many flushes.
    pub(super) trigger: usize,
    /// The flushes level 0 may hold before writers wait.
    pub(super) level0_stop: usize,
    /// The engine's run length, which bounds a segment.
    pub(super) target_run_len: usize,
    /// Configured stored block target, which bounds builder workspace.
    pub(super) block_size: usize,
}

impl Fit {
    pub(super) fn with_block_size(mut self, block_size: usize) -> Self {
        self.block_size = block_size;
        self
    }

    fn fits(&self, inputs: usize, bytes: usize, workspace: usize) -> bool {
        inputs <= self.max_inputs
            && bytes <= self.max_bytes
            && workspace <= self.max_workspace_bytes
    }
}

/// Where a publication's outputs go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Dest {
    /// Into this level in key order beside its other runs; into level 0
    /// only as a tail run, in its inputs' place.
    Level(usize),
    /// Into `level` if they fit there, or else into level 0 as a new flush:
    /// for the tests' arbitrary merges.
    #[cfg(test)]
    Anywhere(usize),
}

/// How much a keyspace's levels need compaction, compared across keyspaces
/// to choose the one compaction serves: a level 0 at the writer stop first,
/// then the highest level score, then small neighbours to merge.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Score {
    class: u8,
    /// The score as a fraction, compared exactly.
    numerator: usize,
    denominator: usize,
}

impl Score {
    fn new(class: u8, numerator: usize, denominator: usize) -> Self {
        Self {
            class,
            numerator,
            denominator,
        }
    }
}

impl Ord for Score {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let left = self.numerator as u128 * other.denominator as u128;
        let right = other.numerator as u128 * self.denominator as u128;
        self.class.cmp(&other.class).then(left.cmp(&right))
    }
}

impl PartialOrd for Score {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Score {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for Score {}

/// Why levels refused a change: what selection saw has since changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Stale;

pub(super) use super::level0::FlushTicket;

/// Where a run is.
#[derive(Clone, Copy, Debug)]
enum Place {
    /// In level 0.
    Level0,
    /// At position `at` of `level`, below level 0.
    Deeper { level: usize, at: usize },
}

impl Place {
    fn level(self) -> usize {
        match self {
            Place::Level0 => 0,
            Place::Deeper { level, .. } => level,
        }
    }
}

pub(super) struct Levels {
    level0: Level0,
    ratio: usize,
    /// Levels 1 and deeper, level 1 first: each sorted and disjoint.
    deeper: Vec<Pages<SharedRun>>,
    /// Physical bytes of each deeper level, beside `deeper`.
    backings: Vec<Backings>,
    /// Per level, the key after the last source taken from it.
    cursors: Vec<Vec<u8>>,
    /// Logical bytes (keys, values and per-record overhead, as run lengths
    /// count them) and stored bytes of every flush folded into cascades so far.
    flushed_logical: u64,
    flushed_stored: u64,
    /// Unfolded `(tag, logical, stored)` flush sizes, in tag order.
    pending_flushes: VecDeque<(u64, u64, u64)>,
    /// The open level-0 cascade. Only [`Self::prepare_cascade`] opens and
    /// closes it, and [`Self::abandon_cascade`] ends it for a reclaim step.
    cascade: Cascade,
    /// The newest ticket a requested tail covers, and its kind, until merged.
    tail_end: Option<(u64, Tail)>,
    /// Cascades opened.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) cascades: u64,
    /// Per level, the logical and stored bytes merges have published into
    /// it, for the stored size of a full run there.
    merged: Vec<(u64, u64)>,
    /// Checkpoints write level-0 flush tags in reverse, out of order.
    #[cfg(test)]
    reversed_tags: bool,
}

fn bytes_of(run: &SharedRun) -> usize {
    run.run.stored_len() + run.run.held_bytes()
}

/// Whether `run` carries state that the bottom level must not retain:
/// non-zero sequence numbers, a key filter, tombstones or dead versions.
pub(super) fn unnormalised_bottom(run: &SharedRun) -> bool {
    run.run.max_seq() != 0 || run.run.filter_bytes() != 0 || run.run.reclaimable()
}

fn total_bytes(runs: &[SharedRun]) -> usize {
    physical_runs(runs).map(bytes_of).sum()
}

fn min_of(run: &SharedRun) -> &[u8] {
    run.run.key_range().expect(NOT_EMPTY).min
}

fn max_of(run: &SharedRun) -> &[u8] {
    run.run.key_range().expect(NOT_EMPTY).max
}

/// The smallest key above `key`.
fn after(key: &[u8]) -> Vec<u8> {
    let mut next = key.to_vec();
    next.push(0);
    next
}

/// The runs of a sorted, disjoint level whose ranges share a key with
/// `lo..=hi`, by binary search.
fn overlapping(level: &Pages<SharedRun>, lo: &[u8], hi: &[u8]) -> Range<usize> {
    let start = level.partition_point(|run| max_of(run) < lo);
    let end = level.partition_point(|run| min_of(run) <= hi);
    start..end.max(start)
}

fn workspace(runs: &[&SharedRun], block_size: usize) -> usize {
    workspace_estimate_for(runs.iter().map(|run| run.largest_block), block_size)
}

fn all_disjoint(sources: &[SharedRun], below: &Pages<SharedRun>) -> bool {
    if sources
        .iter()
        .any(|r| !overlapping(below, min_of(r), max_of(r)).is_empty())
    {
        return false;
    }
    let mut spans: Vec<_> = sources.iter().map(|r| (min_of(r), max_of(r))).collect();
    spans.sort_unstable_by_key(|&(lo, _)| lo);
    spans.windows(2).all(|p| p[0].1 < p[1].0)
}

impl Levels {
    /// Level 0 and one empty level below it.
    pub(super) fn new(ratio: usize) -> Self {
        Self {
            level0: Level0::default(),
            ratio,
            deeper: vec![Pages::default()],
            backings: vec![Backings::default()],
            cursors: vec![Vec::new(), Vec::new()],
            flushed_logical: 0,
            flushed_stored: 0,
            pending_flushes: VecDeque::new(),
            cascade: Cascade::Idle,
            tail_end: None,
            #[cfg(any(test, feature = "diagnostics"))]
            cascades: 0,
            merged: vec![(0, 0); 2],
            #[cfg(test)]
            reversed_tags: false,
        }
    }

    /// Structural checkpoint order: level 0 in publication order, then each
    /// disjoint level in key order. Flush tags preserve level-0 backpressure.
    pub(super) fn checkpoint_runs(&self) -> Vec<(usize, u64, SharedRun)> {
        #[cfg_attr(not(test), allow(unused_mut))]
        let mut runs: Vec<_> = self
            .level0
            .entries()
            .map(|(tag, run)| (0, tag, Arc::clone(run)))
            .collect();
        #[cfg(test)]
        if self.reversed_tags {
            let tags: Vec<u64> = runs.iter().rev().map(|&(_, tag, _)| tag).collect();
            for (entry, tag) in runs.iter_mut().zip(tags) {
                entry.1 = tag;
            }
        }
        let deeper = self
            .deeper
            .iter()
            .enumerate()
            .flat_map(|(at, runs)| runs.iter().map(move |run| (at + 1, 0, Arc::clone(run))));
        runs.extend(deeper);
        runs
    }

    #[cfg(feature = "diagnostics")]
    pub(super) fn next_flush(&self) -> u64 {
        self.level0.next_tag()
    }

    /// The level-0 runs and their flushes.
    pub(super) fn level0(&self) -> &Level0 {
        &self.level0
    }

    /// The tickets of the flushes level 0 holds runs of.
    #[cfg(test)]
    pub(super) fn tickets(&self) -> &std::collections::BTreeMap<u64, FlushTicket> {
        self.level0.tickets()
    }

    /// The runs of `level`, below level 0.
    fn level(&self, level: usize) -> &Pages<SharedRun> {
        &self.deeper[level - 1]
    }

    /// Stored and held bytes of `level`.
    fn bytes(&self, level: usize) -> usize {
        match level {
            0 => self.level0.bytes(),
            _ => self.backings[level - 1].total(),
        }
    }

    /// Restore the recorded shape without compacting or changing sequences.
    pub(super) fn recovered(runs: &[(usize, u64, SharedRun)], depth: usize, ratio: usize) -> Self {
        let mut levels = Self::new(ratio);
        levels.deeper.resize_with(depth.max(1), Pages::default);
        levels.backings.resize_with(depth.max(1), Backings::default);
        levels.cursors.resize_with(depth.max(1) + 1, Vec::new);
        levels.merged.resize(depth.max(1) + 1, (0, 0));
        for (level, _, run) in runs.iter().filter(|&&(level, _, _)| level > 0) {
            levels.deeper[level - 1].push(Arc::clone(run));
            levels.backings[level - 1].acquire(run);
            if depth > 1 && *level == depth {
                levels.record_merge(*level, run.run.logical_len(), bytes_of(run));
            }
        }
        levels.level0 = Level0::recovered(
            runs.iter()
                .filter(|&&(level, _, _)| level == 0)
                .map(|(_, tag, run)| (run, *tag)),
        );
        levels
    }

    pub(super) fn depth(&self) -> usize {
        self.deeper.len()
    }

    pub(super) fn has_level0(&self) -> bool {
        !self.level0.is_empty()
    }

    /// Flushes level 0 holds runs of.
    pub(super) fn level0_flushes(&self) -> usize {
        self.level0.flushes()
    }

    /// Each level's runs and bytes, level 0 first.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn shape(&self) -> Vec<(usize, usize)> {
        let deeper = (1..=self.depth()).map(|level| (self.level(level).len(), self.bytes(level)));
        std::iter::once((self.level0.len(), self.level0.bytes()))
            .chain(deeper)
            .collect()
    }

    /// The runs of each level, level 0 first.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn runs(&self) -> Vec<Pages<SharedRun>> {
        std::iter::once(self.level0.runs().cloned().collect())
            .chain(self.deeper.iter().cloned())
            .collect()
    }

    /// The runs of each level below level 0, level 1 first.
    pub(super) fn deeper(&self) -> &[Pages<SharedRun>] {
        &self.deeper
    }

    /// The runs of the bottom level.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn bottom(&self) -> &Pages<SharedRun> {
        self.level(self.depth())
    }

    /// Adds a flush's runs, disjoint and in key order, to level 0, built
    /// from `logical` bytes of records. Panics if they are not.
    pub(super) fn push_flush(&mut self, runs: &[SharedRun], logical: usize) {
        let flush = self.level0.add_flush(runs);
        let stored = runs.iter().map(bytes_of).sum::<usize>();
        self.pending_flushes
            .push_back((flush, logical as u64, stored as u64));
    }

    pub(super) fn commit_flush_bytes(&mut self, cutoff: Option<u64>) {
        while self
            .pending_flushes
            .front()
            .is_some_and(|&(tag, _, _)| cutoff.is_none_or(|end| tag <= end))
        {
            let (_, l, s) = self.pending_flushes.pop_front().unwrap();
            self.flushed_logical = self.flushed_logical.saturating_add(l);
            self.flushed_stored = self.flushed_stored.saturating_add(s);
        }
    }

    fn flushed_totals(&self, cutoff: Option<u64>) -> (u64, u64) {
        self.pending_flushes
            .iter()
            .take_while(|&&(tag, _, _)| cutoff.is_none_or(|end| tag <= end))
            .fold(
                (self.flushed_logical, self.flushed_stored),
                |(l, s), &(_, dl, ds)| (l.saturating_add(dl), s.saturating_add(ds)),
            )
    }

    fn nth_flush_tag(&self, n: usize) -> Option<u64> {
        self.level0.nth_flush_tag(n)
    }

    fn generation_l0_len(&self, end: u64) -> usize {
        self.level0.len_through(end)
    }

    /// Records the newest flush's ticket.
    pub(super) fn record_ticket(&mut self, accepted: usize, timing: bool) {
        self.level0.record_ticket(FlushTicket { accepted, timing });
    }

    /// Where a flush is split: at the smallest keys of level 1's runs, so
    /// that each piece's level-0 job meets fewer of them.
    pub(super) fn flush_cuts(&self, target_run_len: usize) -> FlushCuts {
        FlushCuts {
            at: self
                .level(1)
                .iter()
                .map(|run| min_of(run).to_vec())
                .collect(),
            min_piece: (target_run_len / FLUSH_MIN_PIECE).max(1),
            max_pieces: FLUSH_MAX_PIECES,
        }
    }

    /// Cuts for a quiet tail flush: when level 0 holds runs and level 1 exists,
    /// align to the level-1 boundaries of the oldest level-0 flush group so
    /// each tail slice merges in the same settle job as the overlapping slice
    /// instead of spanning all of level 1 and forcing a second rewrite.
    pub(super) fn quiet_flush_cuts(&self, target_run_len: usize) -> FlushCuts {
        let Some(oldest) = self.level0.groups().next() else {
            return self.flush_cuts(target_run_len);
        };
        let l1 = self.level(1);
        if l1.is_empty() {
            return self.flush_cuts(target_run_len);
        }
        let mut at = Vec::new();
        for run in &oldest.runs {
            let min = min_of(run);
            let idx = l1.partition_point(|below| min_of(below) <= min);
            if let Some(pos) = idx.checked_sub(1)
                && pos > 0
            {
                let bound = min_of(&l1[pos]);
                if at
                    .last()
                    .is_none_or(|prev: &Vec<u8>| prev.as_slice() < bound)
                {
                    at.push(bound.to_vec());
                }
            }
        }
        if at.is_empty() {
            return self.flush_cuts(target_run_len);
        }
        let max_pieces = (at.len() + 1).min(FLUSH_MAX_PIECES);
        FlushCuts {
            at,
            min_piece: 1,
            max_pieces,
        }
    }

    #[cfg(feature = "diagnostics")]
    pub(super) fn is_bottom(&self, run: &SharedRun) -> bool {
        self.find(run)
            .is_some_and(|place| place.level() == self.depth())
    }

    /// The level holding `run`.
    #[cfg(test)]
    pub(super) fn level_of(&self, run: &SharedRun) -> Option<usize> {
        self.find(run).map(Place::level)
    }

    /// Identities `(level, l0_tag, min_key, max_key)` for step tracing in tests.
    #[cfg(test)]
    pub(super) fn run_identities(&self, runs: &[SharedRun]) -> Vec<super::RunIdentity> {
        runs.iter()
            .map(|r| {
                let place = self.find(r).expect("selected run in levels");
                let range = r.run.key_range().expect(NOT_EMPTY);
                (
                    place.level(),
                    self.level0.tag_of(r),
                    range.min.to_vec(),
                    range.max.to_vec(),
                )
            })
            .collect()
    }

    /// Where `run` is, by identity and search.
    fn find(&self, run: &SharedRun) -> Option<Place> {
        if self.level0.tag_of(run).is_some() {
            return Some(Place::Level0);
        }
        let min = min_of(run);
        self.deeper.iter().enumerate().find_map(|(at_level, runs)| {
            let at = runs.partition_point(|other| min_of(other) < min);
            runs.get(at)
                .filter(|other| Arc::ptr_eq(other, run))
                .map(|_| Place::Deeper {
                    level: at_level + 1,
                    at,
                })
        })
    }

    /// Replaces `inputs` with `outputs`, which are in key order and
    /// disjoint, placing them as `dest` says. Checks everything before
    /// changing anything: on [`Stale`] the levels are as they were.
    pub(super) fn replace(
        &mut self,
        inputs: &[SharedRun],
        outputs: &[SharedRun],
        dest: Dest,
    ) -> Result<(), Stale> {
        let mut found = Vec::with_capacity(inputs.len());
        let mut input_ids = BTreeSet::new();
        for input in inputs {
            if !input_ids.insert(Arc::as_ptr(input) as usize) {
                return Err(Stale);
            }
            found.push(self.find(input).ok_or(Stale)?);
        }
        for pair in outputs.windows(2) {
            if max_of(&pair[0]) >= min_of(&pair[1]) {
                return Err(Stale);
            }
        }
        let is_input = |run: &SharedRun| input_ids.contains(&(Arc::as_ptr(run) as usize));
        let span = outputs
            .first()
            .zip(outputs.last())
            .map(|(first, last)| (min_of(first).to_vec(), max_of(last).to_vec()));
        let fits_level = |level: usize| -> bool {
            let Some((lo, hi)) = &span else {
                return true;
            };
            let Some(runs) = level.checked_sub(1).and_then(|at| self.deeper.get(at)) else {
                return false;
            };
            let range = overlapping(runs, lo, hi);
            runs.range(range).all(is_input)
        };
        let dest = match dest {
            #[cfg(test)]
            Dest::Anywhere(level) if level >= 1 && fits_level(level) => Dest::Level(level),
            #[cfg(test)]
            Dest::Anywhere(_) => {
                self.remove(inputs, &found);
                self.push_flush(outputs, 0);
                return Ok(());
            }
            Dest::Level(0) if found.iter().all(|place| place.level() == 0) => {
                self.level0.merge_tail(inputs, outputs);
                return Ok(());
            }
            Dest::Level(level) if level >= 1 && fits_level(level) => dest,
            Dest::Level(_) => return Err(Stale),
        };
        match dest {
            Dest::Level(level) => {
                self.remove(inputs, &found);
                let runs = &mut self.deeper[level - 1];
                let at = match &span {
                    Some((lo, _)) => runs.partition_point(|run| max_of(run) < lo.as_slice()),
                    None => 0,
                };
                runs.splice(at..at, outputs.iter().cloned());
                for run in outputs {
                    self.backings[level - 1].acquire(run);
                }
            }
            #[cfg(test)]
            Dest::Anywhere(_) => unreachable!("resolved above"),
        }
        Ok(())
    }

    /// Removes `runs`, found at `places`.
    fn remove(&mut self, runs: &[SharedRun], places: &[Place]) {
        let mut deeper: Vec<(usize, usize)> = places
            .iter()
            .filter_map(|&place| match place {
                Place::Deeper { level, at } => Some((level, at)),
                Place::Level0 => None,
            })
            .collect();
        // Back to front, so that earlier positions stay valid.
        deeper.sort_unstable_by(|a, b| b.cmp(a));
        for (level, at) in deeper {
            let run = self.deeper[level - 1].remove(at);
            self.backings[level - 1].release(&run);
        }
        for (run, place) in runs.iter().zip(places) {
            if let Place::Level0 = place {
                self.level0.replace(run, &[]);
            }
        }
    }

    /// Publish one bottom piece and narrow its level-0 sources, preserving
    /// publication order and flush tags. Validate everything before changing it.
    pub(super) fn replace_piece(
        &mut self,
        sources: &[(SharedRun, Option<SharedRun>)],
        bottom: &[SharedRun],
        outputs: &[SharedRun],
        dest: Dest,
    ) -> Result<(), Stale> {
        for (old, new) in sources {
            let Some(Place::Level0) = self.find(old) else {
                return Err(Stale);
            };
            if let Some(new) = new {
                let (old_range, new_range) =
                    (old.run.key_range().unwrap(), new.run.key_range().unwrap());
                if new_range.min < old_range.min || new_range.max > old_range.max {
                    return Err(Stale);
                }
            }
        }
        self.replace(bottom, outputs, dest)?;
        for (old, new) in sources {
            self.level0.replace(old, new.as_slice());
        }
        Ok(())
    }

    /// Install disjoint views in place of L0 sources without changing their
    /// flush tags. Each view shares the original physical run and sequences.
    pub(super) fn split_sources(
        &mut self,
        sources: &[(SharedRun, Vec<SharedRun>)],
    ) -> Result<(), Stale> {
        for (old, views) in sources {
            let Some(Place::Level0) = self.find(old) else {
                return Err(Stale);
            };
            if views.is_empty()
                || views
                    .iter()
                    .any(|r| r.run.storage_id() != old.run.storage_id())
            {
                return Err(Stale);
            }
            for pair in views.windows(2) {
                if max_of(&pair[0]) >= min_of(&pair[1]) {
                    return Err(Stale);
                }
            }
        }
        for (old, views) in sources {
            self.level0.replace(old, views);
        }
        Ok(())
    }

    /// Relabels `run` from `level` to the next level, which must have no
    /// run overlapping it.
    pub(super) fn move_down(&mut self, level: usize, run: &SharedRun) -> Result<(), Stale> {
        match self.find(run) {
            Some(place) if place.level() == level && level < self.depth() => {}
            _ => return Err(Stale),
        }
        self.replace(
            std::slice::from_ref(run),
            std::slice::from_ref(run),
            Dest::Level(level + 1),
        )?;
        if level > 0 {
            self.cursors[level] = after(max_of(run));
        }
        Ok(())
    }

    /// Notes that a job took `source` from `level`, so that the next starts
    /// after it.
    pub(super) fn advance(&mut self, level: usize, source: &[u8]) {
        if level > 0 {
            self.cursors[level] = after(source);
        }
    }

    /// The published runs outside `inputs` whose ranges share a key with
    /// `lo..=hi` and may hold a record at or below `max_seq` (all if `None`):
    /// level 0 by scan, plus every deeper level by search.
    pub(super) fn others(
        &self,
        inputs: &[SharedRun],
        lo: &[u8],
        hi: &[u8],
        max_seq: Option<u64>,
    ) -> Vec<SharedRun> {
        let is_input = |run: &SharedRun| inputs.iter().any(|input| Arc::ptr_eq(input, run));
        let level0 = self
            .level0
            .runs()
            .filter(|run| min_of(run) <= hi && lo <= max_of(run));
        let deeper = self
            .deeper
            .iter()
            .flat_map(|runs| runs.range(overlapping(runs, lo, hi)));
        level0
            .chain(deeper)
            .filter(|run| max_seq.is_none_or(|newest| run.run.min_seq() <= newest))
            .filter(|run| !is_input(run))
            .cloned()
            .collect()
    }

    /// The stored and held bytes of a full run, considering only flushes up to
    /// `cutoff` (or all flushes if `None`).
    pub(super) fn segment(&self, fit: &Fit, cutoff: Option<u64>) -> usize {
        let target = fit.target_run_len.max(1);
        let (flushed_logical, flushed_stored) = self.flushed_totals(cutoff);
        if flushed_logical > 0 {
            let scaled = target as u128 * flushed_stored as u128 / flushed_logical as u128;
            return (scaled as usize).clamp(1, target);
        }
        let ratio_of = |runs: &mut dyn Iterator<Item = &SharedRun>| -> Option<usize> {
            let (logical, stored) = runs.fold((0u128, 0u128), |(l, s), r| {
                (l + r.run.logical_len() as u128, s + bytes_of(r) as u128)
            });
            (target as u128 * stored)
                .checked_div(logical)
                .map(|scaled| (scaled as usize).clamp(1, target))
        };
        ratio_of(&mut self.deeper.iter().flatten())
            .or_else(|| ratio_of(&mut self.level0.runs_through(cutoff)))
            .unwrap_or(target)
            .clamp(1, target)
    }

    /// Notes that a merge published runs of `logical` bytes of records,
    /// stored in `stored` bytes, into `level`.
    pub(super) fn record_merge(&mut self, level: usize, logical: usize, stored: usize) {
        if let Some((l, s)) = self.merged.get_mut(level) {
            *l = l.saturating_add(logical as u64);
            *s = s.saturating_add(stored as u64);
        }
    }

    /// The stored and held bytes of a full run in `level`: the run length at
    /// the ratio merges into that level have had, once they have written a
    /// run length; before that, [`Self::segment`]. Merged data can be far
    /// denser than flushed data, so a full run there must not look small.
    pub(super) fn level_segment(&self, level: usize, fit: &Fit, cutoff: Option<u64>) -> usize {
        let target = fit.target_run_len.max(1);
        match self.merged.get(level) {
            Some(&(logical, stored)) if level > 0 && logical >= target as u64 => {
                let scaled = target as u128 * stored as u128 / logical as u128;
                (scaled as usize).clamp(1, target)
            }
            _ => self.segment(fit, cutoff),
        }
    }

    /// Full-run stored estimate for `level` using only flushes already folded
    /// into past cascades, ignoring uncommitted level-0 arrivals.
    fn committed_level_segment(&self, level: usize, fit: &Fit) -> usize {
        let target = fit.target_run_len.max(1);
        if let Some(&(logical, stored)) = self.merged.get(level)
            && level > 0
            && logical >= target as u64
        {
            let scaled = target as u128 * stored as u128 / logical as u128;
            return (scaled as usize).clamp(1, target);
        }
        if self.flushed_logical > 0 {
            let scaled =
                target as u128 * self.flushed_stored as u128 / self.flushed_logical as u128;
            return (scaled as usize).clamp(1, target);
        }
        let (logical, stored) = self
            .deeper
            .iter()
            .flatten()
            .fold((0u128, 0u128), |(l, s), r| {
                (l + r.run.logical_len() as u128, s + bytes_of(r) as u128)
            });
        (target as u128 * stored)
            .checked_div(logical)
            .map_or(target, |scaled| (scaled as usize).clamp(1, target))
    }

    /// Level 1's least target: [`BASE_SEGMENTS`] full runs at the bottom
    /// level's compression ratio.
    fn base(&self, fit: &Fit, cutoff: Option<u64>) -> usize {
        BASE_SEGMENTS.saturating_mul(self.level_segment(self.depth(), fit, cutoff))
    }

    fn target(&self, level: usize, base: usize) -> usize {
        let last = self.depth();
        let shrink = self.ratio.saturating_pow((last - level) as u32);
        (self.bytes(last) / shrink).max(base)
    }

    /// Adds empty levels under level 0 while the last level is too large
    /// for the levels above it: dynamic level sizing. Moves nothing.
    /// Returns how many were added.
    pub(super) fn insert_levels(&mut self, fit: &Fit, cutoff: Option<u64>) -> usize {
        let base = self.base(fit, cutoff);
        let mut added = 0;
        loop {
            let last = self.depth();
            let shrink = self.ratio.saturating_pow(last as u32 - 1);
            if self.bytes(last) / shrink <= base.saturating_mul(self.ratio) {
                return added;
            }
            self.deeper.insert(0, Pages::default());
            self.backings.insert(0, Backings::default());
            self.cursors.insert(1, Vec::new());
            self.merged.insert(1, (0, 0));
            added += 1;
        }
    }

    /// The highest level-0 flush tag the open cascade covers, if one is open.
    pub(super) fn cascade_end(&self) -> Option<u64> {
        self.cascade.end()
    }

    /// The kind of tail the open cascade is, if it is one.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) fn cascade_tail(&self) -> Option<Tail> {
        self.cascade.tail()
    }

    /// Ends the open cascade, if any, for a reclaim step, which folds every
    /// flush. An abandoned tail keeps its request in `tail_end`, so the next
    /// [`Self::prepare_cascade`] reopens it.
    pub(super) fn abandon_cascade(&mut self) {
        self.cascade = Cascade::Idle;
        self.commit_flush_bytes(None);
    }

    /// Makes the tickets level 0 holds now one generation of their own, the
    /// tail, merged after any full generation of older tickets: as a level-0
    /// tail run, or promoted below level 0.
    pub(super) fn request_tail(&mut self, kind: Tail) {
        if let Some(last) = self.level0.groups().next_back() {
            self.tail_end = Some((last.tag, kind));
        }
    }

    /// Whether the level-0 runs up to flush `end` hold at most one flush.
    fn one_flush(&self, end: u64) -> bool {
        self.level0.one_flush_through(end)
    }

    /// Keyspaces with no deeper runs establish a generation after four flushes.
    fn generation_batch(&self, fit: &Fit) -> usize {
        let batch = fit.trigger.min(fit.level0_stop).max(1);
        if self.deeper.iter().all(Pages::is_empty) {
            batch.min(4)
        } else {
            batch
        }
    }

    /// Advances the generation cascade at a fixed point: closes a completed
    /// cascade, and opens the next when a full generation of tickets is
    /// ready, or a requested tail once no full generation precedes it. A
    /// level-0 tail completes once its tickets are one tail run.
    pub(super) fn prepare_cascade(&mut self, fit: &Fit) {
        if let Some(end) = self.cascade.end() {
            let level0_tail = self.cascade.tail() == Some(Tail::Level0);
            let done = if level0_tail {
                self.one_flush(end)
            } else if self.generation_l0_len(end) == 0 {
                self.insert_levels(fit, Some(end));
                let base = self.base(fit, Some(end));
                self.due_deeper(base).is_none()
                    && self.plan_clean_bottom().is_none()
                    && self.plan_neighbours(fit, Some(end), false).is_none()
            } else {
                false
            };
            if done {
                // A completed level-0 tail answers the requests it covers.
                if level0_tail {
                    self.tail_end = self
                        .tail_end
                        .filter(|&(tail, kind)| tail > end || kind != Tail::Level0);
                }
                self.cascade = Cascade::Idle;
            }
        }
        if self.cascade == Cascade::Idle {
            let batch = self.generation_batch(fit);
            let full = self.nth_flush_tag(batch);
            let tail = match self.tail_end {
                Some((tail, kind)) if full.is_none_or(|end| end > tail) => {
                    let last = self.level0.last_tag_through(tail);
                    let last = last.filter(|&end| kind == Tail::Promote || !self.one_flush(end));
                    self.tail_end = self.tail_end.filter(|_| last.is_some());
                    last.map(|end| (end, kind))
                }
                _ => None,
            };
            if let Some(end) = tail.map(|(end, _)| end).or(full) {
                self.cascade = match tail {
                    Some((_, kind)) => Cascade::Tail { end, kind },
                    None => Cascade::Generation { end },
                };
                #[cfg(any(test, feature = "diagnostics"))]
                {
                    self.cascades += 1;
                }
                self.commit_flush_bytes(Some(end));
                self.insert_levels(fit, Some(end));
            }
        }
    }

    /// The next cascade step: the active generation's level-0 merge, then
    /// deeper due levels, uncontested bottom normalisation and small
    /// neighbours until idle. A level-0 tail merges its tickets with each
    /// other only. Outside a cascade, uncontested bottom runs that need
    /// normalisation are still cleaned as ordinary work.
    pub(super) fn plan(&self, fit: &Fit) -> Plan {
        let batch = self.generation_batch(fit);
        if let Some(end) = self.cascade.end().or_else(|| self.nth_flush_tag(batch)) {
            let gen_len = self.generation_l0_len(end);
            if self.cascade.tail() == Some(Tail::Level0) {
                if self.one_flush(end) {
                    return Plan::Idle;
                }
                let sources = self.level0.runs().take(gen_len).cloned().collect();
                return Plan::Tail { sources };
            }
            if gen_len > 0 {
                return self.plan_generation_l0(gen_len, fit);
            }
            if let Some((level, _, _)) = self.due_deeper(self.base(fit, Some(end))) {
                return self.plan_level(level, fit);
            }
            if let Some(plan) = self.plan_clean_bottom() {
                return plan;
            }
            return self
                .plan_neighbours(fit, Some(end), false)
                .unwrap_or(Plan::Idle);
        }
        if let Some(plan) = self.plan_clean_bottom() {
            return plan;
        }
        self.plan_neighbours(fit, None, true).unwrap_or(Plan::Idle)
    }

    /// How much [`Self::plan`] has to do, or `None` if it would be idle.
    pub(super) fn score(&self, fit: &Fit) -> Option<Score> {
        let batch = self.generation_batch(fit);
        if let Some(end) = self.cascade.end().or_else(|| self.nth_flush_tag(batch)) {
            if self.level0_flushes() >= fit.level0_stop {
                return Some(Score::new(3, 1, 1));
            }
            if self.generation_l0_len(end) > 0 {
                return Some(Score::new(2, 1, 1));
            }
            if let Some((_, numerator, denominator)) = self.due_deeper(self.base(fit, Some(end))) {
                return Some(Score::new(2, numerator, denominator));
            }
            let clean = self.unnormalised_bottom_bytes();
            if clean > 0 {
                return Some(Score::new(1, clean, 1));
            }
            return self
                .plan_neighbours(fit, Some(end), false)
                .map(|_| Score::new(0, 1, 1));
        }
        let clean = self.unnormalised_bottom_bytes();
        if clean > 0 {
            return Some(Score::new(1, clean, 1));
        }
        self.plan_neighbours(fit, None, true)
            .map(|_| Score::new(0, 1, 1))
    }

    /// Whether `run` in the bottom level is contested by any overlapping run
    /// that may hold an older or equal sequence.
    fn bottom_contested(&self, run: &SharedRun) -> bool {
        !self
            .others(
                std::slice::from_ref(run),
                min_of(run),
                max_of(run),
                Some(run.run.max_seq()),
            )
            .is_empty()
    }

    /// An uncontested bottom run that still holds sequence numbers, a key
    /// filter, tombstones or dead versions.
    fn plan_clean_bottom(&self) -> Option<Plan> {
        for run in self.level(self.depth()) {
            if unnormalised_bottom(run) && !self.bottom_contested(run) {
                return Some(Plan::Clean {
                    level: self.depth(),
                    run: Arc::clone(run),
                });
            }
        }
        None
    }

    /// Stored and held bytes of uncontested unnormalised bottom runs, for
    /// debt-ordered scheduling across keyspaces.
    fn unnormalised_bottom_bytes(&self) -> usize {
        self.level(self.depth())
            .iter()
            .filter(|run| unnormalised_bottom(run) && !self.bottom_contested(run))
            .map(bytes_of)
            .sum()
    }

    /// Bytes a reclaiming compaction could free at most: every level above
    /// the last, whose versions merging may discard, and the runs of the
    /// last level holding versions, tombstones, filters or sequences to drop.
    pub(super) fn reclaimable_bytes(&self) -> usize {
        let last = self.depth();
        let above: usize = (0..last).map(|level| self.bytes(level)).sum();
        let below: usize = self
            .level(last)
            .iter()
            .filter(|run| unnormalised_bottom(run))
            .map(bytes_of)
            .sum();
        above + below
    }

    /// The highest-scoring deeper level (`1..last`) over its target.
    fn due_deeper(&self, base: usize) -> Option<(usize, usize, usize)> {
        let mut due: Vec<(usize, usize, usize)> = Vec::new();
        for level in 1..self.depth() {
            let target = self.target(level, base).max(1);
            if self.bytes(level) > target {
                due.push((level, self.bytes(level), target));
            }
        }
        // Highest score first; equal scores, the shallower level.
        due.sort_by(|a, b| {
            let left = a.1 as u128 * b.2 as u128;
            let right = b.1 as u128 * a.2 as u128;
            right.cmp(&left).then(a.0.cmp(&b.0))
        });
        due.first().copied()
    }

    /// Plans the level-0 step for the oldest generation's `gen_len` runs:
    /// moves disjoint non-overlapping runs without rebuilding unless moving
    /// into the bottom level would retain sequence numbers, filters,
    /// tombstones or dead versions; otherwise merges with overlapping level-1
    /// runs (or adjacent bottom runs that fit one target run alongside a
    /// disjoint bottom normalisation).
    fn plan_generation_l0(&self, gen_len: usize, fit: &Fit) -> Plan {
        let sources = self
            .level0
            .runs()
            .take(gen_len)
            .cloned()
            .collect::<Vec<_>>();
        let below = self.level(1);
        if all_disjoint(&sources, below) {
            if self.depth() > 1 || !unnormalised_bottom(&sources[0]) {
                return Plan::Move {
                    level: 0,
                    run: Arc::clone(&sources[0]),
                };
            }
            let lo = sources.iter().map(min_of).min().unwrap();
            let hi = sources.iter().map(max_of).max().unwrap();
            let sources = if overlapping(below, lo, hi).is_empty() {
                sources.to_vec()
            } else {
                vec![Arc::clone(&sources[0])]
            };
            let lo = sources.iter().map(min_of).min().unwrap();
            let target = fit.target_run_len.max(1);
            let mut logical: usize = sources.iter().map(|r| r.run.logical_len()).sum();
            let mut dests: Vec<&SharedRun> = Vec::new();
            let fits_with = |cand: &SharedRun, dests: &[&SharedRun]| -> bool {
                let mut all: Vec<&SharedRun> =
                    sources.iter().chain(dests.iter().copied()).collect();
                all.push(cand);
                let bytes: usize = all.iter().map(|r| bytes_of(r)).sum();
                fit.fits(all.len(), bytes, workspace(&all, fit.block_size))
            };
            if logical < target {
                let pos = below.partition_point(|r| max_of(r) < lo);
                if let Some(prev) = pos.checked_sub(1).and_then(|i| below.get(i))
                    && logical.saturating_add(prev.run.logical_len()) <= target
                    && fits_with(prev, &dests)
                {
                    logical += prev.run.logical_len();
                    dests.push(prev);
                }
                if let Some(next) = below.get(pos)
                    && logical.saturating_add(next.run.logical_len()) <= target
                    && fits_with(next, &dests)
                {
                    dests.push(next);
                }
            }
            return Plan::Merge {
                level: 0,
                sources,
                dests: dests.into_iter().cloned().collect(),
                below: Vec::new(),
            };
        }
        let lo = sources.iter().map(min_of).min().unwrap();
        let hi = sources.iter().map(max_of).max().unwrap();
        let dests = overlapping(below, lo, hi);
        let below_dest = match self.deeper.get(1) {
            Some(runs) => runs
                .range(overlapping(runs, lo, hi))
                .map(|run| min_of(run).to_vec())
                .collect(),
            None => Vec::new(),
        };
        Plan::Merge {
            level: 0,
            sources: sources.to_vec(),
            dests: below.range(dests).cloned().collect(),
            below: below_dest,
        }
    }

    /// Pressure may reclaim versions below ordinary level targets. Every job
    /// still follows the same source, overlap and output-cut policy.
    pub(super) fn plan_reclaim(&self, fit: &Fit) -> Plan {
        let eager = Fit { trigger: 1, ..*fit };
        if let Some((level, _, _)) = self.due_deeper(self.base(&eager, None)) {
            return self.plan_level(level, &eager);
        }
        if self.has_level0() {
            return self.plan_level(0, &eager);
        }
        if let Some(plan) = self.plan_neighbours(&eager, None, false) {
            return plan;
        }
        let last = self.depth();
        for level in 1..last {
            for run in self.level(level) {
                if self.deeper[level..]
                    .iter()
                    .any(|below| !overlapping(below, min_of(run), max_of(run)).is_empty())
                {
                    // Use the existing cursor choice; moving other sources out
                    // of its way also makes finite progress towards this run.
                    return self.plan_level(level, &eager);
                }
            }
        }
        for level in 1..=last {
            for run in self.level(level) {
                let unnormalised = level == last && unnormalised_bottom(run);
                if (run.run.reclaimable() || unnormalised)
                    && self
                        .others(
                            std::slice::from_ref(run),
                            min_of(run),
                            max_of(run),
                            Some(run.run.max_seq()),
                        )
                        .is_empty()
                {
                    return Plan::Clean {
                        level,
                        run: Arc::clone(run),
                    };
                }
            }
        }
        Plan::Idle
    }

    fn plan_level(&self, level: usize, fit: &Fit) -> Plan {
        let source = if level == 0 {
            self.level0.runs().next().expect("a level-0 run")
        } else {
            let here = self.level(level);
            let at = here.partition_point(|run| max_of(run) < self.cursors[level].as_slice());
            &here[if at == here.len() { 0 } else { at }]
        };
        let below = self.level(level + 1);
        let dests = overlapping(below, min_of(source), max_of(source));
        let to_bottom = level + 1 == self.depth();
        if dests.is_empty() && !(to_bottom && unnormalised_bottom(source)) {
            return Plan::Move {
                level,
                run: Arc::clone(source),
            };
        }
        let mut sources = vec![source];
        let size = |sources: &[&SharedRun], dests: &Range<usize>| {
            let runs: Vec<&SharedRun> = sources
                .iter()
                .copied()
                .chain(below.range(dests.clone()))
                .collect();
            // The destination overlap is rewritten once for all selected sources.
            let bytes: usize = sources.iter().map(|run| bytes_of(run)).sum();
            (runs.len(), bytes, workspace(&runs, fit.block_size))
        };
        let (mut lo, mut hi) = (min_of(source), max_of(source));
        let mut dests = dests;
        if level == 0 {
            // Other level-0 runs overlapping the job join it, oldest first,
            // with the level-1 runs they add, while it fits: reads go by
            // sequence and `others` filters level 0 by sequence rather than
            // flush tag, so skipping an older overlapping run stays sound for
            // later cascades, and each level-1 range is rewritten once for
            // all the flushes over it.
            let mut changed = true;
            while changed {
                changed = false;
                for run in self.level0.runs().skip(1) {
                    if sources.iter().any(|taken| Arc::ptr_eq(taken, run))
                        || max_of(run) < lo
                        || hi < min_of(run)
                    {
                        continue;
                    }
                    let (lo2, hi2) = (lo.min(min_of(run)), hi.max(max_of(run)));
                    let dests2 = overlapping(below, lo2, hi2);
                    sources.push(run);
                    let (inputs, bytes, needed) = size(&sources, &dests2);
                    if fit.fits(inputs, bytes, needed) {
                        (lo, hi, dests) = (lo2, hi2, dests2);
                        changed = true;
                    } else {
                        sources.pop();
                    }
                }
            }
        }
        let below_dest = match self.deeper.get(level + 1) {
            Some(runs) => runs
                .range(overlapping(runs, lo, hi))
                .map(|run| min_of(run).to_vec())
                .collect(),
            None => Vec::new(),
        };
        Plan::Merge {
            level,
            sources: sources.into_iter().cloned().collect(),
            dests: below.range(dests).cloned().collect(),
            below: below_dest,
        }
    }

    /// Adjacent runs of a level below 0 whose combined logical length fits
    /// within one target run (and, above the bottom, whose merged range
    /// overlaps at most `ratio` full runs' bytes below).
    fn plan_neighbours(&self, fit: &Fit, cutoff: Option<u64>, committed: bool) -> Option<Plan> {
        let last = self.depth();
        let target = fit.target_run_len.max(1);
        for level in 1..=last {
            let here = self.level(level);
            if here.len() < 2 {
                continue;
            }
            let below_limit = (level < last).then(|| {
                let seg = if committed {
                    self.committed_level_segment(level + 1, fit)
                } else {
                    self.level_segment(level + 1, fit, cutoff)
                };
                self.ratio.saturating_mul(seg)
            });
            let bounded = |first: &SharedRun, last_run: &SharedRun| -> bool {
                let Some(limit) = below_limit else {
                    return true;
                };
                let below = self.level(level + 1);
                let range = overlapping(below, min_of(first), max_of(last_run));
                below.range(range).map(bytes_of).sum::<usize>() <= limit
            };
            for start in 0..here.len() - 1 {
                let (a, b) = (&here[start], &here[start + 1]);
                let mut logical = a.run.logical_len().saturating_add(b.run.logical_len());
                if logical > target || !bounded(a, b) {
                    continue;
                }
                let mut group = vec![a, b];
                let mut bytes = bytes_of(a).saturating_add(bytes_of(b));
                for next in here.range(start + 2..) {
                    let next_logical = logical.saturating_add(next.run.logical_len());
                    let next_bytes = bytes.saturating_add(bytes_of(next));
                    if next_logical > target || !bounded(a, next) {
                        break;
                    }
                    group.push(next);
                    if fit.fits(group.len(), next_bytes, workspace(&group, fit.block_size)) {
                        logical = next_logical;
                        bytes = next_bytes;
                    } else {
                        group.pop();
                        break;
                    }
                }
                return Some(Plan::Neighbours {
                    level,
                    runs: group.into_iter().cloned().collect(),
                });
            }
        }
        None
    }

    /// Makes checkpoints write level-0 flush tags in reverse order.
    #[cfg(test)]
    pub(super) fn reverse_l0_flushes(&mut self) {
        self.reversed_tags = !self.reversed_tags;
    }

    /// Checks the invariants against `runs`, the published set: every run
    /// in exactly one level, deeper levels sorted and strictly disjoint with
    /// exact byte counts, and level 0 as [`Level0::check`] checks it.
    pub(super) fn check<'a>(&self, runs: impl IntoIterator<Item = &'a SharedRun>) {
        let runs: Vec<_> = runs.into_iter().collect();
        let members = self.level0.len() + self.deeper.iter().map(Pages::len).sum::<usize>();
        assert_eq!(members, runs.len(), "levels hold every published run once");
        let mut seen: Vec<*const super::Published> = self
            .level0
            .runs()
            .chain(self.deeper.iter().flatten())
            .map(Arc::as_ptr)
            .collect();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), members, "a run in two levels");
        for run in runs {
            assert!(
                seen.binary_search(&Arc::as_ptr(run)).is_ok(),
                "a published run in no level"
            );
        }
        assert!(!self.deeper.is_empty());
        assert_eq!(self.backings.len(), self.deeper.len());
        assert_eq!(self.cursors.len(), self.deeper.len() + 1);
        assert_eq!(self.merged.len(), self.deeper.len() + 1);
        for level in 1..=self.depth() {
            let runs = self.level(level);
            assert_eq!(
                self.bytes(level),
                total_bytes(&runs.to_vec()),
                "level {level} bytes"
            );
            for pair in runs.iter().zip(runs.iter().skip(1)) {
                assert!(
                    max_of(pair.0) < min_of(pair.1),
                    "level {level} is not sorted and disjoint"
                );
            }
        }
        self.level0.check();
    }
}

#[cfg(test)]
mod generation_tests {
    use super::*;
    use crate::block::Value;
    use crate::engine::{CompactionPolicy, Published};
    use crate::run::{Codec, RunBuilder};
    use std::sync::OnceLock;

    fn run() -> SharedRun {
        let mut builder = RunBuilder::new(Codec::None);
        builder.add(b"key", 1, Value::Bytes(b"value")).unwrap();
        let run = builder.finish();
        Arc::new(Published {
            id: 1,
            largest_block: run.largest_block(),
            run,
            checkpoint_crc: OnceLock::new(),
        })
    }

    #[test]
    fn first_generation_starts_at_four_flushes_only_with_empty_deeper_levels() {
        let fit = CompactionPolicy::default().fit(1 << 20, 20);
        for below in [None, Some(1), Some(2)] {
            let mut levels = match below {
                Some(level) => Levels::recovered(&[(level, 0, run())], level, 10),
                None => Levels::new(10),
            };
            let trigger = if below.is_none() { 4 } else { 8 };
            for flush in 1..=trigger {
                levels.push_flush(&[run()], 100);
                if flush < trigger {
                    assert!(matches!(levels.plan(&fit), Plan::Idle));
                    assert!(levels.score(&fit).is_none());
                } else {
                    assert!(!matches!(levels.plan(&fit), Plan::Idle));
                    assert!(levels.score(&fit).is_some());
                }
                levels.prepare_cascade(&fit);
                assert_eq!(
                    levels.cascade,
                    if flush == trigger {
                        Cascade::Generation {
                            end: trigger as u64 - 1,
                        }
                    } else {
                        Cascade::Idle
                    }
                );
            }
        }
        let levels = Levels::new(10);
        for trigger in [1, 2, 4, 8] {
            let fit = Fit { trigger, ..fit };
            assert_eq!(levels.generation_batch(&fit), trigger.min(4));
        }
        assert_eq!(
            levels.generation_batch(&Fit {
                level0_stop: 2,
                ..fit
            }),
            2
        );
    }

    #[test]
    fn a_tail_requested_during_a_tail_merge_still_runs() {
        let fit = CompactionPolicy::default().fit(1 << 20, 20);
        // A deeper run sets the generation batch to 8.
        let mut levels = Levels::recovered(&[(1, 0, run())], 1, 10);

        levels.push_flush(&[run()], 100);
        levels.push_flush(&[run()], 100);
        levels.request_tail(Tail::Level0);
        levels.prepare_cascade(&fit);
        let sources = match levels.plan(&fit) {
            Plan::Tail { sources } => sources,
            other => panic!("expected Plan::Tail, got {other:?}"),
        };

        // Newer flushes and a second tail request land while the first tail merges.
        levels.push_flush(&[run()], 100);
        levels.push_flush(&[run()], 100);
        levels.request_tail(Tail::Level0);

        levels.replace(&sources, &[run()], Dest::Level(0)).unwrap();
        levels.prepare_cascade(&fit);
        assert_eq!(
            levels.cascade,
            Cascade::Tail {
                end: 3,
                kind: Tail::Level0
            }
        );
    }

    #[test]
    fn a_reclaim_step_ends_an_open_tail_cascade_and_the_tail_reopens() {
        let fit = CompactionPolicy::default().fit(1 << 20, 20);
        let mut levels = Levels::recovered(&[(1, 0, run())], 1, 10);
        levels.push_flush(&[run()], 100);
        levels.push_flush(&[run()], 100);
        levels.request_tail(Tail::Level0);
        levels.prepare_cascade(&fit);
        let tail = Cascade::Tail {
            end: 1,
            kind: Tail::Level0,
        };
        assert_eq!(levels.cascade, tail);
        levels.push_flush(&[run()], 100);

        // A reclaim step folds every flush, the newer one included.
        levels.abandon_cascade();
        assert_eq!(levels.cascade, Cascade::Idle);
        assert_eq!(levels.cascade_tail(), None);
        assert!(levels.pending_flushes.is_empty());

        // The request survives, so the tail cascade opens again.
        levels.prepare_cascade(&fit);
        assert_eq!(levels.cascade, tail);
    }

    #[test]
    fn level_0_runs_entering_the_bottom_absorb_neighbours_that_fit_one_target_run() {
        let make = |id: u128, start: u32, count: u32, seq: u64| -> SharedRun {
            let mut builder = RunBuilder::new(Codec::None);
            for i in start..start + count {
                builder
                    .add(&i.to_be_bytes(), seq, Value::Bytes(&[b'v'; 64]))
                    .unwrap();
            }
            let r = builder.finish();
            Arc::new(Published {
                id,
                largest_block: r.largest_block(),
                run: r,
                checkpoint_crc: OnceLock::new(),
            })
        };
        let left = make(1, 0, 40, 0);
        let right = make(2, 200, 40, 0);
        let incoming = make(3, 100, 40, 5);
        let per = incoming.run.logical_len();

        // Target fits incoming + left (2 * per) but not all three (3 * per).
        let fit = CompactionPolicy::default().fit(per * 2 + 16, 20);
        let mut levels = Levels::recovered(
            &[
                (0, 0, Arc::clone(&incoming)),
                (1, 0, Arc::clone(&left)),
                (1, 0, Arc::clone(&right)),
            ],
            1,
            10,
        );
        levels.prepare_cascade(&fit);
        match levels.plan_generation_l0(1, &fit) {
            Plan::Merge {
                level,
                sources,
                dests,
                ..
            } => {
                assert_eq!(level, 0);
                assert_eq!(sources.len(), 1);
                assert_eq!(dests.len(), 1);
                assert!(Arc::ptr_eq(&dests[0], &left));
            }
            other => panic!("expected Merge absorbing left neighbour, got {other:?}"),
        }

        // Target too small to hold incoming + left absorbs neither.
        let tight = CompactionPolicy::default().fit(per + 1, 20);
        match levels.plan_generation_l0(1, &tight) {
            Plan::Merge { dests, .. } => assert!(dests.is_empty()),
            other => panic!("expected Merge with no dests, got {other:?}"),
        }
    }

    #[test]
    fn level_one_floor_tracks_bottom_ratio_across_sparse_upper_merges_and_recovery() {
        // Compressible bottom runs (~16x) vs poorly-compressed level-1 runs (~1x).
        let make = |id: u128, start: u32, count: u32, payload: &[u8], codec: Codec| -> SharedRun {
            let mut builder = RunBuilder::new(codec);
            for i in start..start + count {
                let mut val = payload.to_vec();
                val[..4].copy_from_slice(&i.to_be_bytes());
                builder
                    .add(&i.to_be_bytes(), 0, Value::Bytes(&val))
                    .unwrap();
            }
            let r = builder.finish();
            Arc::new(Published {
                id,
                largest_block: r.largest_block(),
                run: r,
                checkpoint_crc: OnceLock::new(),
            })
        };
        let zstd = Codec::Zstd;
        let repeated = vec![b'a'; 256];
        let mut dense = Vec::new();
        for g in 0..50u32 {
            dense.push(make(g as u128 + 1, g * 400, 400, &repeated, zstd));
        }
        // Incompressible level-1 run (Codec::None) holding ~18% of bottom bytes.
        let bottom_bytes: usize = dense.iter().map(bytes_of).sum();
        let mut upper = Vec::new();
        let mut upper_bytes = 0usize;
        let mut id = 100u128;
        let mut start = 0u32;
        while upper_bytes * 100 < bottom_bytes * 18 {
            let r = make(id, start, 64, &repeated, Codec::None);
            upper_bytes += bytes_of(&r);
            upper.push(r);
            id += 1;
            start += 100;
        }
        let target_run_len = 32 << 10;
        let fit = CompactionPolicy::default().fit(target_run_len, 20);

        // Recovered depth-2 store, followed by a poorly-compressed flush and
        // poorly-compressed level-1 merges.
        let mut recovered: Vec<(usize, u64, SharedRun)> = upper
            .iter()
            .map(|r| (1, 0, Arc::clone(r)))
            .chain(dense.iter().map(|r| (2, 0, Arc::clone(r))))
            .collect();
        let mut levels = Levels::recovered(&recovered, 2, 10);
        let flush_run = make(999, 0, 64, &repeated, Codec::None);
        levels.push_flush(&[Arc::clone(&flush_run)], flush_run.run.logical_len());
        levels.commit_flush_bytes(None);
        levels.record_merge(1, target_run_len * 4, target_run_len * 4);

        let base = levels.base(&fit, None);
        let target = levels.target(1, base);
        assert!(
            target * 100 <= bottom_bytes * 12,
            "level-1 target {target} exceeds 12% of bottom {bottom_bytes} (base={base})"
        );
        assert!(
            levels.due_deeper(base).is_some_and(|(lvl, _, _)| lvl == 1),
            "level 1 ({upper_bytes} B, >15% of bottom {bottom_bytes} B) should be due (target={target}, base={base})"
        );

        // Growth to depth 3 is not delayed by level 1's poor compression.
        for g in 50..500u32 {
            recovered.push((2, 0, make(g as u128 + 1000, g * 400, 400, &repeated, zstd)));
        }
        let mut large = Levels::recovered(&recovered, 2, 10);
        large.record_merge(1, target_run_len * 4, target_run_len * 4);
        assert_eq!(large.insert_levels(&fit, None), 1, "should add depth 3");
    }
}

#[cfg(test)]
mod level0_order_tests {
    use super::*;
    use crate::block::Value;
    use crate::engine::Published;
    use crate::run::{Codec, RunBuilder};
    use std::sync::OnceLock;

    /// A run of keys `lo..=hi`.
    fn span(id: u128, lo: u32, hi: u32) -> SharedRun {
        let mut builder = RunBuilder::new(Codec::None);
        for key in lo..=hi {
            builder
                .add(&key.to_be_bytes(), 1, Value::Bytes(b"v"))
                .unwrap();
        }
        let run = builder.finish();
        Arc::new(Published {
            id,
            largest_block: run.largest_block(),
            run,
            checkpoint_crc: OnceLock::new(),
        })
    }

    #[test]
    #[should_panic(expected = "out of publication order")]
    fn flush_runs_out_of_key_order_are_refused() {
        let mut levels = Levels::new(10);
        levels.push_flush(&[span(1, 0, 9)], 0);
        levels.push_flush(&[span(2, 20, 29), span(3, 10, 19)], 0);
    }

    #[test]
    #[should_panic(expected = "overlap")]
    fn overlapping_flush_runs_are_refused() {
        let mut levels = Levels::new(10);
        levels.push_flush(&[span(1, 0, 15), span(2, 10, 19)], 0);
    }

    #[test]
    #[should_panic(expected = "every run of its flushes")]
    fn a_tail_leaving_runs_of_its_flush_is_refused() {
        let mut levels = Levels::new(10);
        let left = span(1, 0, 9);
        levels.push_flush(&[Arc::clone(&left), span(2, 20, 29)], 0);
        let _ = levels.replace(&[left], &[span(3, 0, 4)], Dest::Level(0));
    }
}
