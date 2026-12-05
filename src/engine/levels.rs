//! Scheduling metadata and shared run pages, owned under the state lock.
//!
//! Level 0 holds flushed runs in publication order and may overlap. Deeper
//! levels are sorted and strictly disjoint. Every live run belongs to one
//! level. Readers share immutable versions of these pages through the run
//! directory, resolving versions by sequence rather than level number.
//! Checkpoints preserve membership and level-0 flush tags. Scheduling cursors
//! and size estimates restart on recovery. Named edits maintain physical
//! backing counts per level and ticket membership without whole-level walks.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use crate::memtable::FlushCuts;
use crate::run::workspace_estimate_for;

use super::backings::Backings;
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

/// Accepted bytes before updates were absorbed, and whether rotation used timing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(test), allow(dead_code))]
pub(super) struct FlushTicket {
    pub(super) accepted: usize,
    pub(super) timing: bool,
}

pub(super) struct Levels {
    pub(super) level0: super::level0::Level0,
    ratio: usize,
    /// `levels[0]` in publication order; the rest sorted and disjoint.
    levels: Vec<Pages<SharedRun>>,
    /// The flush each level-0 run came from, beside `levels[0]`. A flush's
    /// runs stay next to each other, so counting changes counts flushes.
    flushes: Pages<u64>,
    l0_tags: BTreeMap<usize, u64>,
    members: BTreeMap<u64, usize>,
    l0_tickets: usize,
    backings: Vec<Backings>,
    next_flush: u64,
    /// Only live level-0 tickets; recovered runs have no accepted mass.
    pub(super) tickets: BTreeMap<u64, FlushTicket>,
    /// Stored and held bytes per level.
    bytes: Vec<usize>,
    /// Per level, the key after the last source taken from it.
    cursors: Vec<Vec<u8>>,
    /// Logical bytes (keys, values and per-record overhead, as run lengths
    /// count them) and stored bytes of every flush folded into cascades so far.
    flushed_logical: u64,
    flushed_stored: u64,
    /// Unfolded `(tag, logical, stored)` flush sizes, in tag order.
    pending_flushes: VecDeque<(u64, u64, u64)>,
    /// Highest level-0 flush tag belonging to the active cascade, if any.
    pub(super) cascade_end: Option<u64>,
    /// The kind of tail the active cascade is, if it is one: a short
    /// generation of the tickets up to `tail_end`.
    pub(super) cascade_tail: Option<Tail>,
    /// The newest ticket a requested tail covers, and its kind, until merged.
    tail_end: Option<(u64, Tail)>,
    /// The flush tag of level 0's tail run and how many tickets it counts as.
    tail_run: Option<(u64, usize)>,
    /// Cascades opened.
    #[cfg(any(test, feature = "diagnostics"))]
    pub(super) cascades: u64,
    /// Per level, the logical and stored bytes merges have published into
    /// it, for the stored size of a full run there.
    merged: Vec<(u64, u64)>,
}

fn bytes_of(run: &SharedRun) -> usize {
    run.run.stored_len() + run.run.held_bytes()
}

/// Whether `run` carries state that the bottom level must not retain:
/// non-zero sequence numbers, a key filter, tombstones or dead versions.
fn unnormalised_bottom(run: &SharedRun) -> bool {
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
            level0: super::level0::Level0::default(),
            ratio,
            levels: vec![Pages::default(), Pages::default()],
            flushes: Pages::default(),
            l0_tags: BTreeMap::new(),
            members: BTreeMap::new(),
            l0_tickets: 0,
            backings: vec![Backings::default(), Backings::default()],
            next_flush: 0,
            tickets: BTreeMap::new(),
            bytes: vec![0, 0],
            cursors: vec![Vec::new(), Vec::new()],
            flushed_logical: 0,
            flushed_stored: 0,
            pending_flushes: VecDeque::new(),
            cascade_end: None,
            cascade_tail: None,
            tail_end: None,
            tail_run: None,
            #[cfg(any(test, feature = "diagnostics"))]
            cascades: 0,
            merged: vec![(0, 0); 2],
        }
    }

    /// Structural checkpoint order: level 0 in publication order, then each
    /// disjoint level in key order. Flush tags preserve level-0 backpressure.
    pub(super) fn checkpoint_runs(&self) -> Vec<(usize, u64, SharedRun)> {
        self.levels
            .iter()
            .enumerate()
            .flat_map(|(level, runs)| {
                runs.iter().enumerate().map(move |(at, run)| {
                    (
                        level,
                        if level == 0 { self.flushes[at] } else { 0 },
                        Arc::clone(run),
                    )
                })
            })
            .collect()
    }

    pub(super) fn next_flush(&self) -> u64 {
        self.next_flush
    }

    /// Restore the recorded shape without compacting or changing sequences.
    pub(super) fn recovered(runs: &[(usize, u64, SharedRun)], depth: usize, ratio: usize) -> Self {
        let mut levels = Self::new(ratio);
        levels.levels.resize_with(depth.max(1) + 1, Pages::default);
        levels
            .backings
            .resize_with(depth.max(1) + 1, Backings::default);
        levels.bytes.resize(depth.max(1) + 1, 0);
        levels.cursors.resize_with(depth.max(1) + 1, Vec::new);
        levels.merged.resize(depth.max(1) + 1, (0, 0));
        for &(level, flush, ref run) in runs {
            levels.levels[level].push(Arc::clone(run));
            if level == 0 {
                levels.flushes.push(flush);
                levels.next_flush = levels.next_flush.max(flush + 1);
            }
        }
        levels.recount();
        levels
    }

    pub(super) fn depth(&self) -> usize {
        self.levels.len() - 1
    }

    pub(super) fn has_level0(&self) -> bool {
        !self.flushes.is_empty()
    }

    /// Flushes level 0 holds runs of.
    pub(super) fn level0_flushes(&self) -> usize {
        self.l0_tickets
    }

    /// The tickets the level-0 runs of flush `tag` count as: those merged
    /// into the tail run, or one.
    fn tickets_of(&self, tag: u64) -> usize {
        match self.tail_run {
            Some((tail, tickets)) if tail == tag => tickets,
            _ => 1,
        }
    }

    /// Each level's runs and bytes, level 0 first.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn shape(&self) -> Vec<(usize, usize)> {
        self.levels
            .iter()
            .zip(&self.bytes)
            .map(|(runs, &bytes)| (runs.len(), bytes))
            .collect()
    }

    /// The runs of each level, level 0 first.
    pub(super) fn runs(&self) -> &[Pages<SharedRun>] {
        &self.levels
    }

    /// Adds a flush's runs, disjoint and in key order, to level 0, built
    /// from `logical` bytes of records. Panics if they are not.
    pub(super) fn push_flush(&mut self, runs: &[SharedRun], logical: usize) {
        let flush = self.next_flush;
        self.next_flush += 1;
        let at = self.levels[0].len();
        self.levels[0].extend(runs.iter().cloned());
        self.flushes.extend(runs.iter().map(|_| flush));
        let stored = runs.iter().map(bytes_of).sum::<usize>();
        for (offset, run) in runs.iter().enumerate() {
            self.backings[0].acquire(run);
            self.level0.acquire(run, flush, at + offset);
            self.l0_tags.insert(Arc::as_ptr(run) as usize, flush);
        }
        if !runs.is_empty() {
            self.members.insert(flush, runs.len());
            self.l0_tickets += 1;
        }
        self.bytes[0] = self.backings[0].total();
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
        let mut count = 0;
        let mut last = None;
        self.flushes.iter().copied().find(|&f| {
            if last != Some(f) {
                last = Some(f);
                count += self.tickets_of(f);
            }
            count >= n
        })
    }

    fn generation_l0_len(&self, end: u64) -> usize {
        self.flushes.partition_point(|&flush| flush <= end)
    }

    pub(super) fn record_ticket(&mut self, accepted: usize, timing: bool) {
        self.tickets
            .insert(self.next_flush - 1, FlushTicket { accepted, timing });
    }

    /// Where a flush is split: at the smallest keys of level 1's runs, so
    /// that each piece's level-0 job meets fewer of them.
    pub(super) fn flush_cuts(&self, target_run_len: usize) -> FlushCuts {
        FlushCuts {
            at: self.levels[1]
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
        let Some(oldest) = self.flushes.first().copied() else {
            return self.flush_cuts(target_run_len);
        };
        let l1 = &self.levels[1];
        if l1.is_empty() {
            return self.flush_cuts(target_run_len);
        }
        let mut at = Vec::new();
        for (run, &flush) in self.levels[0].iter().zip(&self.flushes) {
            if flush != oldest {
                break;
            }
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
            .is_some_and(|(level, _)| level == self.depth())
    }

    /// The level holding `run`.
    #[cfg(test)]
    pub(super) fn level_of(&self, run: &SharedRun) -> Option<usize> {
        self.find(run).map(|(level, _)| level)
    }

    /// Identities `(level, l0_tag, min_key, max_key)` for step tracing in tests.
    #[cfg(test)]
    pub(super) fn run_identities(&self, runs: &[SharedRun]) -> Vec<super::RunIdentity> {
        runs.iter()
            .map(|r| {
                let (level, at) = self.find(r).expect("selected run in levels");
                let range = r.run.key_range().expect(NOT_EMPTY);
                (
                    level,
                    (level == 0).then(|| self.flushes[at]),
                    range.min.to_vec(),
                    range.max.to_vec(),
                )
            })
            .collect()
    }

    /// Where `run` is, by identity: level 0 by scan, the others by search.
    fn find(&self, run: &SharedRun) -> Option<(usize, usize)> {
        if let Some(&tag) = self.l0_tags.get(&(Arc::as_ptr(run) as usize)) {
            return self.level0.find(run, tag).map(|at| (0, at));
        }
        let min = min_of(run);
        self.levels
            .iter()
            .enumerate()
            .skip(1)
            .find_map(|(level, runs)| {
                let at = runs.partition_point(|other| min_of(other) < min);
                runs.get(at)
                    .filter(|other| Arc::ptr_eq(other, run))
                    .map(|_| (level, at))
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
            let Some(runs) = self.levels.get(level) else {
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
                self.remove(&found);
                self.push_flush(outputs, 0);
                return Ok(());
            }
            Dest::Level(0) if found.iter().all(|&(level, _)| level == 0) => {
                self.replace_tail(&found, outputs);
                return Ok(());
            }
            Dest::Level(level) if level >= 1 && fits_level(level) => dest,
            Dest::Level(_) => return Err(Stale),
        };
        match dest {
            Dest::Level(level) => {
                self.remove(&found);
                let runs = &mut self.levels[level];
                let at = match &span {
                    Some((lo, _)) => runs.partition_point(|run| max_of(run) < lo.as_slice()),
                    None => 0,
                };
                runs.splice(at..at, outputs.iter().cloned());
                for run in outputs {
                    self.backings[level].acquire(run);
                }
                self.bytes[level] = self.backings[level].total();
            }
            #[cfg(test)]
            Dest::Anywhere(_) => unreachable!("resolved above"),
        }
        Ok(())
    }

    /// Replaces the level-0 runs at `found` with `outputs`, the tail run,
    /// in their place in publication order. It keeps the newest input's tag
    /// and ticket and counts as every ticket the inputs counted as.
    fn replace_tail(&mut self, found: &[(usize, usize)], outputs: &[SharedRun]) {
        let at = found.iter().map(|&(_, at)| at).min().unwrap_or(0);
        let mut tags: Vec<u64> = found.iter().map(|&(_, at)| self.flushes[at]).collect();
        tags.sort_unstable();
        tags.dedup();
        let tickets = tags.iter().map(|&tag| self.tickets_of(tag)).sum();
        let ticket = tags.last().and_then(|tag| self.tickets.get(tag)).copied();
        self.remove(found);
        assert!(
            tags.iter().all(|tag| !self.members.contains_key(tag)),
            "a level-0 tail replaces every run of its flushes"
        );
        if let Some(&tag) = tags.last() {
            self.levels[0].splice(at..at, outputs.iter().cloned());
            self.flushes.splice(at..at, outputs.iter().map(|_| tag));
            if !outputs.is_empty() {
                self.members.insert(tag, outputs.len());
                self.l0_tickets += tickets;
                self.tail_run = Some((tag, tickets));
                self.tickets.extend(ticket.map(|ticket| (tag, ticket)));
                for (offset, run) in outputs.iter().enumerate() {
                    self.backings[0].acquire(run);
                    self.level0.acquire(run, tag, at + offset);
                    self.l0_tags.insert(Arc::as_ptr(run) as usize, tag);
                }
                self.bytes[0] = self.backings[0].total();
            }
        }
    }

    /// Removes the runs at `found`, which are valid positions.
    fn remove(&mut self, found: &[(usize, usize)]) {
        let mut found = found.to_vec();
        // Back to front, so that earlier positions stay valid.
        found.sort_unstable_by(|a, b| b.cmp(a));
        for (level, at) in found {
            let run = self.levels[level].remove(at);
            self.backings[level].release(&run);
            self.bytes[level] = self.backings[level].total();
            if level == 0 {
                let tag = self.flushes.remove(at);
                self.level0.release(&run, tag);
                self.l0_tags.remove(&(Arc::as_ptr(&run) as usize));
                let count = self.members.get_mut(&tag).expect("a live flush tag");
                *count -= 1;
                if *count == 0 {
                    self.members.remove(&tag);
                    self.tickets.remove(&tag);
                    self.l0_tickets -= self.tickets_of(tag);
                    if self.tail_run.is_some_and(|(tail, _)| tail == tag) {
                        self.tail_run = None;
                    }
                }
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
        let mut positions = Vec::with_capacity(sources.len());
        for (old, new) in sources {
            let (level, at) = self.find(old).ok_or(Stale)?;
            if level != 0 {
                return Err(Stale);
            }
            if let Some(new) = new {
                let (old_range, new_range) =
                    (old.run.key_range().unwrap(), new.run.key_range().unwrap());
                if new_range.min < old_range.min || new_range.max > old_range.max {
                    return Err(Stale);
                }
            }
            positions.push(at);
        }
        self.replace(bottom, outputs, dest)?;
        let mut replacements: Vec<_> = positions.into_iter().zip(sources).collect();
        replacements.sort_unstable_by_key(|(at, _)| std::cmp::Reverse(*at));
        for (at, (old, new)) in replacements {
            let _ = old;
            if let Some(new) = new {
                self.replace_l0(at, std::slice::from_ref(new));
            } else {
                self.remove(&[(0, at)]);
            }
        }
        Ok(())
    }

    /// Reconstruct cached totals only during recovery, before publication.
    fn recount(&mut self) {
        self.members.clear();
        self.l0_tags.clear();
        self.level0 = super::level0::Level0::recovered(
            self.levels[0].iter().zip(self.flushes.iter().copied()),
        );
        for (run, &tag) in self.levels[0].iter().zip(&self.flushes) {
            *self.members.entry(tag).or_default() += 1;
            self.l0_tags.insert(Arc::as_ptr(run) as usize, tag);
        }
        self.l0_tickets = self.members.keys().map(|&tag| self.tickets_of(tag)).sum();
        for (level, runs) in self.levels.iter().enumerate() {
            let mut backings = Backings::default();
            for run in runs {
                backings.acquire(run);
            }
            self.bytes[level] = backings.total();
            self.backings[level] = backings;
        }
    }

    /// Replace a source by nonempty, ordered aliases, preserving its ticket.
    fn replace_l0(&mut self, at: usize, views: &[SharedRun]) {
        let tag = self.flushes[at];
        let old = self.levels[0][at].clone();
        self.backings[0].release(&old);
        self.level0.release(&old, tag);
        self.l0_tags.remove(&(Arc::as_ptr(&old) as usize));
        for (offset, run) in views.iter().enumerate() {
            self.backings[0].acquire(run);
            self.level0.acquire(run, tag, at + offset);
            self.l0_tags.insert(Arc::as_ptr(run) as usize, tag);
        }
        *self.members.get_mut(&tag).expect("a live tag") += views.len() - 1;
        self.levels[0].splice(at..at + 1, views.iter().cloned());
        self.flushes.splice(at..at + 1, views.iter().map(|_| tag));
        self.bytes[0] = self.backings[0].total();
    }

    /// Install disjoint views in place of L0 sources without changing their
    /// flush tags. Each view shares the original physical run and sequences.
    pub(super) fn split_sources(
        &mut self,
        sources: &[(SharedRun, Vec<SharedRun>)],
    ) -> Result<(), Stale> {
        let mut positions = Vec::new();
        for (old, views) in sources {
            let (level, at) = self.find(old).ok_or(Stale)?;
            if level != 0
                || views.is_empty()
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
            positions.push(at);
        }
        let mut replacements: Vec<_> = positions.into_iter().zip(sources).collect();
        replacements.sort_unstable_by_key(|(at, _)| std::cmp::Reverse(*at));
        for (at, (_, views)) in replacements {
            self.replace_l0(at, views);
        }
        Ok(())
    }

    /// Relabels `run` from `level` to the next level, which must have no
    /// run overlapping it.
    pub(super) fn move_down(&mut self, level: usize, run: &SharedRun) -> Result<(), Stale> {
        match self.find(run) {
            Some((found, _)) if found == level && level + 1 < self.levels.len() => {}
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
        let level0 = self.levels[0]
            .iter()
            .filter(|run| min_of(run) <= hi && lo <= max_of(run));
        let deeper = self.levels[1..]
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
        let l0 = match cutoff {
            Some(end) => self.levels[0].range(..self.generation_l0_len(end)),
            None => self.levels[0].iter(),
        };
        ratio_of(&mut self.levels[1..].iter().flatten())
            .or_else(|| ratio_of(&mut l0.into_iter()))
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
        let (logical, stored) = self.levels[1..]
            .iter()
            .flatten()
            .fold((0u128, 0u128), |(l, s), r| {
                (l + r.run.logical_len() as u128, s + bytes_of(r) as u128)
            });
        (target as u128 * stored)
            .checked_div(logical)
            .map_or(target, |scaled| (scaled as usize).clamp(1, target))
    }

    /// Level 1's least target: [`BASE_SEGMENTS`] of its full runs.
    fn base(&self, fit: &Fit, cutoff: Option<u64>) -> usize {
        BASE_SEGMENTS.saturating_mul(self.level_segment(1, fit, cutoff))
    }

    fn target(&self, level: usize, base: usize) -> usize {
        let last = self.levels.len() - 1;
        let shrink = self.ratio.saturating_pow((last - level) as u32);
        (self.bytes[last] / shrink).max(base)
    }

    /// Adds empty levels under level 0 while the last level is too large
    /// for the levels above it: dynamic level sizing. Moves nothing.
    /// Returns how many were added.
    pub(super) fn insert_levels(&mut self, fit: &Fit, cutoff: Option<u64>) -> usize {
        let base = self.base(fit, cutoff);
        let mut added = 0;
        loop {
            let last = self.levels.len() - 1;
            let shrink = self.ratio.saturating_pow(last as u32 - 1);
            if self.bytes[last] / shrink <= base.saturating_mul(self.ratio) {
                return added;
            }
            self.levels.insert(1, Pages::default());
            self.backings.insert(1, Backings::default());
            self.bytes.insert(1, 0);
            self.cursors.insert(1, Vec::new());
            self.merged.insert(1, (0, 0));
            added += 1;
        }
    }

    /// Makes the tickets level 0 holds now one generation of their own, the
    /// tail, merged after any full generation of older tickets: as a level-0
    /// tail run, or promoted below level 0.
    pub(super) fn request_tail(&mut self, kind: Tail) {
        if let Some(&last) = self.flushes.last() {
            self.tail_end = Some((last, kind));
        }
    }

    /// Whether the level-0 runs up to flush `end` hold at most one flush.
    fn one_flush(&self, end: u64) -> bool {
        let len = self.generation_l0_len(end);
        self.flushes.first() == len.checked_sub(1).and_then(|at| self.flushes.get(at))
    }

    /// Keyspaces with no deeper runs establish a generation after four flushes.
    fn generation_batch(&self, fit: &Fit) -> usize {
        let batch = fit.trigger.min(fit.level0_stop).max(1);
        if self.levels[1..].iter().all(Pages::is_empty) {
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
        if let Some(end) = self.cascade_end {
            let done = if self.cascade_tail == Some(Tail::Level0) {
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
                if self.cascade_tail == Some(Tail::Level0) {
                    self.tail_end = self
                        .tail_end
                        .filter(|&(tail, kind)| tail > end || kind != Tail::Level0);
                }
                self.cascade_end = None;
                self.cascade_tail = None;
            }
        }
        if self.cascade_end.is_none() {
            let batch = self.generation_batch(fit);
            let full = self.nth_flush_tag(batch);
            let tail = match self.tail_end {
                Some((tail, kind)) if full.is_none_or(|end| end > tail) => {
                    let last = self
                        .generation_l0_len(tail)
                        .checked_sub(1)
                        .and_then(|at| self.flushes.get(at))
                        .copied();
                    let last = last.filter(|&end| kind == Tail::Promote || !self.one_flush(end));
                    self.tail_end = self.tail_end.filter(|_| last.is_some());
                    last.map(|end| (end, kind))
                }
                _ => None,
            };
            if let Some(end) = tail.map(|(end, _)| end).or(full) {
                self.cascade_end = Some(end);
                self.cascade_tail = tail.map(|(_, kind)| kind);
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
        if let Some(end) = self.cascade_end.or_else(|| self.nth_flush_tag(batch)) {
            let gen_len = self.generation_l0_len(end);
            let tail = self.cascade_end.and(self.cascade_tail);
            if tail == Some(Tail::Level0) {
                if self.one_flush(end) {
                    return Plan::Idle;
                }
                let sources = self.levels[0].range(..gen_len).cloned().collect::<Vec<_>>();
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
        if let Some(end) = self.cascade_end.or_else(|| self.nth_flush_tag(batch)) {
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
        let last = self.levels.len() - 1;
        for run in &self.levels[last] {
            if unnormalised_bottom(run) && !self.bottom_contested(run) {
                return Some(Plan::Clean {
                    level: last,
                    run: Arc::clone(run),
                });
            }
        }
        None
    }

    /// Stored and held bytes of uncontested unnormalised bottom runs, for
    /// debt-ordered scheduling across keyspaces.
    fn unnormalised_bottom_bytes(&self) -> usize {
        let last = self.levels.len() - 1;
        self.levels[last]
            .iter()
            .filter(|run| unnormalised_bottom(run) && !self.bottom_contested(run))
            .map(bytes_of)
            .sum()
    }

    /// Bytes a reclaiming compaction could free at most: every level above
    /// the last, whose versions merging may discard, and the runs of the
    /// last level holding versions, tombstones, filters or sequences to drop.
    pub(super) fn reclaimable_bytes(&self) -> usize {
        let last = self.levels.len() - 1;
        let above: usize = self.bytes[..last].iter().sum();
        let below: usize = self.levels[last]
            .iter()
            .filter(|run| unnormalised_bottom(run))
            .map(bytes_of)
            .sum();
        above + below
    }

    /// The highest-scoring deeper level (`1..last`) over its target.
    fn due_deeper(&self, base: usize) -> Option<(usize, usize, usize)> {
        let last = self.levels.len() - 1;
        let mut due: Vec<(usize, usize, usize)> = Vec::new();
        for level in 1..last {
            let target = self.target(level, base).max(1);
            if self.bytes[level] > target {
                due.push((level, self.bytes[level], target));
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
        let sources = self.levels[0].range(..gen_len).cloned().collect::<Vec<_>>();
        let below = &self.levels[1];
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
        let below_dest = match self.levels.get(2) {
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
        let last = self.levels.len() - 1;
        for level in 1..last {
            for run in &self.levels[level] {
                if self.levels[level + 1..]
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
            for run in &self.levels[level] {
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
        let here = &self.levels[level];
        let at = if level == 0 {
            0
        } else {
            let at = here.partition_point(|run| max_of(run) < self.cursors[level].as_slice());
            if at == here.len() { 0 } else { at }
        };
        let source = &here[at];
        let below = &self.levels[level + 1];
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
                for run in here.range(1..) {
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
        let below_dest = match self.levels.get(level + 2) {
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
        let last = self.levels.len() - 1;
        let target = fit.target_run_len.max(1);
        for level in 1..=last {
            let here = &self.levels[level];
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
                let below = &self.levels[level + 1];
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

    #[cfg(test)]
    pub(super) fn reverse_l0_flushes(&mut self) {
        self.flushes = self.flushes.iter().rev().copied().collect();
    }

    /// Checks the invariants against `runs`, the published set: every run
    /// in exactly one level, deeper levels sorted and strictly disjoint,
    /// level 0's flush tags beside it, and byte counts and cached level-0
    /// counts exact.
    pub(super) fn check<'a>(&self, runs: impl IntoIterator<Item = &'a SharedRun>) {
        let runs: Vec<_> = runs.into_iter().collect();
        let members: usize = self.levels.iter().map(Pages::len).sum();
        assert_eq!(members, runs.len(), "levels hold every published run once");
        let mut seen: Vec<*const super::Published> =
            self.levels.iter().flatten().map(Arc::as_ptr).collect();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(seen.len(), members, "a run in two levels");
        for run in runs {
            assert!(
                seen.binary_search(&Arc::as_ptr(run)).is_ok(),
                "a published run in no level"
            );
        }
        assert_eq!(self.flushes.len(), self.levels[0].len());
        assert!(self.levels.len() >= 2);
        assert_eq!(self.bytes.len(), self.levels.len());
        assert_eq!(self.cursors.len(), self.levels.len());
        assert_eq!(self.merged.len(), self.levels.len());
        for (level, runs) in self.levels.iter().enumerate() {
            assert_eq!(
                self.bytes[level],
                total_bytes(&runs.to_vec()),
                "level {level} bytes"
            );
            if level > 0 {
                for pair in runs.iter().zip(runs.iter().skip(1)) {
                    assert!(
                        max_of(pair.0) < min_of(pair.1),
                        "level {level} is not sorted and disjoint"
                    );
                }
            }
        }
        let indexed: Vec<_> = self
            .level0
            .groups
            .iter()
            .flat_map(|group| group.runs.iter())
            .collect();
        assert_eq!(indexed.len(), self.levels[0].len());
        for (a, b) in indexed.iter().zip(&self.levels[0]) {
            assert!(Arc::ptr_eq(a, b));
        }
        assert_eq!(self.level0.intervals.len(), indexed.len());
        assert_eq!(self.level0.ranked.len(), self.level0.groups.len());
        for rank in &self.level0.ranked {
            let at = self
                .level0
                .groups
                .partition_point(|group| group.tag < rank.tag);
            let group = &self.level0.groups[at];
            assert_eq!(group.tag, rank.tag);
            assert_eq!(group.runs.max_seq(), rank.bound);
        }
        for group in &self.level0.groups {
            for (a, b) in group.runs.iter().zip(group.runs.iter().skip(1)) {
                assert!(
                    max_of(a) < min_of(b),
                    "a flush group is sorted and disjoint"
                );
            }
        }
        for pair in self.flushes.iter().zip(self.flushes.iter().skip(1)) {
            assert!(pair.0 <= pair.1, "level 0 is in publication order");
        }
        let mut members = BTreeMap::new();
        let mut l0_tags = BTreeMap::new();
        for (run, &tag) in self.levels[0].iter().zip(&self.flushes) {
            *members.entry(tag).or_insert(0) += 1;
            l0_tags.insert(Arc::as_ptr(run) as usize, tag);
        }
        assert_eq!(self.members, members, "level-0 runs per flush");
        assert_eq!(self.l0_tags, l0_tags, "level-0 flush tag by run");
        assert!(
            self.tail_run
                .is_none_or(|(tag, _)| members.contains_key(&tag)),
            "the tail run is live"
        );
        let l0_tickets: usize = members.keys().map(|&tag| self.tickets_of(tag)).sum();
        assert_eq!(self.l0_tickets, l0_tickets, "level-0 tickets");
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
            let mut levels = Levels::new(10);
            if let Some(level) = below {
                if level == 2 {
                    levels.levels.push(Pages::default());
                    levels.backings.push(Backings::default());
                    levels.bytes.push(0);
                    levels.cursors.push(Vec::new());
                    levels.merged.push((0, 0));
                }
                let run = run();
                levels.bytes[level] = bytes_of(&run);
                levels.levels[level].push(run);
            }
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
                    levels.cascade_end,
                    (flush == trigger).then_some(trigger as u64 - 1)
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
    fn newer_level0_tail_request_survives_completing_an_earlier_tail() {
        let fit = CompactionPolicy::default().fit(1 << 20, 20);
        let mut levels = Levels::new(10);
        // A deeper run sets the generation batch to 8.
        let deep = run();
        levels.bytes[1] = bytes_of(&deep);
        levels.levels[1].push(deep);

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
        assert_eq!(levels.cascade_tail, Some(Tail::Level0));
        assert_eq!(levels.cascade_end, Some(3));
    }

    #[test]
    fn a_level0_tail_keeps_its_newest_flush_ticket() {
        let mut levels = Levels::new(10);
        for accepted in [10, 20] {
            levels.push_flush(&[run()], 100);
            levels.record_ticket(accepted, false);
        }
        let sources = levels.runs()[0].to_vec();
        levels.replace(&sources, &[run()], Dest::Level(0)).unwrap();
        assert_eq!(levels.tickets.len(), 1);
        assert_eq!(levels.tickets[&1].accepted, 20);
    }

    #[test]
    fn segment_estimate_scales_ratio_below_one_target_run() {
        let target = 1 << 20;
        let fit = CompactionPolicy::default().fit(target, 20);
        let mut levels = Levels::new(10);
        // One small flush of 64 KiB logical stored in 32 KiB (0.5x ratio) scales
        // to ~512 KiB for a 1 MiB target run rather than clamping to the 32 KiB run.
        let mut builder = RunBuilder::new(Codec::None);
        for i in 0..512u32 {
            builder
                .add(&i.to_be_bytes(), 1, Value::Bytes(&[b'x'; 100]))
                .unwrap();
        }
        let r = builder.finish();
        let logical = r.logical_len();
        let stored = r.stored_len() + r.held_bytes();
        let shared = Arc::new(Published {
            id: 1,
            largest_block: r.largest_block(),
            run: r,
            checkpoint_crc: OnceLock::new(),
        });
        levels.push_flush(&[shared], logical * 2);
        let est = levels.segment(&fit, None);
        let expected = ((target as u128 * stored as u128) / (logical as u128 * 2)) as usize;
        assert_eq!(est, expected.clamp(1, target));
        assert!(est > stored * 4, "est={est}, stored={stored}");
    }

    #[test]
    fn level0_bottom_normalisation_absorbs_adjacent_bottom_runs_within_target() {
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
