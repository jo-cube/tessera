//! Re-evaluate a keyspace dictionary on growth or turnover. Hold out the
//! first chunk and every tenth thereafter to score Zstandard dictionaries.

use super::*;
use crate::block::{BlockPosition, BlockView, Value};
use crate::run::words::{Packer, Words};
use crate::run::{
    DictionaryContext, MAX_DICTIONARY, MIN_DICTIONARY, MIN_STORED, SharedDictionary, Trained,
};

/// One byte in this many is sampled, from `MIN_SAMPLE` to `MAX_SAMPLE` in all.
const SAMPLED_SHARE: u64 = 16;
const MIN_SAMPLE: usize = 64 * MIN_DICTIONARY;
// Leave room for the held-out chunks and many more training bytes
// than can fit in the dictionary.
const MAX_SAMPLE: usize = 64 * MAX_DICTIONARY;
/// A trial can spend at most one eighth of its sample on the dictionary.
const DICTIONARY_SHARE: usize = 8;
/// FastCover's frequency tables, contexts and output buffer.
const TRAINER_WORKSPACE: usize = 16 << 20;
/// Space per candidate including prepared tables, charged separately.
const CANDIDATE_ROOM: usize = 4 << 20;
/// A minimum sample, its whole examples, the trainer and both trials.
pub(super) const FIRST_ROOM: usize = 2 * MIN_SAMPLE + TRAINER_WORKSPACE + 2 * CANDIDATE_ROOM;
/// Allow for error on each side of a comparison before rewriting a keyspace.
const ADOPTION_GAIN: f64 = 0.02;
/// Require the same saving for a whole stripe rewrite as for changing
/// word codes. Both can require rebuilding every record.
const REWRITE_GAIN: f64 = 0.10;
/// Reserve a tenth of sampled chunks for comparison, never for training.
const HELD_OUT_EVERY: usize = 10;

/// Training and comparison draw the same bounded slices, including on
/// oversized records. A held-out slice costs exactly its sampling weight.
#[derive(Default)]
pub(super) struct Sample {
    train: Vec<Box<[u8]>>,
    held: Vec<Box<[u8]>>,
    bytes: usize,
    examples: Examples,
    // Complete ordinary blocks need no second copy during training.
    deferred: Vec<usize>,
    deferred_bytes: usize,
    chunks: usize,
    packed: Option<PackedTraining>,
}

// Offsets into one contiguous sample, bounded by MAX_SAMPLE.
#[derive(Clone, Copy)]
struct Example(u32, u32, u32);

impl Example {
    fn row(self, data: &[u8]) -> (&[u8], &[u8]) {
        (
            &data[self.0 as usize..self.1 as usize],
            &data[self.1 as usize..self.2 as usize],
        )
    }
}

/// Whole records for a second, layout-aware comparison. Bound their
/// payload and metadata independently inside the training workspace.
#[derive(Default)]
struct Examples {
    limit: usize,
    sample: usize,
    data: Vec<u8>,
    train: Vec<Example>,
    held: Vec<Example>,
    bytes: usize,
    skipped: bool,
}

/// A second walk of the same blocks, after releasing the chunk sample.
/// Only the packed bytes and their lengths survive each record.
struct PackedTraining {
    words: Words,
    packer: Packer,
    expanded: Vec<u8>,
    data: Vec<u8>,
    sizes: Vec<usize>,
    raw: u64,
    limit: usize,
    goal: usize,
    full: bool,
    source: Option<(u64, bool)>,
}

impl PackedTraining {
    fn new(words: Words, limit: usize, target: usize) -> Self {
        Self {
            words,
            packer: Packer::default(),
            expanded: Vec::new(),
            data: Vec::new(),
            sizes: Vec::new(),
            raw: 0,
            limit,
            goal: (target * crate::run::DICTIONARY_MULTIPLE).min(limit),
            full: false,
            source: None,
        }
    }

    // Cover at least a sample of original text and a dictionary's
    // training multiple of packed text. Spread both across the walk.
    fn ahead(&self, offset: usize) -> bool {
        self.raw > offset as u64
            && self.data.len() as u64 * self.limit as u64 > offset as u64 * self.goal as u64
    }

    fn observe(
        &mut self,
        block: &[u8],
        dict: Option<&SharedDictionary>,
    ) -> Result<(), crate::run::CorruptRun> {
        let words = dict.and_then(|d| d.words.as_deref());
        if let (Some(d), Some(w)) = (dict, words)
            && self.source.is_none_or(|(id, _)| id != d.id)
        {
            self.source = Some((d.id, self.words.bytes.starts_with(&w.bytes)));
        }
        records(block, words, self.limit / HELD_OUT_EVERY, |k, v, size| {
            self.push(k, v, size, words)
        })
    }

    fn push(&mut self, k: &[u8], v: &[u8], size: usize, source: Option<&Words>) -> bool {
        if v.is_empty() {
            return true;
        }
        let bytes = if let Some(w) = source {
            let compatible = self.source.is_some_and(|(_, ok)| ok);
            if compatible && w.bytes.len() == self.words.bytes.len() {
                v
            } else if compatible && self.words.recode(v, &mut self.expanded) {
                if self.expanded.is_empty() {
                    v
                } else {
                    &self.expanded
                }
            } else {
                w.unpack(k, v, &mut self.expanded);
                self.packer.pack(&self.words, k, &self.expanded)
            }
        } else {
            self.packer.pack(&self.words, k, v)
        };
        // Both capacities share one sample. Give a growing buffer at
        // most half the spare room unless this record needs more.
        let mut spare =
            self.limit - self.data.capacity() - self.sizes.capacity() * size_of::<usize>();
        if self.sizes.len() == self.sizes.capacity() {
            let n = self
                .sizes
                .len()
                .max(1)
                .min((spare / size_of::<usize>()).div_ceil(2));
            self.sizes.reserve_exact(n);
            spare -= n * size_of::<usize>();
        }
        if self.sizes.len() == self.sizes.capacity()
            || self.data.len() + bytes.len() > self.data.capacity() + spare
        {
            self.full = true;
            return false;
        }
        if self.data.len() + bytes.len() > self.data.capacity() {
            let room = self.data.capacity() + (spare / 2);
            let growth = self.data.len().min(room - self.data.len()).max(bytes.len());
            self.data.reserve_exact(growth);
        }
        self.raw += size as u64;
        self.sizes.push(bytes.len());
        self.data.extend_from_slice(bytes);
        true
    }
}

fn records(
    block: &[u8],
    words: Option<&Words>,
    max: usize,
    mut visit: impl FnMut(&[u8], &[u8], usize) -> bool,
) -> Result<(), crate::run::CorruptRun> {
    let mut position = BlockPosition::new();
    let error = |e: crate::block::CorruptBlock| crate::run::CorruptRun {
        offset: 0,
        kind: crate::run::RunCorruption::Block(e.kind),
    };
    let view = BlockView::open(block).map_err(error)?;
    while let Some(r) = position.next_record(view).map_err(error)? {
        let Value::Bytes(v) = r.value else { continue };
        let size = if words.is_some() {
            crate::run::words::original(v)
        } else {
            v.len()
        };
        if size <= max && !visit(r.key, v, size) {
            break;
        }
    }
    Ok(())
}

impl Sample {
    pub(super) fn observe(
        &mut self,
        block: &[u8],
        dict: Option<&SharedDictionary>,
        remaining: usize,
    ) -> Result<(), crate::run::CorruptRun> {
        let ordinal = self.chunks;
        let held = self.hold_out();
        let words = dict.and_then(|d| d.words.as_deref());
        if let Some(train) = &mut self.packed {
            if !train.full && !held && !train.ahead(self.bytes) {
                train.observe(block, dict)?;
            }
            return Ok(());
        }
        if self.examples.limit == 0 {
            return Ok(());
        }
        if words.is_none() && block.len() <= remaining.min(crate::run::SAMPLE_CHUNK) {
            self.deferred.push(ordinal);
            self.deferred_bytes += block.len();
            return Ok(());
        }
        self.examples
            .record(block, words, held, self.bytes - self.deferred_bytes)
    }
}

impl Examples {
    fn record(
        &mut self,
        block: &[u8],
        words: Option<&Words>,
        held: bool,
        offset: usize,
    ) -> Result<(), crate::run::CorruptRun> {
        if self.bytes >= self.limit
            || self.bytes as u64 * self.sample as u64 > offset as u64 * self.limit as u64
        {
            self.skipped |= !held;
            return Ok(());
        }
        let rows = if held {
            &mut self.held
        } else {
            &mut self.train
        };
        let mut expanded = Vec::new();
        records(block, words, self.limit / HELD_OUT_EVERY, |key, v, size| {
            let used = size + key.len() + 2 * size_of::<Example>();
            if used > self.limit - self.bytes {
                self.skipped |= !held;
                self.limit = self.bytes;
                return false;
            }
            self.bytes += used;
            let data = &mut self.data;
            if data.len() + size + key.len() > data.capacity() {
                data.reserve_exact(
                    (size + key.len())
                        .max(crate::run::SAMPLE_CHUNK)
                        .max(data.len())
                        .min(self.limit - data.len()),
                );
            }
            let start = data.len() as u32;
            data.extend_from_slice(key);
            let mid = data.len() as u32;
            if let Some(w) = words {
                w.unpack(key, v, &mut expanded);
                data.extend_from_slice(&expanded);
            } else {
                data.extend_from_slice(v);
            }
            rows.push(Example(start, mid, data.len() as u32));
            self.bytes < self.limit
        })
    }
}

impl Sample {
    pub(super) fn hold_out(&self) -> bool {
        self.chunks.is_multiple_of(HELD_OUT_EVERY)
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn push(&mut self, chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        self.bytes += chunk.len();
        let held = self.hold_out();
        self.chunks += 1;
        if self.packed.is_some() {
            return;
        }
        if held {
            self.held.push(chunk.into());
        } else {
            self.train.push(chunk.into());
        }
    }

    /// FastCover learns from a prefix and evaluates on the tail. Mix the
    /// chunks first so each part draws from across files and key ranges.
    fn training(mut chunks: Vec<Box<[u8]>>) -> (Vec<u8>, Vec<usize>) {
        for i in (1..chunks.len()).rev() {
            let j = crate::run::key_hash(&i.to_le_bytes()) as usize % (i + 1);
            chunks.swap(i, j);
        }
        let sizes = chunks.iter().map(|c| c.len()).collect();
        (chunks.concat(), sizes)
    }
}

fn sample_len(held: u64) -> usize {
    ((held / SAMPLED_SHARE) as usize)
        .clamp(MIN_SAMPLE, MAX_SAMPLE)
        .min(held as usize)
}

/// A marginal gain on waiting rows can disappear once they pack together.
/// For a replacement allow for error on both dictionary estimates.
fn adoption_limit(plain: f64, current: Option<f64>) -> f64 {
    let limit = plain * (1.0 - ADOPTION_GAIN);
    current.map_or(limit, |cost| {
        limit.min(replacement_limit(cost, ADOPTION_GAIN))
    })
}

// Either estimate can err. Even a cheaper trial must still win if the
// incumbent costs less than expected and the replacement costs more.
fn replacement_limit(current: f64, margin: f64) -> f64 {
    current * (1.0 - margin) / (1.0 + margin)
}

fn word_gain(old: Option<&Words>, new: Option<&Words>) -> f64 {
    match (old, new) {
        (Some(old), Some(new)) if new.bytes.starts_with(&old.bytes) => ADOPTION_GAIN,
        _ => REWRITE_GAIN,
    }
}

/// Give a keyspace its first trial. If it wins, keep priority until
/// the input would support a sample for a full-size dictionary.
pub(super) fn starting(context: &DictionaryContext) -> bool {
    let state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
    state.trained.is_none_or(|last| {
        state.active.is_some() && sample_len(last.held) / DICTIONARY_SHARE < MAX_DICTIONARY
    })
}

/// What a keyspace holds if its dictionary should be judged again, `still`
/// being whether its writers have paused.
pub(super) fn due(
    context: &DictionaryContext,
    picture: &catalog::Picture,
    still: bool,
) -> Option<catalog::Holding> {
    let state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
    let trained = state.trained;
    let arrived = context.arrived();
    let full = trained.is_none_or(|last| arrived >= last.due);
    // A gather or fold can replace every sampled block without a single
    // arrival. Each growth or turnover trial earns at most one such look.
    let packed = trained.is_some_and(|last| !last.settled) && picture.settled();
    if !full && !still && !packed {
        return None;
    }
    let holding = picture.holding();
    if holding.raw() == 0 || state.active.is_none() && holding.stored < MIN_STORED {
        return None;
    }
    let Some(last) = trained else {
        return Some(holding);
    };
    (full || packed || holding.input() >= last.held + last.held.div_ceil(4)).then_some(holding)
}

/// Use the recovered picture as the baseline, before the first new
/// publication can be counted as part of the checkpoint.
pub(super) fn recovered(context: &DictionaryContext, picture: &catalog::Picture) {
    let mut state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
    if state.active.is_some() {
        state.trained = Some(trained_on(picture.holding(), context.arrived()));
    }
}

/// Training costs several times as much per byte as encoding. Waiting for
/// many times the sample keeps it a small part of the work of writing.
fn trained_on(holding: catalog::Holding, arrived: u64) -> Trained {
    let held = holding.input();
    let sampled = SAMPLED_SHARE * sample_len(held) as u64;
    Trained {
        held,
        due: arrived + held.max(sampled),
        settled: holding.settled,
    }
}

/// A claimed attempt, owned so that any worker can run it. Dropping it, run
/// or not, releases its build admission.
pub(super) struct Training {
    context: Arc<DictionaryContext>,
    live: Arc<AtomicBool>,
    picture: Arc<catalog::Picture>,
    holding: catalog::Holding,
    /// Bytes that had arrived, and the training before.
    arrived: u64,
    previous: Option<Trained>,
    sample: usize,
    examples: usize,
    _charge: crate::ledger::Charge,
}

impl Core {
    /// Claims a training if one is due and memory allows it.
    pub(super) fn claim_training(
        &self,
        picture: Arc<catalog::Picture>,
        context: Arc<DictionaryContext>,
        live: Arc<AtomicBool>,
        still: bool,
        reserved: usize,
    ) -> Option<Training> {
        if self.encoding.codec != crate::run::Codec::Zstd || !live.load(Ordering::Acquire) {
            return None;
        }
        let holding = due(&context, &picture, still)?;
        let cap = self.memory_limit.map_or_else(
            || self.chunks.ledger().training_cap(),
            |limit| {
                let usable = limit - self.chunks.reserve_limit();
                // Training competes with working memory only while it
                // runs. Use spare writer room before the store fills.
                usable
                    .saturating_sub(self.chunks.ledger().totals().used())
                    .saturating_sub(reserved)
            },
        );
        // Sampling needs one decoded block, flattening needs a second
        // sample and training needs the codec workspace. They do not overlap.
        let scratch = holding.largest_block.max(TRAINER_WORKSPACE);
        let desired = sample_len(holding.input()).min(holding.raw() as usize);
        let available = cap.saturating_sub(2 * CANDIDATE_ROOM);
        let sample = desired
            .min(available / 2)
            .min(available.saturating_sub(scratch));
        if self.memory_limit.is_some() && sample < desired.min(MIN_SAMPLE) {
            return None;
        }
        let sample = sample.max(desired.min(MIN_SAMPLE));
        // Leave room for whole records even if every block must be
        // expanded or sliced. Only charge the extra space when used.
        let base = sample.saturating_add(sample.max(scratch));
        let mut examples = sample;
        if self.memory_limit.is_some() {
            examples = examples.min(available.saturating_sub(base));
        }
        let charge = self.chunks.ledger().charge(
            crate::ledger::Account::BuildWorkspace,
            if self.memory_limit.is_some() {
                base + examples
            } else {
                base
            },
        );
        let arrived = context.arrived();
        let previous = context
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .trained
            .replace(trained_on(holding, arrived));
        Some(Training {
            arrived,
            previous,
            context,
            live,
            picture,
            holding,
            sample,
            examples,
            _charge: charge,
        })
    }

    /// Samples, trains and compares outside every engine lock, then adopts
    /// the best choice under the catalog lock. Returns whether it changed.
    /// A training that is superseded leaves everything as it was.
    pub(super) fn train(&self, job: Training) -> Result<bool, CompactionError> {
        #[cfg(test)]
        self.hooks.before_dictionary.run(());
        let Training {
            context,
            live,
            picture,
            holding,
            arrived,
            previous,
            sample: limit,
            examples,
            _charge: mut charge,
        } = job;
        // This trial is earned by packing, without requiring more input.
        let refresh = holding.settled && previous.is_some_and(|last| !last.settled);
        let superseded = || {
            let cancelled = context.superseded(arrived)
                || refresh && context.arrived() != arrived
                || !live.load(Ordering::Acquire)
                || self.is_closing();
            if cancelled {
                context
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .trained = previous;
            }
            cancelled
        };
        if superseded() {
            return Ok(false);
        }
        let (incumbent, compare) = {
            let state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
            (state.active.clone(), arrived >= state.compare_at)
        };
        let words = incumbent.as_ref().is_some_and(|d| d.words.is_some());
        let mut sample = Sample::default();
        if compare || words {
            sample.examples.limit = examples;
        }
        sample.examples.sample = limit;
        // Share by input weight. A few ungrouped waiting records
        // should not displace most of a packed column sample.
        let packed = u128::from(holding.input() - holding.waiting) * limit as u128
            / u128::from(holding.input().max(1));
        let collect = |picture: &catalog::Picture, sample: &mut Sample| {
            picture
                .sample_packed_blocks(packed as usize, sample)
                .and_then(|()| {
                    picture.sample_waiting_blocks(
                        limit,
                        self.target_block_compressed,
                        self.encoding,
                        sample,
                    )
                })
                .map_err(CompactionError::Read)
        };
        collect(&picture, &mut sample)?;
        let Sample {
            train,
            held,
            mut examples,
            deferred,
            deferred_bytes,
            bytes,
            ..
        } = sample;
        if superseded() || train.is_empty() || held.is_empty() {
            return Ok(false);
        }
        // Recover complete examples in sampling order before shuffling
        // the training chunks for FastCover.
        let mut offset = bytes - deferred_bytes;
        for ordinal in deferred {
            let before = ordinal.div_ceil(HELD_OUT_EVERY);
            let test = ordinal.is_multiple_of(HELD_OUT_EVERY);
            let block = if test {
                &held[before][..]
            } else {
                &train[ordinal - before][..]
            };
            examples
                .record(block, None, test, offset)
                .map_err(CompactionError::Read)?;
            offset += block.len();
        }
        if self.memory_limit.is_none() {
            charge.resize(charge.bytes() + examples.data.capacity());
        }
        // A good dictionary can shrink the files that set its successor's
        // capacity. Let the replacement try the same capacity, still
        // subject to the available sample and its share of memory.
        let target = (holding.stored / crate::run::DICTIONARY_MULTIPLE)
            .max(incumbent.as_ref().map_or(0, |d| d.bytes.len()))
            .min(limit / DICTIONARY_SHARE)
            .clamp(MIN_DICTIONARY, MAX_DICTIONARY);
        // Word blocks already have their own representation. Only
        // ordinary packed blocks tell us what columns actually saved.
        let ordinary = if words {
            1.0
        } else {
            holding.raw() as f64 / holding.input() as f64
        };
        let compared = compare && !examples.held.is_empty() && !examples.train.is_empty();
        let base = incumbent.as_ref().and_then(|d| d.words.as_deref());
        let mut candidate = examples.candidate(base, ordinary, target);
        // Only a second walk needs the files. Keep it after ordinary
        // training so the two sets of training bytes share one budget.
        let revisit = (candidate.is_some() && examples.skipped).then_some(picture);
        if superseded() {
            return Ok(false);
        }
        let active = if compare || !words {
            #[cfg(test)]
            self.hooks.before_ordinary_training.run(());
            let (train, sizes) = Sample::training(train);
            let raw: usize = held.iter().map(|b| b.len()).sum();
            let part = raw as f64 / holding.raw().max(raw as u64) as f64;
            // The held-out chunks bear their part of what the dictionary takes up,
            // several times its length, so that a small keyspace has a small one.
            let cost = |dictionary: Option<&Arc<SharedDictionary>>| {
                let own = dictionary.map_or(0, |d| d.memory());
                crate::run::dictionary_size(&held, dictionary, self.encoding) as f64
                    + own as f64 * part
            };
            let none = cost(None);
            let old = incumbent.as_ref().filter(|d| d.words.is_none());
            let current = old.map(|d| cost(Some(d)));
            if superseded() {
                return Ok(false);
            }
            let trial =
                SharedDictionary::train(&train, &sizes, target, self.chunks.ledger().clone());
            // Prepared tables count against memory, but only the serialized
            // dictionary contributes to the stored bytes of a rewrite.
            let stored = |cost: f64, d: &SharedDictionary| {
                cost - (d.memory() - d.stored_len()) as f64 * part
            };
            let before = old.zip(current).map_or(none, |(d, price)| stored(price, d));
            let pays = |after: f64| !refresh || after < replacement_limit(before, REWRITE_GAIN);
            if trial.as_ref().is_some_and(|d| {
                let price = cost(Some(d));
                price < adoption_limit(none, current) && pays(stored(price, d))
            }) {
                trial
            } else if current.is_some_and(|old| none >= old * (1.0 - ADOPTION_GAIN) || !pays(none))
            {
                incumbent.clone()
            } else {
                None
            }
        } else {
            drop(train);
            incumbent.clone()
        };
        drop(held);
        if superseded() {
            return Ok(false);
        }
        if let Some(picture) = revisit {
            // Large or already packed blocks can yield many more records
            // than fit as whole examples. Keep the same held-out chunks.
            let mut second = Sample {
                packed: candidate.take(),
                ..Sample::default()
            };
            collect(&picture, &mut second)?;
            candidate = second.packed;
        }
        let candidate = candidate.and_then(|train| examples.fit(self, target, train));
        let active = examples.choose(
            self,
            holding.input(),
            candidate,
            active,
            incumbent.as_ref(),
            refresh,
        );
        let _catalog = self.write_shared();
        if superseded() {
            return Ok(false);
        }
        #[cfg(any(test, feature = "diagnostics"))]
        self.resources
            .dictionary_trainings
            .fetch_add(1, Ordering::Relaxed);
        let mut state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
        if compared && holding.settled && limit == MAX_SAMPLE {
            // After a full packed sample, wait until the original volume falls
            // below the ordinary adoption margin relative to new input.
            state.compare_at =
                arrived.saturating_add((holding.input() as f64 / ADOPTION_GAIN) as u64);
        }
        if active.as_ref().map(|d| d.id) == incumbent.as_ref().map(|d| d.id) {
            return Ok(false);
        }
        #[cfg(any(test, feature = "diagnostics"))]
        if active.is_some() {
            self.resources
                .dictionary_adoptions
                .fetch_add(1, Ordering::Relaxed);
        }
        state.active = active;
        Ok(true)
    }
}

impl Examples {
    fn choose(
        self,
        core: &Core,
        total: u64,
        candidate: Option<Arc<SharedDictionary>>,
        baseline: Option<Arc<SharedDictionary>>,
        current: Option<&Arc<SharedDictionary>>,
        rewrite: bool,
    ) -> Option<Arc<SharedDictionary>> {
        let old = current.filter(|d| d.words.is_some());
        if self.held.is_empty() || self.train.is_empty() {
            return old.cloned().or(baseline);
        }
        // A word-only refresh starts with the incumbent. Otherwise first
        // judge the incumbent against the best ordinary encoding.
        let word_only = baseline.as_ref().is_some_and(|d| d.words.is_some());
        let keep = old.filter(|_| !word_only);
        if keep.is_none() && candidate.is_none() {
            return baseline;
        }
        let mut best = self.trial(core, total, baseline.as_ref());
        let mut choice = baseline;
        if let Some(dict) = keep {
            let size = self.trial(core, total, Some(dict));
            let keep_words = if rewrite {
                best >= replacement_limit(size, REWRITE_GAIN)
            } else {
                size <= best * (1.0 - REWRITE_GAIN)
            };
            if keep_words {
                best = size;
                choice = Some(dict.clone());
            }
        }
        if let Some(dict) = candidate {
            let words = choice.as_ref().and_then(|d| d.words.as_deref());
            let limit = if rewrite {
                replacement_limit(best, REWRITE_GAIN)
            } else {
                best * (1.0 - word_gain(words, dict.words.as_deref()))
            };
            let size = self.trial(core, total, Some(&dict));
            if size <= limit {
                choice = Some(dict);
            }
        }
        choice
    }

    fn trial(&self, core: &Core, total: u64, dict: Option<&Arc<SharedDictionary>>) -> f64 {
        // Include ordinary column trials. Keep these builds out of store totals.
        let pool = crate::chunk::ChunkPool::with_slots(0, 1);
        let mut builder =
            crate::run::RunBuilder::in_pool(core.encoding, core.target_block_compressed, &pool);
        builder.set_dictionary(dict);
        builder.limit_filter_build_bytes(0);
        for r in &self.held {
            let (k, v) = r.row(&self.data);
            builder
                .add(k, Value::Bytes(v))
                .expect("bounded sorted sample");
        }
        let run = builder.finish();
        let share = run.logical_len() as f64 / total.max(1) as f64;
        run.stored_len() as f64 + dict.map_or(0, |d| d.stored_len()) as f64 * share
    }

    // Both forms compress key prefixes. Charging words the full keys
    // here can rule them out before the stored-size comparison.
    fn shrinks(&self, words: &Words, ordinary: f64) -> bool {
        let mut packer = Packer::default();
        let mut bytes = 0;
        let mut packed = 0;
        for r in &self.held {
            let (k, v) = r.row(&self.data);
            bytes += v.len();
            packed += packer.pack(words, k, v).len();
            // A single row can show that packing is possible. Compare
            // aggregate savings when there are columns to displace.
            if ordinary == 1.0 && packed < bytes {
                break;
            }
        }
        (packed as f64) < bytes as f64 * ordinary
    }

    fn candidate(
        &mut self,
        base: Option<&Words>,
        ordinary: f64,
        target: usize,
    ) -> Option<PackedTraining> {
        if self.held.is_empty() || self.train.is_empty() {
            return None;
        }
        let data = &self.data;
        self.held.sort_unstable_by_key(|r| r.row(data).0);
        self.held.dedup_by_key(|r| r.row(data).0);
        let rows = || self.train.iter().map(|r| r.row(&self.data));
        let mut budget = crate::run::SAMPLE_CHUNK;
        let pilot = Words::learn(rows().take_while(|(k, v)| {
            let left = budget;
            budget = budget.saturating_sub(k.len() + v.len() + size_of::<Example>());
            left != 0
        }))?;
        if !self.shrinks(&pilot, ordinary) {
            return None;
        }
        let words = Words::grow(base, rows())?;
        Some(PackedTraining::new(words, self.sample, target))
    }

    fn fit(
        &self,
        core: &Core,
        target: usize,
        mut sample: PackedTraining,
    ) -> Option<Arc<SharedDictionary>> {
        if sample.raw == 0 {
            for r in &self.train {
                let (k, v) = r.row(&self.data);
                if !sample.push(k, v, v.len(), None) {
                    break;
                }
            }
        }
        let PackedTraining {
            words,
            data: train,
            sizes,
            raw,
            ..
        } = sample;
        if train.len() as u64 >= raw {
            return None;
        }
        let dict =
            SharedDictionary::train_packed(&train, &sizes, target, core.chunks.ledger().clone())?;
        Some(dict.with_words(words))
    }
}

#[cfg(test)]
#[path = "dictionaries_tests.rs"]
mod tests;
