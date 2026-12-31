//! Re-evaluate a keyspace dictionary on growth or turnover. Hold out the
//! first place and every tenth thereafter to score Zstandard dictionaries.

use super::*;
use crate::block::{BlockPosition, BlockView, Value};
use crate::run::words::{Packer, Words};
use crate::run::{
    Dictionaries, DictionaryContext, MAX_DICTIONARY, MIN_DICTIONARY, MIN_STORED, SAMPLE_CHUNK,
    SharedDictionary, Trained,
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
/// Reserve a tenth of sampled places for comparison, never for training.
const HELD_OUT_EVERY: usize = 10;

/// Training and comparison draw the same bounded slices, including on
/// oversized records. A held-out slice costs exactly its sampling weight.
#[derive(Default)]
pub(super) struct Sample {
    train: Vec<Box<[u8]>>,
    held: Vec<Box<[u8]>>,
    pub(super) bytes: usize,
    examples: Examples,
    chunks: usize,
    expanded: usize,
}

pub(super) struct Place {
    pub(super) held: bool,
    pub(super) take: bool,
    pub(super) read: usize,
    limit: usize,
}

impl Place {
    pub(super) fn more(&self, neighbourhood: usize) -> bool {
        self.read < SAMPLE_CHUNK || self.held && self.take && self.read < neighbourhood
    }

    pub(super) fn pack(&self, builder: &mut crate::run::RunBuilder, k: &[u8], v: &[u8]) {
        if self.read < SAMPLE_CHUNK {
            builder.add(k, Value::Bytes(v)).expect("bounded sorted row");
        }
    }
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
    places: Vec<std::ops::Range<usize>>,
    used: [usize; 2],
    skipped: bool,
    sliced: bool,
}

/// When whole examples run short, the sampled blocks can supply more
/// text for training the compressor on the proposed word codes.
struct PackedTraining {
    words: Words,
    packer: Packer,
    data: Vec<u8>,
    sizes: Vec<usize>,
    raw: u64,
    limit: usize,
    goal: usize,
}

impl PackedTraining {
    fn new(words: Words, limit: usize, target: usize) -> Self {
        Self {
            words,
            packer: Packer::default(),
            data: Vec::new(),
            sizes: Vec::new(),
            raw: 0,
            limit,
            goal: (target * crate::run::DICTIONARY_MULTIPLE).min(limit),
        }
    }

    // Cover at least a sample of original text and a dictionary's
    // training multiple of packed text. Spread both across the walk.
    fn ahead(&self, offset: usize) -> bool {
        self.raw > offset as u64
            && self.data.len() as u64 * self.limit as u64 > offset as u64 * self.goal as u64
    }

    // Only replay a complete block sample. Omitting slices would bias
    // the vocabulary towards small records.
    fn fill(&mut self, data: &[u8], sizes: &[usize]) -> Result<(), CompactionError> {
        let error = |e| CompactionError::Read(Sample::error(e));
        let mut offset = 0;
        for &size in sizes {
            let start = offset;
            offset += size;
            if self.ahead(start) {
                continue;
            }
            let view = BlockView::open(&data[start..offset]).map_err(error)?;
            let mut pos = BlockPosition::new();
            while let Some(row) = pos.next_record(view).map_err(error)? {
                if let Value::Bytes(v) = row.value
                    && !self.push(row.key, v)
                {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    fn push(&mut self, k: &[u8], v: &[u8]) -> bool {
        if v.is_empty() {
            return true;
        }
        let bytes = self.packer.pack(&self.words, k, v);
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
            return false;
        }
        if self.data.len() + bytes.len() > self.data.capacity() {
            let room = self.data.capacity() + (spare / 2);
            let growth = self.data.len().min(room - self.data.len()).max(bytes.len());
            self.data.reserve_exact(growth);
        }
        self.raw += v.len() as u64;
        self.sizes.push(bytes.len());
        self.data.extend_from_slice(bytes);
        true
    }
}

impl Sample {
    pub(super) fn error(e: crate::block::CorruptBlock) -> crate::run::CorruptRun {
        crate::run::CorruptRun {
            offset: 0,
            kind: crate::run::RunCorruption::Block(e.kind),
        }
    }

    pub(super) fn start(&mut self) -> Place {
        let held = self.chunks.is_multiple_of(HELD_OUT_EVERY);
        self.chunks += 1;
        let e = &mut self.examples;
        let used = e.used[usize::from(held)];
        // Reserve the packed training target (sixteen dictionary lengths
        // out of sixty-four) for trying layouts on independent rows.
        let trial = e.limit / 4;
        let limit = if held { trial } else { e.limit - trial };
        let take =
            used < limit && used as u64 * e.sample as u64 <= self.bytes as u64 * limit as u64;
        if held && take {
            e.places.push(e.held.len()..e.held.len());
        }
        e.skipped |= !take && !held;
        Place {
            held,
            take,
            read: 0,
            limit,
        }
    }

    pub(super) fn observe(&mut self, place: &mut Place, key: &[u8], v: &[u8]) {
        place.read += key.len() + v.len();
        let e = &mut self.examples;
        if !place.take || v.len() > e.limit / HELD_OUT_EVERY {
            return;
        }
        let size = key.len() + v.len();
        let used = &mut e.used[usize::from(place.held)];
        let cost = size + 2 * size_of::<Example>();
        if cost > place.limit - *used {
            e.skipped |= !place.held;
            place.take = false;
            return;
        }
        *used += cost;
        let data = &mut e.data;
        if data.len() + size > data.capacity() {
            data.reserve_exact(
                size.max(SAMPLE_CHUNK)
                    .max(data.len())
                    .min(e.limit - data.len()),
            );
        }
        let start = data.len() as u32;
        data.extend_from_slice(key);
        let mid = data.len() as u32;
        data.extend_from_slice(v);
        let rows = if place.held {
            e.places.last_mut().unwrap().end += 1;
            &mut e.held
        } else {
            &mut e.train
        };
        rows.push(Example(start, mid, data.len() as u32));
    }

    pub(super) fn collect(&mut self, builder: &mut crate::run::RunBuilder, limit: usize) {
        for (block, raw) in builder.samples() {
            self.chunks(&block, raw, 1, limit);
        }
    }

    pub(super) fn chunks(&mut self, block: &[u8], raw: usize, slices: usize, limit: usize) {
        let chunks = slices.min((block.len() / SAMPLE_CHUNK).max(1));
        let take = block.len().min(SAMPLE_CHUNK);
        for i in 0..chunks {
            if take > limit - self.bytes {
                self.bytes = limit;
                break;
            }
            self.chunks += usize::from(i != 0);
            let start = if chunks == 1 {
                (self.chunks - 1).saturating_mul(SAMPLE_CHUNK) % (block.len() - take + 1)
            } else {
                i * (block.len() - take) / (chunks - 1)
            };
            self.expanded += raw.saturating_sub(block.len()) * take / block.len();
            self.bytes += take;
            let held = (self.chunks - 1).is_multiple_of(HELD_OUT_EVERY);
            self.examples.sliced |= !held && take < block.len();
            let rows = if held {
                &mut self.held
            } else {
                &mut self.train
            };
            rows.push(block[start..start + take].into());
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
    current.map_or(limit, |cost| limit.min(replacement_limit(cost)))
}

// Either estimate can err. Even a cheaper trial must still win if the
// incumbent costs less than expected and the replacement costs more.
fn replacement_limit(current: f64) -> f64 {
    current * (1.0 - ADOPTION_GAIN) / (1.0 + ADOPTION_GAIN)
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
    if holding.raw() == 0 || state.current.iter().next().is_none() && holding.stored < MIN_STORED {
        return None;
    }
    let Some(last) = trained else {
        return Some(holding);
    };
    (full || packed || growth_basis(holding, &state.current) >= last.held + last.held.div_ceil(4))
        .then_some(holding)
}

/// In a mixed keyspace a small new range can cost more than all
/// earlier ranges put together. Judge growth at rest by that cost.
/// Turnover during writes still pays for training in input bytes.
fn growth_basis(holding: catalog::Holding, active: &Dictionaries) -> u64 {
    if active.ranges.is_some() {
        holding.stored as u64
    } else {
        holding.input()
    }
}

/// Use the recovered picture as the baseline, before the first new
/// publication can be counted as part of the checkpoint.
pub(super) fn recovered(context: &DictionaryContext, picture: &catalog::Picture) {
    let mut state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
    if state.current.iter().next().is_some() {
        state.trained = Some(trained_on(
            picture.holding(),
            context.arrived(),
            &state.current,
        ));
    }
}

/// Training costs several times as much per byte as encoding. Waiting for
/// many times the sample keeps it a small part of the work of writing.
fn trained_on(holding: catalog::Holding, arrived: u64, active: &Dictionaries) -> Trained {
    let held = holding.input();
    let sampled = SAMPLED_SHARE * sample_len(held) as u64;
    Trained {
        held: growth_basis(holding, active),
        due: arrived + held.max(sampled),
        settled: holding.settled,
    }
}

pub(super) struct TrainingRoom {
    pub(super) reserved: usize,
    pub(super) at_rest: bool,
    /// Whole-row allowance on a trial cut short by other work.
    pub(super) retry: Option<usize>,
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
    pub(super) short: Option<usize>,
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
        room: TrainingRoom,
    ) -> Option<Training> {
        if self.encoding.codec != crate::run::Codec::Zstd || !live.load(Ordering::Acquire) {
            return None;
        }
        let earned = due(&context, &picture, still);
        let holding = earned.or_else(|| room.retry.map(|_| picture.holding()))?;
        let cap = self.memory_limit.map_or_else(
            || self.chunks.ledger().training_cap(),
            |limit| {
                let usable = limit - self.chunks.reserve_limit();
                // Training competes with working memory only while it
                // runs. Use spare writer room before the store fills.
                usable
                    .saturating_sub(self.chunks.ledger().totals().used())
                    .saturating_sub(room.reserved)
            },
        );
        // Sampling needs one decoded block, flattening needs a second
        // sample and training needs the codec workspace. They do not overlap.
        let scratch = holding.largest_block.max(TRAINER_WORKSPACE);
        let desired = sample_len(holding.input()).min(holding.raw() as usize);
        let minimum = desired.min(MIN_SAMPLE);
        let available = cap.saturating_sub(2 * CANDIDATE_ROOM);
        let sample = desired
            .min(available / 2)
            .min(available.saturating_sub(scratch));
        if self.memory_limit.is_some() && sample < minimum {
            return None;
        }
        // With the writers' allowance available, give each form the
        // same sample. Only the blocks need a second copy for flattening.
        let sample = if room.at_rest {
            let both = (available / 3).min(available.saturating_sub(scratch) / 2);
            if both >= minimum {
                sample.min(both)
            } else {
                sample
            }
        } else {
            sample.max(minimum)
        };
        // Leave room for whole records even if every block must be
        // expanded or sliced. Only charge the extra space when used.
        let base = sample.saturating_add(sample.max(scratch));
        let mut examples = sample;
        if self.memory_limit.is_some() {
            examples = examples.min(available.saturating_sub(base));
            // A few rows from one place cannot judge the whole keyspace.
            if examples < minimum {
                examples = 0;
            }
        }
        if earned.is_none() && room.retry.is_some_and(|prior| examples <= prior) {
            return None;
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
        let previous = {
            let mut state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
            let trial = trained_on(holding, arrived, &state.current);
            state.trained.replace(trial)
        };
        Some(Training {
            arrived,
            previous,
            context,
            live,
            picture,
            holding,
            sample,
            examples,
            short: (self.memory_limit.is_some() && examples < desired).then_some(examples),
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
            ..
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
        let incumbent = context.current();
        if examples == 0 && incumbent.iter().any(|d| d.words.is_some()) {
            return Ok(false);
        }
        let mut sample = Sample::default();
        sample.examples.limit = examples;
        sample.examples.sample = limit;
        // Share by input weight. A few ungrouped waiting records
        // should not displace most of a packed column sample.
        let packed = u128::from(holding.input() - holding.waiting) * limit as u128
            / u128::from(holding.input().max(1));
        picture
            .sample(
                packed as usize,
                limit,
                self.target_block_compressed,
                self.encoding,
                &mut sample,
            )
            .map_err(CompactionError::Read)?;
        drop(picture);
        let Sample {
            train,
            held,
            mut examples,
            bytes,
            expanded,
            ..
        } = sample;
        if superseded() || train.is_empty() || held.is_empty() {
            return Ok(false);
        }
        if self.memory_limit.is_none() {
            charge.resize(charge.bytes() + examples.data.capacity());
        }
        // While rows are still moving, train once. On a single stripe
        // price smaller dictionaries against the sample ceiling.
        let ceiling = (limit / DICTIONARY_SHARE).clamp(MIN_DICTIONARY, MAX_DICTIONARY);
        let compact =
            (holding.stored / crate::run::DICTIONARY_MULTIPLE).clamp(MIN_DICTIONARY, ceiling);
        let target = if holding.settled {
            ceiling
        } else {
            compact
                .max(incumbent.iter().map(|d| d.bytes.len()).max().unwrap_or(0))
                .min(ceiling)
        };
        // Price the dictionary by the input represented by these blocks.
        let ordinary = bytes as f64 / (bytes + expanded) as f64;
        let base = incumbent.iter().find_map(|d| d.words.as_deref());
        let mut candidate = examples.candidate(base, target);
        if superseded() {
            return Ok(false);
        }
        let (train, sizes) = Sample::training(train);
        let active = {
            #[cfg(test)]
            self.hooks.before_ordinary_training.run(());
            let raw: usize = held.iter().map(|b| b.len()).sum();
            let part = (raw as f64 / ordinary / holding.input() as f64).min(1.0);
            // The held-out chunks bear their part of what the dictionary takes up,
            // several times its length, so that a small keyspace has a small one.
            let cost = |dictionary: Option<&Arc<SharedDictionary>>| {
                let own = dictionary.map_or(0, |d| d.memory());
                crate::run::dictionary_size(&held, dictionary, self.encoding) as f64
                    + own as f64 * part
            };
            let none = cost(None);
            let old = incumbent.iter().find(|d| d.words.is_none());
            let current = old.map(|d| cost(Some(d)));
            if superseded() {
                return Ok(false);
            }
            let mut best = adoption_limit(none, current.or(refresh.then_some(none)));
            let mut choice = old
                .filter(|_| current.is_some_and(|cost| none >= replacement_limit(cost)))
                .cloned();
            let small = (holding.settled && compact < target).then_some(compact);
            // A short vocabulary may fit at the floor even when the
            // tables for the compact target would cost too much.
            let floor = small
                .filter(|&c| c > MIN_DICTIONARY)
                .map(|_| MIN_DICTIONARY);
            for capacity in floor.into_iter().chain(small).chain([target]) {
                let Some(dict) =
                    SharedDictionary::train(&train, &sizes, capacity, self.chunks.ledger().clone())
                else {
                    continue;
                };
                let price = cost(Some(&dict));
                if price < best {
                    choice = Some(dict);
                    best = price;
                }
            }
            choice
        };
        drop(held);
        if superseded() {
            return Ok(false);
        }
        if examples.skipped
            && !examples.sliced
            && let Some(packed) = candidate.as_mut()
        {
            packed.fill(&train, &sizes)?;
        }
        drop((train, sizes));
        let candidate = candidate.and_then(|train| examples.fit(self, target, train));
        let active = examples.choose(
            self,
            holding.input(),
            candidate,
            active,
            &incumbent,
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
        if active.same(&incumbent) {
            return Ok(false);
        }
        #[cfg(any(test, feature = "diagnostics"))]
        if active.iter().next().is_some() {
            self.resources
                .dictionary_adoptions
                .fetch_add(1, Ordering::Relaxed);
        }
        // A change between one and two forms changes the growth measure.
        state.trained = Some(trained_on(holding, arrived, &active));
        state.current = active;
        Ok(true)
    }
}

struct Trial {
    total: f64,
    dictionary: f64,
    places: Vec<f64>,
}

impl Examples {
    fn choose(
        self,
        core: &Core,
        total: u64,
        candidate: Option<Arc<SharedDictionary>>,
        ordinary: Option<Arc<SharedDictionary>>,
        current: &Dictionaries,
        refresh: bool,
    ) -> Dictionaries {
        let old = current.iter().find(|d| d.words.is_some());
        if self.held.is_empty() || self.train.is_empty() {
            return if old.is_some() {
                current.clone()
            } else {
                Dictionaries::single(ordinary)
            };
        }
        if old.is_none() && candidate.is_none() {
            return Dictionaries::single(ordinary);
        }
        let plain = self.trial(core, total, ordinary.as_ref());
        let mut best = plain.total;
        let mut single = ordinary.clone();
        let mut mixed = None;
        for (incumbent, dict) in [(true, old), (false, candidate.as_ref())] {
            let Some(dict) = dict else { continue };
            let words = self.trial(core, total, Some(dict));
            let wins = if incumbent && refresh {
                best >= replacement_limit(words.total)
            } else if !incumbent && (refresh || single.is_some()) {
                words.total <= replacement_limit(best)
            } else {
                words.total <= best * (1.0 - ADOPTION_GAIN)
            };
            if wins {
                single = Some(dict.clone());
                best = words.total;
            }
            if let Some((cost, first_words, cuts)) = self.ranges(&plain, &words, current)
                && mixed
                    .as_ref()
                    .is_none_or(|(price, _)| cost < replacement_limit(*price))
            {
                let mut pair = [ordinary.clone(), Some(dict.clone())];
                if first_words {
                    pair.swap(0, 1);
                }
                let [first, other] = pair;
                mixed = Dictionaries::alternating(first, other, cuts).map(|d| (cost, d));
            }
        }
        if let Some((cost, pair)) = mixed
            && cost <= best * (1.0 - ADOPTION_GAIN)
        {
            return pair;
        }
        Dictionaries::single(single)
    }

    /// The cheapest prefix ending in each form either continued it or
    /// paid one whole-sample adoption margin to switch at this place.
    fn ranges(
        &self,
        plain: &Trial,
        words: &Trial,
        current: &Dictionaries,
    ) -> Option<(f64, bool, Vec<Vec<u8>>)> {
        let best = plain.total.min(words.total);
        let step = best * ADOPTION_GAIN;
        let mut cost = [0.0_f64; 2];
        let mut path = Vec::with_capacity(self.places.len());
        for (&a, &b) in plain.places.iter().zip(&words.places) {
            let [x, y] = cost;
            path.push([y + step < x, y <= x + step]);
            cost = [x.min(y + step) + a, y.min(x + step) + b];
        }
        let mut word = cost[1] < cost[0];
        let own = plain.dictionary + words.dictionary;
        let price = cost[usize::from(word)] + own;
        let key = |i: usize| self.held[self.places[i].start].row(&self.data).0;
        // Existing cuts have already paid for the switch. Charge both
        // dictionaries, but avoid rewriting fresh files for sampling noise.
        if let Some(ranges) = &current.ranges {
            let kept = plain
                .places
                .iter()
                .zip(&words.places)
                .enumerate()
                .map(|(i, (&a, &b))| {
                    if current.at(key(i)).0.is_some_and(|d| d.words.is_some()) {
                        b
                    } else {
                        a
                    }
                })
                .sum::<f64>()
                + own;
            if price >= replacement_limit(kept) && kept <= best * (1.0 - ADOPTION_GAIN) {
                let first = current.first.as_ref().is_some_and(|d| d.words.is_some());
                return Some((kept, first, ranges.cuts.clone()));
            }
        }
        if price > best * (1.0 - ADOPTION_GAIN) {
            return None;
        }
        let mut cuts = Vec::new();
        for i in (1..path.len()).rev() {
            let prior = path[i][usize::from(word)];
            if word != prior {
                // Use the shortest prefix separating the two places so
                // a common key prefix stays together across sample gaps.
                let left = self.held[self.places[i - 1].end - 1].row(&self.data).0;
                let right = key(i);
                cuts.push(right[..=crate::block::common_prefix_len(left, right)].to_vec());
                word = prior;
            }
        }
        cuts.reverse();
        Some((price, word, cuts))
    }

    fn trial(&self, core: &Core, total: u64, dict: Option<&Arc<SharedDictionary>>) -> Trial {
        // Include ordinary column trials. Keep these builds out of store totals.
        let pool = crate::chunk::ChunkPool::with_slots(0, 1);
        let mut builder =
            crate::run::RunBuilder::in_pool(core.encoding, core.target_block_compressed, &pool);
        builder.set_dictionary(dict);
        builder.limit_filter_build_bytes(0);
        let mut places = Vec::with_capacity(self.places.len());
        let mut before = 0.;
        for place in &self.places {
            for r in &self.held[place.clone()] {
                let (k, v) = r.row(&self.data);
                builder
                    .add(k, Value::Bytes(v))
                    .expect("bounded sorted sample");
            }
            builder.end_place();
            let bytes = builder.placed_bytes() as f64;
            places.push(bytes - before);
            before = bytes;
        }
        let run = builder.finish();
        let share = run.logical_len() as f64 / total.max(1) as f64;
        let dictionary = dict.map_or(0, |d| d.stored_len()) as f64 * share;
        Trial {
            total: run.stored_len() as f64 + dictionary,
            dictionary,
            places,
        }
    }

    fn candidate(&mut self, base: Option<&Words>, target: usize) -> Option<PackedTraining> {
        if self.held.is_empty() || self.train.is_empty() {
            return None;
        }
        let data = &self.data;
        self.places.retain(|p| !p.is_empty());
        self.places
            .sort_unstable_by_key(|place| self.held[place.start].row(data).0);
        // Places from overlapping stripes can repeat a prefix of rows.
        // Keep exactly the strictly increasing subsequence the trials pack.
        let mut last = None;
        self.places.retain_mut(|place| {
            while place.start < place.end
                && last.is_some_and(|k| self.held[place.start].row(data).0 <= k)
            {
                place.start += 1;
            }
            if place.start == place.end {
                return false;
            }
            last = Some(self.held[place.end - 1].row(data).0);
            true
        });
        let rows = || self.train.iter().map(|r| r.row(&self.data));
        let mut budget = crate::run::SAMPLE_CHUNK;
        let pilot = Words::learn(rows().take_while(|(k, v)| {
            let left = budget;
            budget = budget.saturating_sub(k.len() + v.len() + size_of::<Example>());
            left != 0
        }))?;
        // Only the trial run can tell whether shared columns pay.
        // The pilot just needs to show that a value can shrink.
        let mut packer = Packer::default();
        if !self.held.iter().any(|r| {
            let (k, v) = r.row(data);
            packer.pack(&pilot, k, v).len() < v.len()
        }) {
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
                if !sample.push(k, v) {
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
