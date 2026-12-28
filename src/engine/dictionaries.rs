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
/// FastCover's frequency tables, contexts and output buffer.
const TRAINER_WORKSPACE: usize = 16 << 20;
/// Space per candidate including prepared tables, charged separately.
const CANDIDATE_ROOM: usize = 4 << 20;
/// Allow for error on each side of a comparison before rewriting a keyspace.
const ADOPTION_GAIN: f64 = 0.02;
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
}

type Example = (Box<[u8]>, Box<[u8]>);

/// Whole records for a second, layout-aware comparison. Bound their
/// payload and metadata independently inside the training workspace.
#[derive(Default)]
struct Examples {
    limit: usize,
    sample: usize,
    train: Vec<Example>,
    held: Vec<Example>,
    bytes: usize,
}

impl Sample {
    pub(super) fn observe(
        &mut self,
        block: &[u8],
        dict: Option<&SharedDictionary>,
    ) -> Result<(), crate::run::CorruptRun> {
        let examples = &mut self.examples;
        if examples.bytes >= examples.limit
            || examples.bytes as u64 * examples.sample as u64
                > self.bytes as u64 * examples.limit as u64
        {
            return Ok(());
        }
        let held = (self.train.len() + self.held.len()).is_multiple_of(HELD_OUT_EVERY);
        let rows = if held {
            &mut examples.held
        } else {
            &mut examples.train
        };
        let mut position = BlockPosition::new();
        let mut expanded = Vec::new();
        let error = |e: crate::block::CorruptBlock| crate::run::CorruptRun {
            offset: 0,
            kind: crate::run::RunCorruption::Block(e.kind),
        };
        let view = BlockView::open(block).map_err(error)?;
        while let Some(r) = position.next_record(view).map_err(error)? {
            let Value::Bytes(mut v) = r.value else {
                continue;
            };
            let words = dict.and_then(|d| d.words.as_deref());
            let size = if words.is_some() {
                crate::run::words::original(v)
            } else {
                v.len()
            };
            if size > examples.limit / HELD_OUT_EVERY {
                continue;
            }
            if let Some(w) = words {
                w.unpack(r.key, v, &mut expanded);
                v = &expanded;
            }
            let used = size + r.key.len() + 2 * size_of::<Example>();
            if used > examples.limit - examples.bytes {
                examples.limit = examples.bytes;
                break;
            }
            examples.bytes += used;
            rows.push((r.key.into(), v.into()));
            if examples.bytes >= examples.limit {
                break;
            }
        }
        Ok(())
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn push(&mut self, chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        self.bytes += chunk.len();
        if (self.train.len() + self.held.len()).is_multiple_of(HELD_OUT_EVERY) {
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
    let baseline = current.map_or(plain, |cost| plain.min(cost / (1.0 + ADOPTION_GAIN)));
    baseline * (1.0 - ADOPTION_GAIN)
}

/// What a keyspace holds if its dictionary should be judged again, `still`
/// being whether its writers have paused.
pub(super) fn due(
    context: &DictionaryContext,
    picture: &catalog::Picture,
    still: bool,
) -> Option<catalog::Holding> {
    let mut state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
    let trained = state.trained;
    let arrived = context.arrived();
    let full = trained.is_none_or(|last| arrived >= last.due);
    if !full && !still {
        return None;
    }
    let holding = picture.holding();
    if holding.raw() == 0 || state.active.is_none() && holding.stored < MIN_STORED {
        return None;
    }
    let Some(last) = trained else {
        // A recovered dictionary stands for what was recovered with it.
        if state.active.is_some() {
            state.trained = Some(trained_on(holding.input(), arrived));
            return None;
        }
        return Some(holding);
    };
    (full || holding.input() >= last.held + last.held.div_ceil(4)).then_some(holding)
}

/// Training costs several times as much per byte as encoding. Waiting for
/// many times the sample keeps it a small part of the work of writing.
fn trained_on(held: u64, arrived: u64) -> Trained {
    let sampled = SAMPLED_SHARE * sample_len(held) as u64;
    Trained {
        held,
        due: arrived + held.max(sampled),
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
        reserved_by_others: usize,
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
                    .saturating_sub(reserved_by_others)
                    .saturating_sub((limit / 8).min(64 << 20))
            },
        );
        // Sampling needs one decoded block, flattening needs a second
        // sample and training needs the codec workspace. They do not overlap.
        let scratch = holding.largest_block.max(TRAINER_WORKSPACE);
        let desired = sample_len(holding.raw());
        let available = cap.saturating_sub(2 * CANDIDATE_ROOM);
        let sample = desired
            .min(available / 2)
            .min(available.saturating_sub(scratch));
        if self.memory_limit.is_some() && sample < desired.min(MIN_SAMPLE) {
            return None;
        }
        let sample = sample.max(desired.min(MIN_SAMPLE));
        // Whole records coexist with flattened chunks. Later their
        // packed copies replace those chunks before the next training.
        let base = sample.saturating_add(sample.max(scratch));
        let mut examples = sample.min(TRAINER_WORKSPACE / 2);
        if self.memory_limit.is_some() {
            examples = examples.min(available.saturating_sub(base));
        }
        let charge = self.chunks.ledger().charge(
            crate::ledger::Account::BuildWorkspace,
            base.saturating_add(examples),
        );
        let arrived = context.arrived();
        let previous = context
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .trained
            .replace(trained_on(holding.input(), arrived));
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
            _charge,
        } = job;
        let superseded = || {
            if !context.superseded(arrived) {
                return false;
            }
            context
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .trained = previous;
            true
        };
        if superseded() || !live.load(Ordering::Acquire) {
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
            .sample_packed_blocks(packed as usize, &mut sample)
            .and_then(|()| {
                picture.sample_waiting_blocks(
                    limit,
                    self.target_block_compressed,
                    self.encoding,
                    &mut sample,
                )
            })
            .map_err(CompactionError::Read)?;
        // Training outlasts many merges. Let go of what they replace.
        drop(picture);
        let Sample {
            train,
            held,
            examples,
            ..
        } = sample;
        if superseded() || train.is_empty() || held.is_empty() || !live.load(Ordering::Acquire) {
            return Ok(false);
        }
        let (train, sizes) = Sample::training(train);
        let target = (holding.stored / crate::run::DICTIONARY_MULTIPLE)
            .min(limit / 8)
            .clamp(MIN_DICTIONARY, MAX_DICTIONARY);
        let raw: usize = held.iter().map(|b| b.len()).sum();
        let part = raw as f64 / holding.raw().max(raw as u64) as f64;
        // The held-out chunks bear their part of what the dictionary takes up,
        // several times its length, so that a small keyspace has a small one.
        let cost = |dictionary: Option<&Arc<SharedDictionary>>| {
            let own = dictionary.map_or(0, |d| d.memory());
            crate::run::dictionary_size(&held, dictionary, self.encoding) as f64 + own as f64 * part
        };
        let none = cost(None);
        let incumbent = context.active();
        let current = incumbent
            .as_ref()
            .filter(|d| d.words.is_none())
            .map(|d| cost(Some(d)));
        let better = |new: f64, old: f64| new < old * (1.0 - ADOPTION_GAIN);
        let mut best = adoption_limit(none, current);
        let mut active = None;
        let mut size = target;
        loop {
            if superseded() || !live.load(Ordering::Acquire) {
                return Ok(false);
            }
            let Some(dict) =
                SharedDictionary::train(&train, &sizes, size, self.chunks.ledger().clone())
            else {
                break;
            };
            let new = cost(Some(&dict));
            let short = dict.bytes.len() < size;
            if new < best {
                best = new;
                active = Some(dict);
            }
            if size != target || target == MIN_DICTIONARY {
                break;
            }
            // FastCover can stop early in a stretch with no new matches.
            // Try a smaller capacity based on how much compressed data
            // the training sample represents. Keep the better result.
            size = if short {
                let estimated = (none * train.len() as f64 / raw as f64) as usize;
                (estimated / crate::run::DICTIONARY_MULTIPLE).max(MIN_DICTIONARY)
            } else if !better(new, none) {
                MIN_DICTIONARY
            } else {
                break;
            };
            if size >= target {
                break;
            }
        }
        // Neither scoring buffer needs to wait for the catalog lock.
        drop((train, sizes, held));
        if superseded() || !live.load(Ordering::Acquire) {
            return Ok(false);
        }
        if active.is_none() && current.is_some_and(|old| !better(none, old)) {
            active = incumbent.clone();
        }
        active = examples.choose(self, holding.input(), active, incumbent.as_ref());
        let _catalog = self.write_shared();
        if superseded() || !live.load(Ordering::Acquire) {
            return Ok(false);
        }
        #[cfg(any(test, feature = "diagnostics"))]
        self.resources
            .dictionary_trainings
            .fetch_add(1, Ordering::Relaxed);
        if active.as_ref().map(|d| d.id) == incumbent.as_ref().map(|d| d.id) {
            return Ok(false);
        }
        #[cfg(any(test, feature = "diagnostics"))]
        if active.is_some() {
            self.resources
                .dictionary_adoptions
                .fetch_add(1, Ordering::Relaxed);
        }
        context
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .active = active;
        Ok(true)
    }
}

impl Examples {
    fn choose(
        mut self,
        core: &Core,
        total: u64,
        plain: Option<Arc<SharedDictionary>>,
        current: Option<&Arc<SharedDictionary>>,
    ) -> Option<Arc<SharedDictionary>> {
        let old = current.filter(|d| d.words.is_some());
        if self.held.is_empty() || self.train.is_empty() {
            return old.cloned().or(plain);
        }
        self.held.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        self.held.dedup_by(|a, b| a.0 == b.0);
        let candidate = self.candidate(core);
        if candidate.is_none() && old.is_none() {
            return plain;
        }
        // Run the actual builder, including its ordinary column trials.
        // A private pool keeps these trials out of the store's work totals.
        let pool = crate::chunk::ChunkPool::with_slots(0, 1);
        let price = |dict: Option<&Arc<SharedDictionary>>| {
            let mut builder =
                crate::run::RunBuilder::in_pool(core.encoding, core.target_block_compressed, &pool);
            builder.set_dictionary(dict);
            builder.limit_filter_build_bytes(0);
            for (k, v) in &self.held {
                builder
                    .add(k, Value::Bytes(v))
                    .expect("bounded sorted sample");
            }
            let run = builder.finish();
            let share = run.logical_len() as f64 / total.max(1) as f64;
            // A short scan pays for the stored bytes and up to one
            // extra block at its edges. Charge a second dispatch per
            // reconstructed value and a byte per pair of 64-bit words
            // walked after decompression.
            let work = if dict.is_some_and(|d| d.words.is_some()) {
                run.raw_block_bytes() as f64 / 16.0 + 8.0 * run.len() as f64
            } else {
                0.0
            };
            let edge =
                run.frame_bytes() as f64 * run.len() as f64 / run.block_count() as f64 / 10.0;
            let space = run.stored_len() as f64 + dict.map_or(0, |d| d.memory()) as f64 * share;
            (space, space + edge + work)
        };
        let mut best = price(plain.as_ref());
        let mut choice = plain;
        if let Some(d) = old {
            let keep = price(Some(d));
            if keep.0 * (1.0 - ADOPTION_GAIN) <= best.0 && keep.1 * (1.0 - ADOPTION_GAIN) <= best.1
            {
                best = keep;
                choice = Some(d.clone());
            }
        }
        if let Some(d) = candidate
            && {
                let new = price(Some(&d));
                new.0 < best.0 * (1.0 - ADOPTION_GAIN) && new.1 < best.1 * (1.0 - ADOPTION_GAIN)
            }
        {
            return Some(d);
        }
        choice
    }

    fn candidate(&self, core: &Core) -> Option<Arc<SharedDictionary>> {
        // A pilot that cannot save even the literal markers need not
        // walk the entire sample. Train and test on disjoint records.
        let mut packer = Packer::default();
        let mut budget = crate::run::SAMPLE_CHUNK;
        let pilot = Words::learn(self.train.iter().map(|(k, v)| (&**k, &**v)).take_while(
            |(k, v)| {
                let left = budget;
                budget = budget.saturating_sub(k.len() + v.len() + size_of::<Example>());
                left != 0
            },
        ))?;
        if !self
            .held
            .iter()
            .any(|(k, v)| packer.pack(&pilot, k, v).len() < v.len())
        {
            return None;
        }
        let words = Words::learn(self.train.iter().map(|(k, v)| (&**k, &**v)))?;
        let mut train = Vec::new();
        let mut sizes = Vec::new();
        let mut raw = 0;
        for (k, v) in &self.train {
            let bytes = packer.pack(&words, k, v);
            if !bytes.is_empty() {
                sizes.push(bytes.len());
                train.extend_from_slice(bytes);
            }
            raw += v.len();
        }
        if train.len() >= raw {
            return None;
        }
        let dict = SharedDictionary::train(
            &train,
            &sizes,
            train.len() / crate::run::DICTIONARY_MULTIPLE,
            core.chunks.ledger().clone(),
        )?;
        Some(dict.with_words(words))
    }
}

#[cfg(test)]
#[path = "dictionaries_tests.rs"]
mod tests;
