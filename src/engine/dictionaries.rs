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
/// A clear change in compression or in the score for repacking every value.
const CLEAR_CHANGE: f64 = 0.25;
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
    waiting_saving: f64,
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
}

impl Sample {
    pub(super) fn waiting_columns(&mut self, stored: usize, raw: usize) {
        self.waiting_saving = 1.0 - stored as f64 / raw as f64;
    }

    pub(super) fn observe(
        &mut self,
        block: &[u8],
        dict: Option<&SharedDictionary>,
        remaining: usize,
    ) -> Result<(), crate::run::CorruptRun> {
        if self.examples.limit == 0 {
            return Ok(());
        }
        let ordinal = self.train.len() + self.held.len();
        let words = dict.and_then(|d| d.words.as_deref());
        if words.is_none() && block.len() <= remaining.min(crate::run::SAMPLE_CHUNK) {
            self.deferred.push(ordinal);
            self.deferred_bytes += block.len();
            return Ok(());
        }
        self.examples.record(
            block,
            words,
            ordinal.is_multiple_of(HELD_OUT_EVERY),
            self.bytes - self.deferred_bytes,
        )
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
            return Ok(());
        }
        let rows = if held {
            &mut self.held
        } else {
            &mut self.train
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
            let size = if words.is_some() {
                crate::run::words::original(v)
            } else {
                v.len()
            };
            if size > self.limit / HELD_OUT_EVERY {
                continue;
            }
            if let Some(w) = words {
                w.unpack(r.key, v, &mut expanded);
                v = &expanded;
            }
            let used = size + r.key.len() + 2 * size_of::<Example>();
            if used > self.limit - self.bytes {
                self.limit = self.bytes;
                break;
            }
            self.bytes += used;
            let data = &mut self.data;
            if data.len() + size + r.key.len() > data.capacity() {
                data.reserve_exact(
                    (size + r.key.len())
                        .max(crate::run::SAMPLE_CHUNK)
                        .max(data.len())
                        .min(self.limit - data.len()),
                );
            }
            let start = data.len() as u32;
            data.extend_from_slice(r.key);
            let mid = data.len() as u32;
            data.extend_from_slice(v);
            rows.push(Example(start, mid, data.len() as u32));
            if self.bytes >= self.limit {
                break;
            }
        }
        Ok(())
    }
}

impl Sample {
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
    fn training(mut chunks: Vec<Box<[u8]>>) -> (Vec<u8>, Vec<usize>, Vec<std::ops::Range<usize>>) {
        let mut order: Vec<_> = (0..chunks.len()).collect();
        for i in (1..chunks.len()).rev() {
            let j = crate::run::key_hash(&i.to_le_bytes()) as usize % (i + 1);
            chunks.swap(i, j);
            order.swap(i, j);
        }
        let sizes = chunks.iter().map(|c| c.len()).collect();
        let mut offsets = vec![0..0; chunks.len()];
        let mut at = 0;
        for (i, chunk) in order.into_iter().zip(&chunks) {
            offsets[i] = at..at + chunk.len();
            at += chunk.len();
        }
        (chunks.concat(), sizes, offsets)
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
            _charge: mut charge,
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
        let fraction = holding.stored as f64 / holding.input() as f64;
        let (incumbent, compare) = {
            let state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
            // Use the same relative change as the growth check at a pause.
            let compare = arrived >= state.compare_at
                || fraction > state.stored_fraction * (1.0 + CLEAR_CHANGE);
            (state.active.clone(), compare)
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
            mut train,
            held,
            mut examples,
            deferred,
            deferred_bytes,
            waiting_saving,
            bytes,
        } = sample;
        if superseded() || train.is_empty() || held.is_empty() || !live.load(Ordering::Acquire) {
            return Ok(false);
        }
        if self.memory_limit.is_none() {
            charge.resize(charge.bytes() + examples.data.capacity());
        }
        let plain = (compare || !words).then(|| Sample::training(std::mem::take(&mut train)));
        let target = (holding.stored / crate::run::DICTIONARY_MULTIPLE)
            .min(limit / 8)
            .clamp(MIN_DICTIONARY, MAX_DICTIONARY);
        let mut active = if let Some((train, sizes, _)) = &plain {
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
                    SharedDictionary::train(train, sizes, size, self.chunks.ledger().clone())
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
            if active.is_none() && current.is_some_and(|old| !better(none, old)) {
                active = incumbent.clone();
            }
            active
        } else {
            incumbent.clone()
        };
        // Recover complete examples in the original order, whether
        // FastCover needed a shuffled, flattened copy or not.
        let mut offset = bytes - deferred_bytes;
        for ordinal in deferred {
            let before = ordinal.div_ceil(HELD_OUT_EVERY);
            let test = ordinal.is_multiple_of(HELD_OUT_EVERY);
            let block = if test {
                &held[before][..]
            } else if let Some((flat, _, offsets)) = &plain {
                &flat[offsets[ordinal - before].clone()]
            } else {
                &train[ordinal - before][..]
            };
            examples
                .record(block, None, test, offset)
                .map_err(CompactionError::Read)?;
            offset += block.len();
        }
        drop((train, plain, held));
        if superseded() || !live.load(Ordering::Acquire) {
            return Ok(false);
        }
        // Compare the pilot against what ordinary columns already
        // achieve before compression, including waiting rows.
        let ordinary = if words {
            1.0
        } else {
            (holding.raw() as f64 - holding.waiting as f64 * waiting_saving)
                / holding.input() as f64
        };
        let compared = compare && !examples.held.is_empty() && !examples.train.is_empty();
        active = examples.choose(
            self,
            holding.input(),
            target,
            active,
            incumbent.as_ref(),
            ordinary,
        );
        let _catalog = self.write_shared();
        if superseded() || !live.load(Ordering::Acquire) {
            return Ok(false);
        }
        #[cfg(any(test, feature = "diagnostics"))]
        self.resources
            .dictionary_trainings
            .fetch_add(1, Ordering::Relaxed);
        let mut state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
        if compared {
            // Revisit once the original volume falls below the adoption
            // margin relative to new input, including overwrites.
            state.compare_at =
                arrived.saturating_add((holding.input() as f64 / ADOPTION_GAIN) as u64);
            state.stored_fraction = fraction;
        } else if !compare {
            state.stored_fraction = state.stored_fraction.min(fraction);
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

fn replace_dictionary(old: Option<&Words>, new: Option<&Words>, best: f64, price: f64) -> bool {
    if let (Some(old), Some(new)) = (old, new)
        && !new.bytes.starts_with(&old.bytes)
    {
        // Losing the old codes means unpacking and repacking every value.
        return price <= best * (1.0 - CLEAR_CHANGE);
    }
    price < best * (1.0 - ADOPTION_GAIN)
}

struct Trial {
    space: f64,
    one: f64,
    ten: f64,
}

impl Trial {
    /// Give a point and a short scan equal votes, independent of their
    /// absolute costs. The baseline run supplies the unit for each.
    fn price(&self, baseline: &Self) -> f64 {
        self.space * (self.one / baseline.one + self.ten / baseline.ten) / 2.0
    }
}

impl Examples {
    fn choose(
        mut self,
        core: &Core,
        total: u64,
        target: usize,
        baseline: Option<Arc<SharedDictionary>>,
        current: Option<&Arc<SharedDictionary>>,
        ordinary: f64,
    ) -> Option<Arc<SharedDictionary>> {
        let old = current.filter(|d| d.words.is_some());
        if self.held.is_empty() || self.train.is_empty() {
            return old.cloned().or(baseline);
        }
        let data = &self.data;
        self.held.sort_unstable_by_key(|r| r.row(data).0);
        self.held.dedup_by_key(|r| r.row(data).0);
        let candidate =
            self.candidate(core, target, old.and_then(|d| d.words.as_deref()), ordinary);
        // On a word-only refresh the incumbent supplies both read units.
        let refresh = baseline.as_ref().is_some_and(|d| d.words.is_some());
        if candidate.is_none() && (old.is_none() || refresh) {
            return baseline;
        }
        let base = self.trial(core, total, baseline.as_ref());
        let mut best = base.space;
        let mut choice = baseline;
        if let Some(d) = old
            && !refresh
        {
            let keep = self.trial(core, total, Some(d)).price(&base);
            if keep * (1.0 - ADOPTION_GAIN) <= best {
                best = keep;
                choice = Some(d.clone());
            }
        }
        if let Some(d) = candidate {
            let price = self.trial(core, total, Some(&d)).price(&base);
            // On first adoption neither candidate replaces a dictionary.
            let adopt = match current.and(choice.as_ref()) {
                None => price < best,
                Some(c) => replace_dictionary(c.words.as_deref(), d.words.as_deref(), best, price),
            };
            if adopt {
                return Some(d);
            }
        }
        choice
    }

    fn trial(&self, core: &Core, total: u64, dict: Option<&Arc<SharedDictionary>>) -> Trial {
        // Include ordinary column trials. Keep these builds out of store totals.
        let pool = crate::chunk::ChunkPool::with_slots(0, 1);
        let mut builder =
            crate::run::RunBuilder::in_pool(core.encoding, core.target_block_compressed, &pool);
        builder.set_dictionary(dict);
        builder.limit_filter_build_bytes(0);
        let mut packer = Packer::default();
        let mut render = Vec::with_capacity(self.held.len());
        for r in &self.held {
            let (k, v) = r.row(&self.data);
            let result = if let Some(words) = dict.and_then(|d| d.words.as_deref()) {
                packer.encode::<true>(words, k, v);
                // Both paths compare or reconstruct keys. Add one unit
                // per length, word or digit pair for the selected values.
                render.push(k.len() + 1 + packer.render);
                builder.add_encoded(k, Value::Bytes(&packer.out))
            } else {
                render.push(k.len());
                builder.add(k, Value::Bytes(v))
            };
            result.expect("bounded sorted sample");
        }
        let frames = builder.trial_frames();
        let run = builder.finish();
        let share = run.logical_len() as f64 / total.max(1) as f64;
        let space = run.stored_len() as f64 + dict.map_or(0, |d| d.stored_len()) as f64 * share;

        let median = |n: usize| {
            let mut work: Vec<_> = frames
                .windows(n)
                .zip(render.windows(n))
                .map(|(f, r)| f[n - 1].end - f[0].start + r.iter().sum::<usize>())
                .collect();
            let mid = work.len() / 2;
            *work.select_nth_unstable(mid).1 as f64
        };
        Trial {
            space,
            one: median(1),
            ten: median(frames.len().min(10)),
        }
    }

    fn candidate(
        &self,
        core: &Core,
        target: usize,
        base: Option<&Words>,
        ordinary: f64,
    ) -> Option<Arc<SharedDictionary>> {
        let rows = || self.train.iter().map(|r| r.row(&self.data));
        let mut packer = Packer::default();
        let mut budget = crate::run::SAMPLE_CHUNK;
        let pilot = Words::learn(rows().take_while(|(k, v)| {
            let left = budget;
            budget = budget.saturating_sub(k.len() + v.len() + size_of::<Example>());
            left != 0
        }))?;
        let mut bytes = 0;
        let mut packed = 0;
        for r in &self.held {
            let (k, v) = r.row(&self.data);
            bytes += k.len() + v.len();
            packed += k.len() + packer.pack(&pilot, k, v).len();
            // A single row can show that packing is possible. Compare
            // aggregate savings when there are columns to displace.
            if ordinary == 1.0 && packed < bytes {
                break;
            }
        }
        if packed as f64 >= bytes as f64 * ordinary {
            return None;
        }
        let words = Words::grow(base, rows())?;
        let mut train = Vec::new();
        let mut sizes = Vec::new();
        let mut raw = 0;
        for (k, v) in rows() {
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
        let fit =
            |size| SharedDictionary::train(&train, &sizes, size, core.chunks.ledger().clone());
        let mut dict = fit(target)?;
        // FastCover may exhaust a stretch of matches before filling its
        // buffer. Compare a smaller training against the same held values.
        if dict.bytes.len() < target && target > MIN_DICTIONARY {
            let smaller = (train.len() / crate::run::DICTIONARY_MULTIPLE).max(MIN_DICTIONARY);
            if smaller < target
                && let Some(retry) = fit(smaller)
            {
                let held: Vec<_> = self
                    .held
                    .iter()
                    .map(|r| {
                        let (k, v) = r.row(&self.data);
                        packer.pack(&words, k, v).to_vec()
                    })
                    .collect();
                let cost = |d| crate::run::dictionary_size(&held, Some(d), core.encoding);
                if cost(&retry) < cost(&dict) {
                    dict = retry;
                }
            }
        }
        Some(dict.with_words(words))
    }
}

#[cfg(test)]
#[path = "dictionaries_tests.rs"]
mod tests;
