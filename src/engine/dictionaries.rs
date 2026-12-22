//! Chooses the dictionary that a keyspace's files share.
//!
//! A training samples all that the keyspace holds, packed or waiting, and
//! lets blocks it keeps back decide between a new dictionary,
//! the current one and none. The next is due once as much has arrived as the
//! sample stood for, or when writes pause after the keyspace has grown. So
//! the choice always rests on most of the data, at a cost that falls with
//! every byte written.

use super::*;
use crate::run::{
    DictionaryContext, MAX_DICTIONARY, MIN_DICTIONARY, MIN_STORED, SharedDictionary, Trained,
};

/// One byte in this many is sampled, from `MIN_SAMPLE` to `MAX_SAMPLE` in all.
const SAMPLED_SHARE: u64 = 16;
const MIN_SAMPLE: usize = 64 * MIN_DICTIONARY;
// One FastCover search per sample. Leave room for the held-out blocks
// and many more training bytes than can fit in the dictionary.
const MAX_SAMPLE: usize = 64 * MAX_DICTIONARY;
/// FastCover's frequency tables, contexts and output buffer.
const TRAINER_WORKSPACE: usize = 16 << 20;
/// Space for the candidate and its prepared tables, charged separately.
const CANDIDATE_ROOM: usize = 4 << 20;
/// A change of dictionary rewrites the keyspace, so a smaller saving is left.
/// A dictionary from the first training can stay for good, at this loss.
const ADOPTION_GAIN: f64 = 0.02;
/// Reserve a tenth of sampled blocks for comparison, never for training.
const HELD_OUT_EVERY: usize = 10;
/// The codec cuts longer input into parts of this length.
const MAX_HELD_OUT: usize = 128 << 10;

/// Chunks to train on, contiguous, and blocks held out.
pub(super) struct Sample {
    train: Vec<u8>,
    sizes: Vec<usize>,
    held: Vec<Vec<u8>>,
    count: usize,
    bytes: usize,
}

impl Sample {
    pub(super) fn with_capacity(limit: usize) -> Self {
        Self {
            train: Vec::with_capacity(limit),
            sizes: Vec::new(),
            held: Vec::new(),
            count: 0,
            bytes: 0,
        }
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Adds `chunk` of `block` for training, or holds the block out. A block
    /// is compared whole, since a dictionary helps with its beginning most.
    pub(super) fn push(&mut self, block: &[u8], chunk: std::ops::Range<usize>) {
        if chunk.is_empty() {
            return;
        }
        self.bytes += if self.count.is_multiple_of(HELD_OUT_EVERY) {
            let block = &block[..block.len().min(MAX_HELD_OUT)];
            self.held.push(block.to_vec());
            block.len()
        } else {
            self.sizes.push(chunk.len());
            self.train.extend_from_slice(&block[chunk.clone()]);
            chunk.len()
        };
        self.count += 1;
    }
}

fn sample_len(held: u64) -> usize {
    ((held / SAMPLED_SHARE) as usize)
        .clamp(MIN_SAMPLE, MAX_SAMPLE)
        .min(held as usize)
}

/// What a keyspace holds if its dictionary should be judged again, `still`
/// being whether its writers have paused.
pub(super) fn due(
    context: &DictionaryContext,
    picture: &catalog::Picture,
    still: bool,
) -> Option<catalog::Holding> {
    let state = || context.state.lock().unwrap_or_else(PoisonError::into_inner);
    let trained = state().trained;
    let arrived = context.arrived();
    let full = trained.is_none_or(|last| arrived >= last.due);
    if !full && !still {
        return None;
    }
    let holding = picture.holding();
    let mut state = state();
    if state.active.is_none() && holding.stored < MIN_STORED {
        return None;
    }
    let Some(last) = trained else {
        // A recovered dictionary stands for what was recovered with it.
        if state.active.is_some() {
            state.trained = Some(trained_on(holding.raw(), arrived));
            return None;
        }
        return Some(holding);
    };
    (full || holding.raw() >= last.held + last.held / 4).then_some(holding)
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
    /// Target size of the candidate dictionary.
    target: usize,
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
    ) -> Option<Training> {
        if self.encoding.codec != crate::run::Codec::Zstd || !live.load(Ordering::Acquire) {
            return None;
        }
        let holding = due(&context, &picture, still)?;
        let cap = self.memory_limit.map_or_else(
            || self.chunks.ledger().training_cap(),
            |limit| {
                let usable = limit - self.chunks.accounting().2;
                // Training competes with working memory only while it
                // runs. Use spare writer room before the store fills.
                usable
                    .saturating_sub(self.chunks.ledger().totals().used())
                    .saturating_sub((limit / 8).min(64 << 20))
            },
        );
        let fixed = holding.largest_block.saturating_add(TRAINER_WORKSPACE);
        let desired = sample_len(holding.raw());
        // The training buffer reserves its full capacity. Held-out blocks
        // and chunk lengths live beside it until scoring is complete.
        let available = cap.saturating_sub(fixed).saturating_sub(CANDIDATE_ROOM);
        let sample = desired.min(available / 2);
        if self.memory_limit.is_some() && sample < desired.min(MIN_SAMPLE) {
            return None;
        }
        let sample = sample.max(desired.min(MIN_SAMPLE));
        let charge = self.chunks.ledger().charge(
            crate::ledger::Account::BuildWorkspace,
            (2 * sample).saturating_add(fixed),
        );
        let arrived = context.arrived();
        let previous = context
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .trained
            .replace(trained_on(holding.raw(), arrived));
        Some(Training {
            arrived,
            previous,
            target: (holding.stored / crate::run::DICTIONARY_MULTIPLE)
                .min(sample / 8)
                .clamp(MIN_DICTIONARY, MAX_DICTIONARY),
            context,
            live,
            picture,
            holding,
            sample,
            _charge: charge,
        })
    }

    /// Samples, trains and compares outside every engine lock, then adopts
    /// the best choice under the catalog lock. Returns whether it changed.
    /// A training that is superseded leaves everything as it was.
    pub(super) fn train(&self, job: Training) -> Result<bool, CompactionError> {
        #[cfg(test)]
        {
            let hook = self.before_dictionary.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let Training {
            context,
            live,
            picture,
            holding,
            arrived,
            previous,
            sample: limit,
            target,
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
        let mut sample = Sample::with_capacity(limit);
        let packed = u128::from(holding.packed) * limit as u128 / u128::from(holding.raw().max(1));
        picture
            .sample_packed_blocks(packed as usize, &mut sample)
            .and_then(|()| {
                picture
                    .sample_waiting_blocks(
                        limit,
                        self.target_block_compressed,
                        self.encoding,
                        &mut sample,
                    )
                    .map_err(Into::into)
            })
            .map_err(CompactionError::Read)?;
        // Training outlasts many merges. Let go of what they replace.
        drop(picture);
        let Sample {
            train, sizes, held, ..
        } = sample;
        if sizes.is_empty() || held.is_empty() || !live.load(Ordering::Acquire) {
            return Ok(false);
        }
        let raw: usize = held.iter().map(Vec::len).sum();
        let part = raw as f64 / holding.raw().max(raw as u64) as f64;
        // The held-out blocks bear their part of what the dictionary takes up,
        // several times its length, so that a small keyspace has a small one.
        let cost = |dictionary: Option<&Arc<SharedDictionary>>| {
            let own = dictionary.map_or(0, |d| d.memory());
            crate::run::dictionary_size(&held, dictionary, self.encoding) as f64 + own as f64 * part
        };
        if superseded() {
            return Ok(false);
        }
        let candidate =
            SharedDictionary::train(&train, &sizes, target, Arc::clone(self.chunks.ledger()));
        drop(train);
        drop(sizes);
        if superseded() {
            return Ok(false);
        }
        let none = cost(None);
        let current = context.active().map_or(none, |d| cost(Some(&d)));
        let better = |new: f64, old: f64| new < old * (1.0 - ADOPTION_GAIN);
        let choice =
            if let Some(new) = candidate.filter(|d| better(cost(Some(d)), current.min(none))) {
                Some(Some(new))
            } else {
                better(none, current).then_some(None)
            };
        let _catalog = self.write_shared();
        if superseded() || !live.load(Ordering::Acquire) {
            return Ok(false);
        }
        #[cfg(any(test, feature = "diagnostics"))]
        self.resources
            .dictionary_trainings
            .fetch_add(1, Ordering::Relaxed);
        let Some(active) = choice else {
            return Ok(false);
        };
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

#[cfg(test)]
#[path = "dictionaries_tests.rs"]
mod tests;
