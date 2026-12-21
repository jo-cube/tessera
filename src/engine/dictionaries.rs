//! Low-priority dictionary training over immutable keyspace runs.

use super::*;
use crate::run::{
    DictionaryBaseline, DictionaryContext, MAX_DICTIONARY, MAX_SAMPLE, MIN_DICTIONARY, MIN_STORED,
    SAMPLE_MULTIPLE, SharedDictionary,
};

pub(super) const WINDOW_MIN: u64 = 32 << 20;
const WINDOW_MULTIPLE: u64 = 128;
/// Encoded bytes between attempts, at least, per byte an attempt sampled.
/// Training costs more per byte than encoding, so this bounds the training
/// CPU of repeated attempts by a share of the encoding between them.
const SAMPLE_INTERVAL: u64 = 16;
/// Require savings beyond sample noise and the dictionary's amortized bytes.
const ADOPTION_GAIN: f64 = 0.03;
/// Retrain only after both absolute ratio and dictionary benefit deteriorate.
const DRIFT_LOSS: f64 = 0.20;
const GAIN_LOSS: f64 = 0.40;
/// Reserve a tenth of sampled blocks for comparison, never for training.
const HELD_OUT_EVERY: usize = 10;
/// The trainer's own peak beside its sample: FastCover's frequency tables and
/// the contexts that score candidates, about the same for any sample size.
const TRAINER_WORKSPACE: usize = 13 << 20;

/// Accumulated training and held-out chunks, avoiding a second copy of the
/// training corpus before calling Zstandard.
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

    pub(super) fn push(&mut self, chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        if self.count.is_multiple_of(HELD_OUT_EVERY) {
            self.held.push(chunk.to_vec());
        } else {
            self.sizes.push(chunk.len());
            self.train.extend_from_slice(chunk);
        }
        self.count += 1;
        self.bytes += chunk.len();
    }
}

/// A small first dictionary should not require rebuilding the entire
/// keyspace for training. Spend up to its stored size, with enough for
/// a minimum dictionary. At full size keep the normal training window.
fn waiting_sample(target: usize, stored: usize, raw: usize) -> usize {
    let budget = if target < MAX_DICTIONARY {
        stored.max(MIN_DICTIONARY * SAMPLE_MULTIPLE)
    } else {
        MAX_SAMPLE
    };
    (target * SAMPLE_MULTIPLE).min(budget).min(raw)
}

enum TrainingSource {
    Packed(Vec<Run<Vec<u8>>>),
    Waiting(Arc<catalog::Picture>),
}

/// A claimed attempt: one keyspace's runs to sample, owned so that a builder
/// thread can run it. Dropping it, run or not, releases its build admission.
pub(super) struct Training {
    context: Arc<DictionaryContext>,
    live: Arc<AtomicBool>,
    source: TrainingSource,
    target: usize,
    sample: usize,
    raw: u64,
    held: u64,
    waited: u64,
    _charge: resources::BuildCharge,
}

impl Core {
    /// Claims the next eligible keyspace's attempt for [`Self::train`]. The
    /// state lock protects only selection; sampling, training and the adoption
    /// comparisons all run outside it.
    ///
    /// An attempt's sample is sized so that it fits the pieces' share of the
    /// build workspace bound, which sits above the writer ceiling; the
    /// smallest sample is taken even when it does not fit. Like any build, it
    /// starts only while it fits under the memory limit beside everything
    /// charged, or while nothing else builds.
    pub(super) fn claim_training(&self) -> Option<Training> {
        if self.encoding.codec != crate::run::Codec::Zstd {
            return None;
        }
        let min_sample = MIN_DICTIONARY * SAMPLE_MULTIPLE;
        let cap = self.resources.piece_bound();
        let shared = self.read_shared();
        for space in shared.keyspaces.values() {
            if space.run_bytes < MIN_STORED {
                continue;
            }
            let target = (space.run_bytes / crate::run::DICTIONARY_MULTIPLE)
                .clamp(MIN_DICTIONARY, MAX_DICTIONARY);
            let desired = (target * SAMPLE_MULTIPLE).min(MAX_SAMPLE);
            // The sample and its training copy, the trainer's own peak, and
            // one decoded block.
            let largest = physical_runs(&space.runs)
                .map(|r| r.largest_block)
                .max()
                .unwrap_or(0);
            let fixed = largest.saturating_add(TRAINER_WORKSPACE);
            let sample = desired.min((cap.saturating_sub(fixed) / 2).max(min_sample));
            let allowance = sample.saturating_mul(2).saturating_add(fixed);
            let context = &space.dictionaries;
            let observed = context.observation();
            let mut state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
            #[cfg(test)]
            let window_min = self.dictionary_window_min.load(Ordering::Relaxed);
            #[cfg(not(test))]
            let window_min = WINDOW_MIN;
            let window = window_min.max(WINDOW_MULTIPLE * target as u64);
            let (encoded, due) = match state.last_attempt {
                Some(last) => {
                    let encoded = observed.raw.saturating_sub(last);
                    if encoded < window {
                        continue;
                    }
                    (encoded, encoded >= state.interval)
                }
                None => (observed.raw, true),
            };
            let raw = observed.raw.saturating_sub(state.previous.raw);
            let stored = observed.stored.saturating_sub(state.previous.stored);
            let probe = observed.probe.saturating_sub(state.previous.probe);
            let current = observed
                .probe_current
                .saturating_sub(state.previous.probe_current);
            let ratio = stored as f64 / raw.max(1) as f64;
            let gain = 1.0 - current as f64 / probe.max(1) as f64;
            let drift = raw >= window
                && probe != 0
                && state.baseline.is_some_and(|base| {
                    ratio > base.ratio * (1.0 + DRIFT_LOSS) && gain < base.gain * (1.0 - GAIN_LOSS)
                });
            let changed = state.active.is_none()
                && raw >= window
                && state.baseline.is_some_and(|base| {
                    ratio > base.ratio * (1.0 + DRIFT_LOSS)
                        || ratio < base.ratio * (1.0 - DRIFT_LOSS)
                });
            if !due && !drift && !changed {
                if raw >= window {
                    state
                        .baseline
                        .get_or_insert(DictionaryBaseline { ratio, gain });
                    state.previous = observed;
                }
                continue;
            }
            let charge = self
                .resources
                .try_admit_build(crate::ledger::BuildClass::Training, allowance)?;
            if raw >= window {
                state
                    .baseline
                    .get_or_insert(DictionaryBaseline { ratio, gain });
            }
            // Keep the baseline at claim time so encodes completed during
            // training count toward the next observation and retry window.
            state.last_attempt = Some(observed.raw);
            state.previous = observed;
            let mut runs: Vec<_> = physical_runs(&space.runs).cloned().collect();
            let held = runs.iter().map(|r| r.run.raw_block_bytes()).sum();
            if drift || changed {
                // New traffic triggered this attempt. Old schemas remain in
                // their immutable runs; they must not swamp its sample.
                let mut first = runs.len();
                let mut recent = 0;
                while first != 0 && recent < window {
                    first -= 1;
                    recent = recent.saturating_add(runs[first].run.raw_block_bytes());
                }
                runs.drain(..first);
            }
            let raw = runs.iter().map(|r| r.run.raw_block_bytes()).sum();
            return Some(Training {
                context: context.clone(),
                live: space.live.clone(),
                source: TrainingSource::Packed(runs.into_iter().map(|r| r.run.clone()).collect()),
                target,
                sample,
                raw,
                held,
                waited: encoded,
                _charge: charge,
            });
        }
        None
    }

    /// Claims a dictionary training attempt for one keyspace in the wave pool.
    /// Uses packed blocks once enough packed bytes exist (including drift and
    /// interval retraining); before any packed stripe reaches the floor, tries
    /// once by encoding sampled waiting rows into settled block layout.
    pub(super) fn claim_training_for_waves(
        &self,
        picture: &Arc<catalog::Picture>,
        context: &Arc<DictionaryContext>,
        live: &Arc<AtomicBool>,
    ) -> Option<Training> {
        if self.encoding.codec != crate::run::Codec::Zstd || !live.load(Ordering::Acquire) {
            return None;
        }
        let min_sample = MIN_DICTIONARY * SAMPLE_MULTIPLE;
        let cap = self.memory_limit.map_or_else(
            || self.resources.piece_bound(),
            |limit| {
                let usable = limit - self.chunks.accounting().2;
                // Training competes with working memory only while it
                // runs. Use spare writer room before the store fills.
                usable
                    .saturating_sub(self.chunks.ledger().totals().used())
                    .saturating_sub((limit / 8).min(64 << 20))
            },
        );
        let mut runs = picture.packed_runs();
        let packed_stored: usize = runs.iter().map(Run::stored_len).sum();
        if packed_stored >= MIN_STORED {
            let target = (packed_stored / crate::run::DICTIONARY_MULTIPLE)
                .clamp(MIN_DICTIONARY, MAX_DICTIONARY);
            let desired = (target * SAMPLE_MULTIPLE).min(MAX_SAMPLE);
            let largest = runs.iter().map(Run::largest_block).max().unwrap_or(0);
            let fixed = largest.saturating_add(TRAINER_WORKSPACE);
            let sample = desired.min((cap.saturating_sub(fixed) / 2).max(min_sample));
            let allowance = sample.saturating_mul(2).saturating_add(fixed);
            if self.memory_limit.is_some() && allowance > cap {
                return None;
            }
            let observed = context.observation();
            let mut state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
            #[cfg(test)]
            let window_min = self.dictionary_window_min.load(Ordering::Relaxed);
            #[cfg(not(test))]
            let window_min = WINDOW_MIN;
            let window = window_min.max(WINDOW_MULTIPLE * target as u64);
            let (encoded, due) = match state.last_attempt {
                Some(last) => {
                    let encoded = observed.raw.saturating_sub(last);
                    if encoded < window {
                        return None;
                    }
                    (encoded, encoded >= state.interval)
                }
                None => (observed.raw, true),
            };
            let raw = observed.raw.saturating_sub(state.previous.raw);
            let stored = observed.stored.saturating_sub(state.previous.stored);
            let probe = observed.probe.saturating_sub(state.previous.probe);
            let current = observed
                .probe_current
                .saturating_sub(state.previous.probe_current);
            let ratio = stored as f64 / raw.max(1) as f64;
            let gain = 1.0 - current as f64 / probe.max(1) as f64;
            let drift = raw >= window
                && probe != 0
                && state.baseline.is_some_and(|base| {
                    ratio > base.ratio * (1.0 + DRIFT_LOSS) && gain < base.gain * (1.0 - GAIN_LOSS)
                });
            let changed = state.active.is_none()
                && raw >= window
                && state.baseline.is_some_and(|base| {
                    ratio > base.ratio * (1.0 + DRIFT_LOSS)
                        || ratio < base.ratio * (1.0 - DRIFT_LOSS)
                });
            if !due && !drift && !changed {
                if raw >= window {
                    state
                        .baseline
                        .get_or_insert(DictionaryBaseline { ratio, gain });
                    state.previous = observed;
                }
                return None;
            }
            let charge = self
                .resources
                .try_admit_build(crate::ledger::BuildClass::Training, allowance)?;
            if raw >= window {
                state
                    .baseline
                    .get_or_insert(DictionaryBaseline { ratio, gain });
            }
            state.last_attempt = Some(observed.raw);
            state.previous = observed;
            drop(state);
            let held = runs.iter().map(Run::raw_block_bytes).sum();
            if drift || changed {
                let mut first = runs.len();
                let mut recent = 0;
                while first != 0 && recent < window {
                    first -= 1;
                    recent = recent.saturating_add(runs[first].raw_block_bytes());
                }
                runs.drain(..first);
            }
            let raw = runs.iter().map(Run::raw_block_bytes).sum();
            return Some(Training {
                context: context.clone(),
                live: live.clone(),
                source: TrainingSource::Packed(runs),
                target,
                sample,
                raw,
                held,
                waited: encoded,
                _charge: charge,
            });
        }
        let (waiting_stored, waiting_raw) = picture.waiting_training_stats();
        if waiting_stored < MIN_STORED {
            return None;
        }
        // Short rotations can present a small fraction of a representative
        // sample. Price the first dictionary from raw bytes in that case.
        let basis = if self.memory_limit.is_some() {
            if waiting_raw < (MAX_DICTIONARY * crate::run::DICTIONARY_MULTIPLE) as u64 {
                return None;
            }
            waiting_raw as usize
        } else {
            waiting_stored
        };
        let target =
            (basis / crate::run::DICTIONARY_MULTIPLE).clamp(MIN_DICTIONARY, MAX_DICTIONARY);
        let desired = waiting_sample(target, waiting_stored, waiting_raw as usize);
        let fixed = crate::run::SAMPLE_CHUNK.saturating_add(TRAINER_WORKSPACE);
        let sample = desired.min((cap.saturating_sub(fixed) / 2).max(min_sample));
        let allowance = sample.saturating_mul(2).saturating_add(fixed);
        if self.memory_limit.is_some() && allowance > cap {
            return None;
        }
        let observed = context.observation();
        let mut state = context.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.last_attempt.is_some() {
            return None;
        }
        let charge = self
            .resources
            .try_admit_build(crate::ledger::BuildClass::Training, allowance)?;
        state.last_attempt = Some(observed.raw);
        state.previous = observed;
        drop(state);
        Some(Training {
            context: context.clone(),
            live: live.clone(),
            source: TrainingSource::Waiting(picture.clone()),
            target,
            sample,
            raw: waiting_raw,
            held: waiting_raw,
            waited: waiting_raw,
            _charge: charge,
        })
    }

    /// Claims and trains one keyspace here, returning whether one was eligible.
    #[cfg(test)]
    pub(super) fn train_dictionary(&self) -> Result<bool, CompactionError> {
        let Some(job) = self.claim_training() else {
            return Ok(false);
        };
        self.train(job).map(|()| true)
    }

    /// Samples, trains and compares outside every engine lock, then adopts
    /// the candidate or none under the catalog lock if it saves enough.
    pub(super) fn train(&self, job: Training) -> Result<(), CompactionError> {
        self.train_changed(job).map(|_| ())
    }

    /// Like [`Self::train`], returning whether the active dictionary changed.
    pub(super) fn train_changed(&self, job: Training) -> Result<bool, CompactionError> {
        #[cfg(test)]
        {
            let hook = self.before_dictionary.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
        let limit = job.sample;
        let mut sample = Sample::with_capacity(limit);
        match &job.source {
            TrainingSource::Packed(runs) => {
                let count: usize = runs.iter().map(|r| r.view().block_count()).sum();
                if count == 0 {
                    return Ok(false);
                }
                let weight: u64 = runs.iter().map(Run::sample_weight).sum();
                let samples = (limit as u128 * count as u128)
                    .div_ceil(weight.max(1) as u128)
                    .clamp(1, count as u128) as usize;
                let slices_per_block = if weight < limit as u64 {
                    (limit as u128).div_ceil(weight.max(1) as u128) as usize
                } else {
                    1
                };
                let mut selected = 0;
                let mut base = 0;
                let mut workspace = crate::run::ReadWorkspace::new();
                for run in runs.iter().rev() {
                    let blocks_in_run = run.view().block_count();
                    while selected < samples {
                        let ordinal = if samples == 1 {
                            count / 2
                        } else {
                            (selected as u128 * (count - 1) as u128 / (samples - 1) as u128)
                                as usize
                        };
                        if ordinal >= base + blocks_in_run {
                            break;
                        }
                        let block = run
                            .sample_block(ordinal - base, &mut workspace)
                            .map_err(|e| CompactionError::Read(e.into()))?;
                        let available = (block.len() / crate::run::SAMPLE_CHUNK).max(1);
                        let chunks = slices_per_block.min(available);
                        for chunk in 0..chunks {
                            let take = block
                                .len()
                                .min(crate::run::SAMPLE_CHUNK)
                                .min(limit - sample.bytes());
                            if take == 0 {
                                break;
                            }
                            // Spread bounded chunks across large blocks and oversized
                            // records; their common vocabulary need not be a prefix.
                            let offset = if chunks == 1 {
                                ordinal.saturating_mul(crate::run::SAMPLE_CHUNK)
                                    % (block.len() - take + 1)
                            } else {
                                chunk * (block.len() - take) / (chunks - 1)
                            };
                            sample.push(&block[offset..offset + take]);
                            if sample.bytes() == limit {
                                break;
                            }
                        }
                        selected += 1;
                        if sample.bytes() == limit {
                            break;
                        }
                    }
                    if sample.bytes() == limit || selected == samples {
                        break;
                    }
                    base += blocks_in_run;
                }
            }
            TrainingSource::Waiting(picture) => {
                picture
                    .sample_waiting_blocks(
                        limit,
                        self.target_block_compressed,
                        self.encoding,
                        &mut sample,
                    )
                    .map_err(|e| CompactionError::Read(e.into()))?;
            }
        }
        self.adopt(&job, sample)
    }

    fn adopt(&self, job: &Training, sample: Sample) -> Result<bool, CompactionError> {
        let Sample {
            train,
            sizes,
            held,
            bytes,
            ..
        } = sample;
        if sizes.is_empty() || held.is_empty() || !job.live.load(Ordering::Acquire) {
            return Ok(false);
        }
        // Keep the normal observation window and drift tracking even
        // when none of the training windows compressed.
        let skip = self.waves.is_some()
            && job.context.active().is_none()
            && crate::run::incompressible_sample(&train, &sizes, self.encoding);
        let mut candidate = if skip {
            None
        } else {
            SharedDictionary::train(&train, &sizes, job.target, Arc::clone(self.chunks.ledger()))
        };
        drop(train);
        drop(sizes);
        let active = job.context.active();
        let none = evaluate(&held, None, self.encoding);
        let old = active
            .as_ref()
            .map_or(none, |d| evaluate(&held, Some(d.clone()), self.encoding));
        let raw: usize = held.iter().map(Vec::len).sum();
        let new = candidate.as_ref().map(|d| {
            evaluate(&held, Some(d.clone()), self.encoding)
                + d.bytes.len() as f64 * raw as f64 / job.raw.max(raw as u64) as f64
        });
        if self.waves.is_some()
            && let Some(dict) = candidate.as_mut().and_then(Arc::get_mut)
        {
            dict.prepare_waiting();
        }
        let _catalog = self.write_shared();
        let mut state = job
            .context
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if !job.live.load(Ordering::Acquire) {
            return Ok(false);
        }
        #[cfg(any(test, feature = "diagnostics"))]
        if !skip {
            self.resources
                .dictionary_trainings
                .fetch_add(1, Ordering::Relaxed);
        }
        let before_id = state.active.as_ref().map(|d| d.id);
        // A changed choice is reconsidered once as many bytes as the keyspace
        // held have been encoded again; a kept one, once twice as many bytes
        // as this attempt waited for. Either waits for many times the sample.
        let floor = SAMPLE_INTERVAL.saturating_mul(bytes as u64);
        state.interval = job.waited.saturating_mul(2).max(job.held).max(floor);
        if new.is_some_and(|new| {
            new < none * (1.0 - ADOPTION_GAIN) && new < old * (1.0 - ADOPTION_GAIN)
        }) {
            #[cfg(any(test, feature = "diagnostics"))]
            self.resources
                .dictionary_adoptions
                .fetch_add(1, Ordering::Relaxed);
            state.interval = job.held.max(floor);
            state.active = candidate;
            state.baseline = Some(DictionaryBaseline {
                ratio: new.unwrap() / raw.max(1) as f64,
                gain: 1.0 - new.unwrap() / none.max(1.0),
            });
        } else if none < old * (1.0 - ADOPTION_GAIN) {
            state.interval = job.held.max(floor);
            state.active = None;
            state.baseline = Some(DictionaryBaseline {
                ratio: none / raw.max(1) as f64,
                gain: 0.0,
            });
        } else if state.active.is_none() {
            state.baseline = Some(DictionaryBaseline {
                ratio: none / raw.max(1) as f64,
                gain: 0.0,
            });
        }
        Ok(state.active.as_ref().map(|d| d.id) != before_id)
    }
}

fn evaluate(
    blocks: &[Vec<u8>],
    dictionary: Option<Arc<SharedDictionary>>,
    encoding: crate::run::Encoding,
) -> f64 {
    crate::run::dictionary_size(blocks, dictionary, encoding) as f64
}

#[cfg(test)]
#[path = "dictionaries_tests.rs"]
mod tests;
