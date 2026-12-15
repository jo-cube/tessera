//! Reservation-backed limits on unpublished output. Builders charge compressed
//! frames and conservative index/ownership metadata before copying them to runs.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[derive(Debug, Default)]
pub(crate) struct OutputCounters {
    current: AtomicUsize,
    peak: AtomicUsize,
}
impl OutputCounters {
    #[cfg(feature = "diagnostics")]
    pub(crate) fn snapshot(&self) -> (usize, usize) {
        (self.current.load(Relaxed), self.peak.load(Relaxed))
    }
}

#[derive(Debug)]
pub(crate) struct OutputBudget {
    counters: Arc<OutputCounters>,
    limit: usize,
    used: AtomicUsize,
    attempted: AtomicUsize,
}
impl OutputBudget {
    pub(crate) fn new(counters: &Arc<OutputCounters>, limit: usize) -> Arc<Self> {
        Arc::new(Self {
            counters: counters.clone(),
            limit,
            used: AtomicUsize::new(0),
            attempted: AtomicUsize::new(0),
        })
    }
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }
    pub(super) fn reserve(&self, bytes: usize) -> bool {
        // All parallel parts of one publication share this reservation.
        if let Err(used) = self.used.fetch_update(Relaxed, Relaxed, |used| {
            used.checked_add(bytes).filter(|&next| next <= self.limit)
        }) {
            self.attempted
                .fetch_max(used.saturating_add(bytes), Relaxed);
            return false;
        }
        let current = self
            .counters
            .current
            .fetch_add(bytes, Relaxed)
            .saturating_add(bytes);
        self.counters.peak.fetch_max(current, Relaxed);
        true
    }
    pub(crate) fn refused_bytes(&self) -> usize {
        self.attempted.load(Relaxed)
    }
}
impl Drop for OutputBudget {
    fn drop(&mut self) {
        self.counters
            .current
            .fetch_sub(self.used.load(Relaxed), Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::block::Value;
    use crate::run::{Codec, RunBuilder};

    #[test]
    fn bounded_builders_preserve_bytes_and_refuse_before_exceeding_output() {
        for codec in [Codec::None, Codec::Zstd] {
            let counters = Arc::new(OutputCounters::default());
            let budget = OutputBudget::new(&counters, 1 << 20);
            let mut plain = RunBuilder::new(codec);
            let mut bounded = RunBuilder::new(codec);
            plain.limit_filter_build_bytes(0);
            bounded.limit_filter_build_bytes(0);
            bounded.limit_output(budget.clone());
            for key in 0..1000u32 {
                plain
                    .add(&key.to_be_bytes(), 0, Value::Bytes(&[7; 128]))
                    .unwrap();
                bounded
                    .add(&key.to_be_bytes(), 0, Value::Bytes(&[7; 128]))
                    .unwrap();
            }
            let plain = plain.finish();
            let bounded = bounded.finish_checked().unwrap();
            assert_eq!(plain.as_bytes(), bounded.as_bytes());
            assert!(bounded.stored_len() + bounded.held_bytes() <= budget.used.load(Relaxed));
            assert!(counters.peak.load(Relaxed) <= budget.limit());
            drop(bounded);
            drop(budget);
            assert_eq!(counters.current.load(Relaxed), 0);
            let budget = OutputBudget::new(&counters, 256);
            let mut builder = RunBuilder::new(codec);
            builder.limit_filter_build_bytes(0);
            builder.limit_output(budget.clone());
            builder.add(b"key", 1, Value::Bytes(&[7; 8192])).unwrap();
            assert!(builder.finish_checked().is_err());
            assert!(budget.used.load(Relaxed) <= budget.limit());
            drop(budget);
            assert_eq!(counters.current.load(Relaxed), 0);
        }
    }

    #[test]
    fn output_budget_refusal_during_block_sealing_stops_cleanly() {
        let counters = Arc::new(OutputCounters::default());
        // Refuse while sealing the first few blocks.
        let budget = OutputBudget::new(&counters, 340);
        let mut builder = RunBuilder::with_target_block_compressed(Codec::Zstd, 512);
        builder.limit_filter_build_bytes(0);
        builder.limit_output(budget.clone());
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        let mut value = [0u8; 256];
        let mut refused_during_add = false;
        for key in 0..400u32 {
            for chunk in value.as_chunks_mut::<8>().0 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *chunk = state.to_le_bytes();
            }
            builder
                .add(&key.to_be_bytes(), 0, Value::Bytes(&value))
                .unwrap();
            if builder.output_refused() {
                refused_during_add = true;
                break;
            }
        }
        assert!(
            refused_during_add,
            "refusal must occur while adding records"
        );
        let open = builder.open_block_len();
        for key in 400..420u32 {
            builder
                .add(&key.to_be_bytes(), 0, Value::Bytes(&value))
                .unwrap();
        }
        assert_eq!(builder.open_block_len(), open, "appended after refusal");
        assert!(builder.finish_checked().is_err());
        assert!(budget.used.load(Relaxed) <= budget.limit());
        drop(budget);
        assert_eq!(counters.current.load(Relaxed), 0);
    }

    #[test]
    fn output_budget_refusal_mid_continuation_stops_cleanly() {
        let counters = Arc::new(OutputCounters::default());
        // Enough room for the sampled 64 KiB prefix (16 KiB dictionary +
        // prefix frames + index) plus a couple of continuation blocks, then
        // refuses mid-continuation.
        let budget = OutputBudget::new(&counters, 24 << 10);
        let mut builder = RunBuilder::new(Codec::Zstd);
        builder.limit_filter_build_bytes(0);
        builder.limit_output(budget.clone());
        let mut state = 0x517c_c1b7_2722_0a95u64;
        let mut refused_at = None;
        for key in 0..2_000u32 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let value = format!("prefix-shared-record-{:016x}-{}", state, "x".repeat(450));
            builder
                .add(&key.to_be_bytes(), 0, Value::Bytes(value.as_bytes()))
                .unwrap();
            if builder.output_refused() {
                refused_at = Some(key);
                break;
            }
        }
        let at = refused_at.expect("budget must refuse during continuation");
        // Prefix holds ~130 records (64 KiB raw); refusal must happen well
        // after cut_segment opened continuation.
        assert!(at > 150, "refused too early at record {at}");
        assert!(builder.finish_checked().is_err());
        assert!(budget.used.load(Relaxed) <= budget.limit());
        drop(budget);
        assert_eq!(counters.current.load(Relaxed), 0);
    }
}
