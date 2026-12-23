//! Per-thread observers, storage counts and samples.

use super::*;

/// One block decoded by a reader lookup, multi-get or scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockDecode {
    /// Physical storage identity of the run holding the block.
    pub run_id: usize,
    /// Zero-based block index within the run.
    pub block: usize,
    /// Decoded raw block length in bytes.
    pub decoded_bytes: usize,
    /// Whether the frame was compressed (and CRC-checked on decode).
    pub compressed: bool,
}

/// One point-lookup block probe, including probes served by the local memo.
#[derive(Clone, Copy, Debug)]
pub struct LookupBlock {
    /// Immutable backing identity, shared by bounded aliases and never reused.
    pub cache_id: u64,
    /// Zero-based physical block index.
    pub block: usize,
    /// Raw frame length.
    pub decoded_bytes: usize,
    /// Whether this frame needs decompression.
    pub compressed: bool,
    /// The lookup buffer selected by latest-version resolution.
    pub buffer: usize,
    /// Whether this probe reused the buffer without loading the frame.
    pub memo_hit: bool,
}

type LookupSink = Box<dyn FnMut(LookupBlock)>;

thread_local! {
    pub(super) static LOOKUP_SINK: std::cell::RefCell<Option<LookupSink>> =
        std::cell::RefCell::new(None);
}

/// Delivers every point block probe on this thread, restoring any outer observer.
pub fn with_lookup_observer<R>(sink: LookupSink, f: impl FnOnce() -> R) -> R {
    struct Restore(Option<LookupSink>);
    impl Drop for Restore {
        fn drop(&mut self) {
            LOOKUP_SINK.with(|s| *s.borrow_mut() = self.0.take());
        }
    }
    let _restore = Restore(LOOKUP_SINK.with(|s| s.borrow_mut().replace(sink)));
    f()
}

pub(super) mod observer {
    use super::BlockDecode;
    use std::cell::{Cell, RefCell};

    type Sink = Box<dyn FnMut(BlockDecode)>;

    thread_local! {
        static ACTIVE: Cell<bool> = const { Cell::new(false) };
        static SINK: RefCell<Option<Sink>> = RefCell::new(None);
    }

    struct Guard {
        previous: Option<Sink>,
        was_active: bool,
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            SINK.with(|slot| *slot.borrow_mut() = self.previous.take());
            ACTIVE.with(|flag| flag.set(self.was_active));
        }
    }

    /// Runs `f` on the current thread while delivering each decoded block's
    /// identity and size to `observer`.
    pub fn with_block_observer<R>(observer: Sink, f: impl FnOnce() -> R) -> R {
        let was_active = ACTIVE.with(|flag| flag.replace(true));
        let previous = SINK.with(|slot| slot.borrow_mut().replace(observer));
        let _guard = Guard {
            previous,
            was_active,
        };
        f()
    }

    #[inline]
    pub(in crate::run::reader) fn record(
        run_id: usize,
        block: usize,
        decoded_bytes: usize,
        compressed: bool,
    ) {
        if ACTIVE.with(Cell::get) {
            SINK.with(|slot| {
                if let Some(sink) = slot.borrow_mut().as_mut() {
                    sink(BlockDecode {
                        run_id,
                        block,
                        decoded_bytes,
                        compressed,
                    });
                }
            });
        }
    }
}

pub use observer::with_block_observer;

/// One stored segment, for offline recompression.
#[derive(Clone, Debug)]
pub struct SegmentSample {
    /// The shared dictionary bytes, empty if the run uses no dictionary.
    pub dictionary: Vec<u8>,
    /// Raw length predicted from the first stored block at the default target.
    pub hint: usize,
    /// Decoded blocks, in order.
    pub blocks: Vec<Vec<u8>>,
    /// Magicless Zstandard frames in the same order as the decoded blocks,
    /// with the headers their stored payloads imply.
    pub frames: Vec<Vec<u8>>,
    /// Dictionary-free payload of the first block, with implied headers stripped.
    pub probe: Vec<u8>,
}

/// Observed first-block ratio and an independent dictionary-free comparison.
fn segment_observation(blocks: &[Vec<u8>], frames: &[Vec<u8>]) -> (usize, Vec<u8>) {
    let raw = &blocks[0];
    let hint = crate::run::TARGET_BLOCK_COMPRESSED.saturating_mul(raw.len())
        / (frames[0].len() + frame::HEADER_LEN);
    let mut encoder = crate::run::codec::Compressor::new(Codec::Zstd);
    encoder.begin_segment(raw.len());
    let mut comparison = Vec::new();
    encoder.compress(raw, &mut comparison);
    (hint.clamp(1, crate::run::RAW_BLOCK_CAP), comparison)
}

/// Stored bytes of one run by component, and its raw block bytes.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RunMemory {
    pub records: usize,
    pub raw: usize,
    pub frames: usize,
    pub dictionaries: usize,
    pub segment_table: usize,
    pub index: usize,
    pub filters: usize,
    pub prefix_filters: usize,
    pub footer: usize,
    pub physical: usize,
}

impl<B: AsRef<[u8]>> Run<B> {
    /// Raw bytes of every stored block, from frame headers.
    pub(crate) fn raw_len(&self) -> usize {
        let view = self.view();
        (0..view.block_count())
            .map(|block| view.frame(block).expect(VALIDATED).decoded_len)
            .sum()
    }
    /// Raw blocks, dictionary and estimated block-size hint for each
    /// Zstandard run that `keep` accepts.
    pub(crate) fn segment_samples(
        &self,
        keep: &mut dyn FnMut() -> bool,
        out: &mut Vec<SegmentSample>,
    ) {
        let view = self.view();
        let mut workspace = ReadWorkspace::new();
        let mut block = 0;
        while block < view.block_count() {
            let first = view.frame(block).expect(VALIDATED);
            let mut end = block + 1;
            while end < view.block_count() {
                end += 1;
            }
            if first.codec == Codec::Zstd && keep() {
                let mut blocks = Vec::with_capacity(end - block);
                let mut frames = Vec::with_capacity(end - block);
                for at in block..end {
                    let frame = view.frame(at).expect(VALIDATED);
                    blocks.push(workspace.load(&frame).expect(VALIDATED).to_vec());
                    let mut rebuilt = Vec::new();
                    crate::run::codec::rebuild_frame(
                        frame.layout,
                        frame.decoded_len,
                        frame.stored,
                        &mut rebuilt,
                    )
                    .expect(VALIDATED);
                    frames.push(rebuilt);
                }
                let (hint, probe) = segment_observation(&blocks, &frames);
                out.push(SegmentSample {
                    dictionary: first.dictionary.map_or_else(Vec::new, |d| d.bytes.to_vec()),
                    hint,
                    blocks,
                    frames,
                    probe,
                });
            }
            block = end;
        }
    }
    pub(crate) fn memory(&self) -> RunMemory {
        let view = self.view();
        RunMemory {
            records: view.len(),
            raw: self.raw_len(),
            frames: view.frame_bytes(),
            dictionaries: 0,
            segment_table: 0,
            index: self.index_bytes(),
            filters: self.filter_bytes(),
            prefix_filters: self.prefix_filter_bytes(),
            footer: FOOTER_LEN,
            physical: self.backing.data.held_bytes()
                + size_of_val(&self.backing.sample_weight)
                + size_of_val(&self.backing.raw_block_bytes)
                + size_of_val(&self.backing.cache_id),
        }
    }
}
