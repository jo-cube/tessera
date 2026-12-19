//! Chunk-backed storage with one contiguous region per frame.
//! Logical offsets map to shared allocations; exact tails avoid retaining
//! unused chunk capacity, while checkpoint writes stream the same run bytes.

use std::ops::Range;

use super::CorruptRun;
use super::reader::RunView;
use crate::chunk::{CHUNK_BYTES, Chunk, ChunkPool};
use crate::ledger::{Account, Charge};

/// Consecutive logical bytes within one allocation. Adjacent frames coalesce;
/// each frame is appended atomically, never split.
#[derive(Clone, Debug)]
pub(super) struct Piece {
    pub start: usize,
    pub allocation: usize,
    pub range: Range<usize>,
}

/// Gather builders publish work in batches. Pool slack pays for the
/// entire open chunk until its payload moves to the output charge.
#[derive(Debug)]
struct Batch {
    pool: ChunkPool,
    blocks: u64,
    raw: usize,
    stored: usize,
}
impl Drop for Batch {
    fn drop(&mut self) {
        self.pool
            .compressed_many(self.blocks, self.raw, self.stored);
    }
}

#[derive(Debug)]
pub(super) struct Packing {
    pool: ChunkPool,
    metadata: usize,
    batch: Option<Batch>,
    allocations: Vec<Chunk>,
    active: Option<(usize, usize)>,
    frames: Vec<Piece>,
    pub frames_len: usize,
    // Return the charge after the allocations have been released.
    output: Charge,
}

impl Packing {
    pub fn new(pool: &ChunkPool) -> Self {
        Self {
            pool: pool.clone(),
            output: pool.ledger().charge(Account::BuildOutput, 0),
            metadata: 0,
            batch: None,
            allocations: Vec::new(),
            active: None,
            frames: Vec::new(),
            frames_len: 0,
        }
    }

    pub fn batch_accounting(&mut self) {
        self.batch = Some(Batch {
            pool: self.pool.clone(),
            blocks: 0,
            raw: 0,
            stored: 0,
        });
    }

    fn append_parts(&mut self, parts: &[&[u8]]) {
        let total: usize = parts.iter().map(|part| part.len()).sum();
        if total == 0 {
            return;
        }
        let (allocation, range) = if total > CHUNK_BYTES {
            let at = self.allocations.len();
            self.allocations.push(Chunk::exact_parts(parts));
            (at, 0..total)
        } else {
            let (at, used) = match self.active {
                Some((at, used)) if used + total <= CHUNK_BYTES => (at, used),
                _ => {
                    if self.batch.is_some() {
                        if let Some((at, used)) = self.active {
                            self.allocations[at].set_used_in(&self.pool, used);
                        }
                        self.charge_output();
                    }
                    let at = self.allocations.len();
                    self.allocations.push(self.pool.take());
                    (at, 0)
                }
            };
            let range = used..used + total;
            let dst = self.allocations[at].bytes_mut();
            let mut cursor = used;
            for part in parts {
                dst[cursor..cursor + part.len()].copy_from_slice(part);
                cursor += part.len();
            }
            if self.batch.is_none() {
                self.allocations[at].set_used_in(&self.pool, range.end);
            }
            self.active = Some((at, range.end));
            (at, range)
        };
        let (pieces, len) = (&mut self.frames, &mut self.frames_len);
        if let Some(last) = pieces.last_mut()
            && last.allocation == allocation
            && last.range.end == range.start
        {
            last.range.end = range.end;
        } else {
            pieces.push(Piece {
                start: *len,
                allocation,
                range,
            });
        }
        *len += total;
        if self.batch.is_none() {
            self.charge_output();
        } else if total > CHUNK_BYTES {
            self.output.resize(self.output.bytes() + total);
        }
    }

    /// Metadata already allocated beside the frame payload. Scratch belongs
    /// to the build's separately admitted workspace.
    pub fn metadata(&mut self, bytes: usize) {
        self.metadata = bytes;
        if self.batch.is_none() {
            self.charge_output();
        }
    }

    fn charge_output(&mut self) {
        self.output.resize(
            self.frames_len
                + self.metadata
                + self.allocations.capacity() * size_of::<Chunk>()
                + self.frames.capacity() * size_of::<Piece>(),
        );
    }

    pub fn compressed(&mut self, raw: usize, stored: usize, compressed: bool) {
        if let Some(batch) = &mut self.batch {
            batch.blocks += 1;
            batch.stored += stored;
            if compressed {
                batch.raw += raw;
            }
        } else {
            self.pool.compressed(raw, stored, compressed);
        }
    }
    pub fn reused(&self, stored: usize) {
        self.pool.reused(stored);
    }
    pub fn frame(&mut self, bytes: &[u8]) {
        self.append_parts(&[bytes]);
    }
    pub fn frame_parts(&mut self, header: &[u8], payload: &[u8]) {
        self.append_parts(&[header, payload]);
    }
    pub fn finish(mut self, tail: Box<[u8]>) -> (Segmented, Charge) {
        // Finished runs never pin a mostly empty final pool chunk. Piece
        // offsets stay valid because only unused bytes after the tail go away.
        if let Some((at, used)) = self.active
            && used < CHUNK_BYTES
        {
            self.allocations[at] = Chunk::exact(&self.allocations[at].bytes()[..used]);
        }
        if let Some((at, CHUNK_BYTES)) = self.active
            && self.batch.is_some()
        {
            self.allocations[at].set_used_in(&self.pool, CHUNK_BYTES);
        }
        let data = Segmented {
            allocations: self.allocations.into_boxed_slice(),
            frames: self.frames.into_boxed_slice(),
            tail,
            frames_len: self.frames_len,
        };
        self.output.resize(
            data.frames_len
                + data.tail.len()
                + size_of_val(&*data.allocations)
                + size_of_val(&*data.frames),
        );
        (data, self.output)
    }
}

#[derive(Clone, Debug)]
pub(super) struct Segmented {
    pub allocations: Box<[Chunk]>,
    pub frames: Box<[Piece]>,
    /// Block table, keys and footer, in their file order.
    pub tail: Box<[u8]>,
    pub frames_len: usize,
}

impl Segmented {
    fn bytes(&self, piece: &Piece) -> &[u8] {
        &self.allocations[piece.allocation].bytes()[piece.range.clone()]
    }
}

/// Borrowed storage remains useful for validation and format tests; builders
/// and recovery fill chunks and retain only exact index/footer buffers beside them.
#[derive(Clone, Debug)]
pub(super) enum RunData<B> {
    #[cfg_attr(
        not(test),
        allow(dead_code, reason = "borrowed storage keeps format tests generic")
    )]
    Contiguous(B),
    Segmented(Segmented),
}
impl<B: AsRef<[u8]>> RunData<B> {
    pub fn key_data(&self) -> &[u8] {
        match self {
            Self::Contiguous(data) => data.as_ref(),
            Self::Segmented(data) => &data.tail,
        }
    }
    pub fn view(&self) -> Result<RunView<'_>, CorruptRun> {
        match self {
            Self::Contiguous(data) => RunView::open(data.as_ref()),
            Self::Segmented(data) => RunView::open_segmented(data),
        }
    }
    pub fn stored_len(&self) -> usize {
        match self {
            Self::Contiguous(data) => data.as_ref().len(),
            Self::Segmented(data) => data.frames_len + data.tail.len(),
        }
    }
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn chunk_capacity(&self) -> usize {
        match self {
            Self::Contiguous(bytes) => bytes.as_ref().len(),
            Self::Segmented(data) => data
                .allocations
                .iter()
                .map(|chunk| chunk.bytes().len())
                .sum(),
        }
    }
    /// Metadata beside serialized bytes. Pool capacity, including padding and
    /// the free reserve, is reported separately by the engine's pool counters.
    pub fn held_bytes(&self) -> usize {
        match self {
            Self::Contiguous(_) => 0,
            Self::Segmented(data) => size_of_val(&*data.allocations) + size_of_val(&*data.frames),
        }
    }
    /// File order: frames, then the index/footer.
    pub fn chunks(&self) -> impl Iterator<Item = &[u8]> {
        let count = match self {
            Self::Contiguous(_) => 1,
            Self::Segmented(data) => data.frames.len() + 1,
        };
        (0..count).map(move |at| match self {
            Self::Contiguous(data) => data.as_ref(),
            Self::Segmented(data) => {
                if at < data.frames.len() {
                    data.bytes(&data.frames[at])
                } else {
                    &data.tail
                }
            }
        })
    }
}

/// A logical region whose requested ranges must lie in a single chunk.
#[derive(Clone, Copy, Debug)]
pub(super) enum Region<'a> {
    Contiguous(&'a [u8]),
    Frames(&'a Segmented),
}
impl<'a> Region<'a> {
    pub fn len(self) -> usize {
        match self {
            Self::Contiguous(bytes) => bytes.len(),
            Self::Frames(data) => data.frames_len,
        }
    }
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }
    pub fn get(self, range: Range<usize>) -> Option<&'a [u8]> {
        match self {
            Self::Contiguous(bytes) => bytes.get(range),
            Self::Frames(data) => {
                let pieces = &data.frames;
                let at = pieces
                    .partition_point(|p| p.start <= range.start)
                    .checked_sub(1)?;
                let piece = &pieces[at];
                data.bytes(piece).get(
                    range.start.checked_sub(piece.start)?..range.end.checked_sub(piece.start)?,
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_partial_tail_before_an_oversized_frame_is_exact_and_cloneable() {
        let pool = ChunkPool::new(CHUNK_BYTES);
        let mut packing = Packing::new(&pool);
        packing.frame(&[7; 13]);
        packing.frame(&vec![9; CHUNK_BYTES + 1]);
        let (data, _charge) = packing.finish(Box::new([]));
        assert_eq!(data.allocations[0].bytes(), &[7; 13]);
        assert_eq!(data.allocations[1].bytes().len(), CHUNK_BYTES + 1);
        assert_eq!(pool.stats(), (CHUNK_BYTES, 0, CHUNK_BYTES));
        let copy = data.clone();
        drop(data);
        assert_eq!(Region::Frames(&copy).get(0..13).unwrap(), &[7; 13]);
        assert_eq!(pool.stats(), (CHUNK_BYTES, 0, CHUNK_BYTES));
    }

    #[test]
    fn packing_shares_chunks_but_never_splits_a_frame() {
        let pool = ChunkPool::new(CHUNK_BYTES);
        let mut packing = Packing::new(&pool);
        packing.frame(&vec![1; CHUNK_BYTES - 16]);
        packing.frame(&[3; 16]);
        packing.frame(&[4; 32]);
        packing.frame(&[5; 64]);
        let (data, _charge) = packing.finish(Box::new([]));
        assert_eq!(data.allocations.len(), 2);
        assert_eq!(data.allocations[0].bytes().len(), CHUNK_BYTES);
        assert_eq!(data.allocations[1].bytes().len(), 96);
        assert_eq!(data.frames[0].allocation, 0);
        assert_eq!(data.frames[1].allocation, 1);
        assert_eq!(
            Region::Frames(&data)
                .get(CHUNK_BYTES - 16..CHUNK_BYTES)
                .unwrap(),
            &[3; 16]
        );
        assert!(
            Region::Frames(&data)
                .get(CHUNK_BYTES - 1..CHUNK_BYTES + 1)
                .is_none()
        );
        drop(data);
        assert_eq!(pool.stats(), (CHUNK_BYTES, 0, CHUNK_BYTES));
    }
}
