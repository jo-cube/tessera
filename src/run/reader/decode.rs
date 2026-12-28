//! Reusable scan storage and checked frame decoding for all readers.

use super::*;

/// Reusable storage for reading runs, created once per reader.
///
/// One workspace serves any number of runs and codecs, and its results are
/// borrowed from it, so the borrow checker prevents overwriting a value that
/// is still in use. It retains the capacity of the largest block it has
/// decoded, the longest key and prefix a cursor has held, and a Zstandard
/// context once it has read a Zstandard frame. Keys and prefixes are limited
/// to [`MAX_KEY_LEN`], so a warm workspace serves a new cursor per query with
/// no heap allocation.
#[derive(Default)]
pub struct ReadWorkspace {
    pub(super) scratch: Vec<u8>,
    pub(super) decoder: Decoder,
    pub(super) position: BlockPosition,
    pub(super) gathered: ValueBuffer,
    pub(super) expanded: Vec<u8>,
    pub(super) prefix: Vec<u8>,
    /// The key a cursor's range ends at, and whether that key is included.
    pub(super) end: Vec<u8>,
    pub(super) end_bound: EndBound,
    /// Consecutive empty blocks in unfiltered runs; see [`super::lookup::ABSENT_STREAK`].
    pub(super) absent_streak: u8,
}

#[derive(Default)]
pub(super) struct Decoder {
    decompressor: Decompressor,
    pub(super) blocks_loaded: u64,
    pub(super) values_loaded: u64,
    pub(super) decoded_bytes: u64,
    #[cfg(feature = "diagnostics")]
    pub(super) crc_bytes: u64,
}

impl ReadWorkspace {
    /// Rust allocations retained beside the native decoding context.
    pub(crate) fn retained_bytes(&self) -> usize {
        self.scratch.capacity()
            + self.position.retained_bytes()
            + self.gathered.capacity()
            + self.expanded.capacity()
            + self.prefix.capacity()
            + self.end.capacity()
    }

    /// Creates an empty workspace, which allocates nothing until it decodes a
    /// compressed block.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the bytes retained for decoded blocks.
    pub fn capacity(&self) -> usize {
        self.scratch.capacity()
    }

    /// Returns the bytes held by a decompression context, which Zstandard
    /// allocates outside the Rust heap. It is zero until a Zstandard frame has
    /// been read.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn context_bytes(&self) -> usize {
        self.decoder.context_bytes()
    }

    /// Returns how many blocks reads through this workspace have loaded, each
    /// of which is a decompression for a compressed run.
    ///
    /// A lookup or a seek that needs no block does not count.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn blocks_loaded(&self) -> u64 {
        self.decoder.blocks_loaded
    }

    /// Returns how many of those blocks had their values decoded too, or
    /// were stored uncompressed.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn values_loaded(&self) -> u64 {
        self.decoder.values_loaded
    }

    /// Raw bytes decoded by loads through this workspace.
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub fn decoded_bytes(&self) -> u64 {
        self.decoder.decoded_bytes
    }

    /// Bytes verified by CRC-32 across compressed frames loaded through this workspace.
    #[cfg(feature = "diagnostics")]
    pub fn crc_bytes(&self) -> u64 {
        self.decoder.crc_bytes
    }

    /// Returns a frame's block, decoding and verifying it if it is compressed.
    pub(in crate::run) fn load<'r>(
        &'r mut self,
        frame: &Frame<'r>,
    ) -> Result<&'r [u8], CorruptRun> {
        if crate::COUNT_WORK {
            self.decoder.blocks_loaded += 1;
        }
        self.decoder
            .decode(&mut self.scratch, frame, false, false)?;
        Ok(loaded_bytes(&self.scratch, frame))
    }

    /// Opens a frame's block, decoding its lengths and keys alone if
    /// `keys_only`, which needs a split frame. Its values must then not be
    /// read before [`load_values`](Self::load_values).
    pub(super) fn open<'r>(
        &'r mut self,
        frame: &Frame<'r>,
        keys_only: bool,
    ) -> Result<BlockView<'r>, CorruptRun> {
        if crate::COUNT_WORK {
            self.decoder.blocks_loaded += 1;
        }
        let decoded = self
            .decoder
            .decode(&mut self.scratch, frame, keys_only, false)?;
        open_decoded(frame, loaded_bytes(&self.scratch, frame), decoded)
    }

    /// Decodes the whole of a block [`open`](Self::open) decoded the keys of,
    /// whose checksum has already been verified.
    pub(super) fn load_values(&mut self, frame: &Frame<'_>) -> Result<(), CorruptRun> {
        self.decoder
            .decode(&mut self.scratch, frame, false, true)
            .map(|_| ())
    }

    /// Releases a decoding buffer larger than `bytes`.
    pub(crate) fn trim(&mut self, bytes: usize) {
        if self.expanded.capacity() > bytes {
            self.expanded = Vec::new();
        }
        if self.scratch.capacity() > bytes {
            self.scratch = Vec::new();
        }
    }
}

impl Decoder {
    pub(super) fn context_bytes(&self) -> usize {
        self.decompressor.context_bytes()
    }

    /// Verifies (unless `verified`) and decodes a frame, returning the bytes
    /// decoded.
    pub(super) fn decode(
        &mut self,
        scratch: &mut Vec<u8>,
        frame: &Frame<'_>,
        keys_only: bool,
        verified: bool,
    ) -> Result<usize, CorruptRun> {
        if frame.codec != Codec::None && !verified {
            #[cfg(feature = "diagnostics")]
            {
                self.crc_bytes += frame.checksummed_len() as u64;
            }
            frame.verify_checksum()?;
        }
        let decoded = decode(frame, keys_only, scratch, &mut self.decompressor)?;
        if crate::COUNT_WORK {
            self.decoded_bytes += decoded as u64;
            self.values_loaded += u64::from(!keys_only);
        }
        Ok(decoded)
    }
}

/// Decodes a frame whose checksum has been verified into the front of
/// `scratch`, which grows to the block's length, and returns the bytes
/// decoded: the whole block, or with `keys_only`, for a split frame, its
/// lengths and keys. An uncompressed block is read in place.
fn decode(
    frame: &Frame<'_>,
    keys_only: bool,
    scratch: &mut Vec<u8>,
    decompressor: &mut Decompressor,
) -> Result<usize, CorruptRun> {
    let len = frame.decoded_len;
    if frame.codec == Codec::None {
        return Ok(len);
    }
    // This check precedes sizing the buffer from a declared length.
    if !plausible_decoded_len(frame.codec, frame.layout, frame.stored, len) {
        return Err(frame.error(RunCorruption::InvalidFrame));
    }
    // Only growth needs initializing, and stale bytes are never exposed:
    // those past `len` are cut off, and a block's values are read only once
    // it is decoded whole.
    if scratch.len() < len {
        scratch.reserve_exact(len - scratch.len());
        scratch.resize(len, 0);
    }
    decompressor
        .decompress(
            frame.layout,
            keys_only,
            frame.stored,
            &mut scratch[..len],
            frame.dictionary,
        )
        .filter(|&written| keys_only || written == len)
        .ok_or_else(|| frame.error(RunCorruption::CorruptPayload))
}

/// Opens a block of which the first `decoded` bytes have been decoded into
/// `bytes`: all of it, or its lengths and keys, which must then end where its
/// values start, so that no stale byte is read as a length or key.
pub(super) fn open_decoded<'r>(
    frame: &Frame<'r>,
    bytes: &'r [u8],
    decoded: usize,
) -> Result<BlockView<'r>, CorruptRun> {
    let mut view = BlockView::open(bytes).map_err(|error| frame.block_error(error))?;
    if decoded < bytes.len() && view.values_start() != decoded {
        return Err(frame.error(RunCorruption::CorruptPayload));
    }
    if let Some(raw) = frame.layout.raw_values(frame.stored) {
        view = view
            .with_values(raw)
            .ok_or_else(|| frame.error(RunCorruption::CorruptPayload))?;
    }
    Ok(view)
}

/// Returns a block already decoded into `scratch` by [`ReadWorkspace::load`].
pub(super) fn loaded_bytes<'r>(scratch: &'r [u8], frame: &Frame<'r>) -> &'r [u8] {
    if frame.codec == Codec::None {
        frame.stored
    } else {
        &scratch[..frame.decoded_len]
    }
}

impl fmt::Debug for ReadWorkspace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadWorkspace")
            .field("capacity", &self.capacity())
            .finish_non_exhaustive()
    }
}
