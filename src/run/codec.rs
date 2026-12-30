//! Zstandard contexts and raw block encoding. Stored Zstandard payloads omit
//! every header byte the run's frame header and index determine; size checks
//! bound decode allocations. Contexts are reused; encoding and decoding borrow
//! the shared prepared tables.

use super::dictionary::SharedDictionary;
use std::sync::Arc;

use zstd_safe::zstd_sys::ZSTD_EndDirective::{ZSTD_e_end, ZSTD_e_flush};
use zstd_safe::{
    CCtx, CDict, CParameter, DCtx, DParameter, DictAttachPref, FrameFormat, InBuffer, OutBuffer,
    ParamSwitch, ResetDirective,
};

/// Block compression used by a run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Codec {
    /// Read blocks directly from the run.
    None,
    /// Zstandard level 3 with an optional shared trained dictionary.
    #[default]
    Zstd,
}

/// How a builder encodes new blocks. Frames record only the codec: blocks
/// with uncompressed literals are ordinary Zstandard frames.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Encoding {
    pub codec: Codec,
    /// Store Zstandard literals uncompressed, so that decoding builds no
    /// Huffman table, at the cost of larger frames.
    pub raw_literals: bool,
}

impl From<Codec> for Encoding {
    fn from(codec: Codec) -> Self {
        Self {
            codec,
            raw_literals: false,
        }
    }
}

pub(super) const ZSTD_LEVEL: i32 = 3;
pub(super) const WAITING_LEVEL: i32 = 1;

/// Conservative allowance for dictionary scratch.
pub(super) const CDICT_ALLOWANCE: usize = 2 << 20;

impl Codec {
    pub(super) fn to_byte(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Zstd => 1,
        }
    }
    pub(super) fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::None),
            1 => Some(Self::Zstd),
            _ => None,
        }
    }
}

/// Retry even an evenly distributed block this often. Byte counts
/// cannot distinguish random bytes from repeated stretches of noise.
const RETRY_EVERY: u8 = 16;

pub(super) struct Compressor<'d> {
    /// Further blocks eligible for direct storage after a raw result.
    raw_left: u8,
    codec: Codec,
    literals: ParamSwitch,
    pub(super) dictionary: Option<&'d Arc<SharedDictionary>>,
    /// The most stored bytes the keys of a split block may take.
    pub(super) keys_limit: usize,
    zstd: Option<CCtx<'d>>,
}

impl<'d> Compressor<'d> {
    pub(super) fn new(encoding: impl Into<Encoding>) -> Self {
        let Encoding {
            codec,
            raw_literals,
        } = encoding.into();
        Self {
            codec,
            raw_left: 0,
            dictionary: None,
            keys_limit: KeysPart::MAX_LEN,
            literals: if raw_literals {
                ParamSwitch::Disable
            } else {
                ParamSwitch::Auto
            },
            zstd: (codec == Codec::Zstd).then(|| {
                let mut ctx = CCtx::create();
                for parameter in [
                    CParameter::Format(FrameFormat::Magicless),
                    CParameter::ContentSizeFlag(false),
                    CParameter::ChecksumFlag(false),
                    CParameter::DictIdFlag(false),
                    CParameter::ForceAttachDict(DictAttachPref::ForceAttach),
                    // Split blocks are streamed straight into the caller's buffer.
                    CParameter::StableOutBuffer(true),
                ] {
                    ctx.set_parameter(parameter)
                        .expect("supported frame parameter");
                }
                ctx
            }),
        }
    }
    pub(super) fn codec(&self) -> Codec {
        self.codec
    }
    /// Configures bounded-buffer compression and attaches the shared prepared
    /// dictionary, if any.
    pub(super) fn begin_segment(&mut self, block_len: usize) {
        self.begin(block_len, ZSTD_LEVEL, self.dictionary.map(|d| &d.cdict));
    }

    /// A prepared dictionary supplies its own compression parameters.
    pub(super) fn begin_waiting(&mut self, block_len: usize) {
        let tables = self
            .dictionary
            .map(|d| d.waiting.as_ref().unwrap_or(&d.cdict));
        self.begin(block_len, WAITING_LEVEL, tables);
    }

    fn begin(&mut self, block_len: usize, level: i32, tables: Option<&'d CDict<'static>>) {
        if let Some(ctx) = &mut self.zstd {
            set_level(ctx, self.literals, block_len, level);
            if let Some(dict) = tables {
                ctx.ref_cdict(dict).expect("shared prepared dictionary");
            } else {
                ctx.load_dictionary(&[]).expect("clear dictionary");
            }
        }
    }

    /// Updates the source-size hint without reloading any dictionary.
    pub(super) fn set_hint(&mut self, block_len: usize) {
        if let Some(ctx) = &mut self.zstd {
            set_level(ctx, self.literals, block_len, ZSTD_LEVEL);
        }
    }

    /// Returns the layout and the start of the payload in `out`.
    /// The bytes before it hold headers implied by the run. Only a
    /// directly stored block has no frame header to remove.
    pub(super) fn encode_zstd(
        &mut self,
        block: &[u8],
        keys_len: usize,
        out: &mut Vec<u8>,
    ) -> (Layout, usize) {
        let ctx = self.zstd.as_mut().expect("Zstandard encoder");
        out.clear();
        out.reserve(zstd_safe::compress_bound(block.len()));
        // Waiting pages and dictionary scoring chunks have no separate
        // value area. Leave those and specialized block layouts alone.
        let has_values = keys_len < block.len() && block.len() <= BLOCK_SIZE_MAX;
        let ordinary = has_values
            && self.dictionary.is_none()
            && block[0]
                & (crate::block::SERIES | crate::block::SHARED_SUFFIX | crate::block::COLUMNS)
                == 0;
        if self.raw_left != 0 && ordinary && even_bytes(block) {
            self.raw_left -= 1;
            BlockHeader {
                last: true,
                kind: RAW,
                size: block.len(),
            }
            .write(out);
            out.extend_from_slice(block);
            return (Layout::default(), 0);
        }
        let split = if has_values {
            // Series planes may become a raw final block, readable in
            // place. Wide shared values keep the key-only miss path even
            // when the compacted values fall below the usual split size.
            let planes = block[0] == crate::block::SERIES | crate::block::BYTE_PLANES;
            let shared = block[0] & crate::block::SHARED_SUFFIX != 0;
            if self.dictionary.is_some() && shared {
                compress_split(ctx, block, keys_len, KeysPart::MAX_LEN, out)
            } else if planes || (self.dictionary.is_some() && splits(block.len(), keys_len)) {
                compress_split(ctx, block, keys_len, self.keys_limit, out)
            } else {
                None
            }
        } else {
            None
        };
        let (keys, last) = match split {
            Some((keys, boundary)) => (Some(keys), boundary),
            None => {
                // Starts a new frame, dropping keys that were not worth a part.
                out.clear();
                ctx.compress2(out, block)
                    .expect("codec worst-case output bound");
                (None, FRAME_HEADER_LEN)
            }
        };
        let (header, rest) = BlockHeader::read(&out[last..]).expect("an encoded block");
        self.raw_left = if ordinary && header.last && header.kind == RAW {
            RETRY_EVERY - 1
        } else {
            0
        };
        let single = header.last && header.kind == COMPRESSED && header.size == rest.len();
        let mut start = FRAME_HEADER_LEN;
        if keys.is_some() {
            start += BLOCK_HEADER_LEN;
            if single {
                // Close the gap by moving just the bounded key part.
                out.copy_within(start..last, start + BLOCK_HEADER_LEN);
            }
        }
        if single {
            start += BLOCK_HEADER_LEN;
        }
        (Layout { single, keys }, start)
    }

    /// Format fixtures need an owned payload.
    #[cfg(test)]
    pub(super) fn encode(&mut self, block: &[u8], keys_len: usize, out: &mut Vec<u8>) -> Layout {
        let (layout, start) = self.encode_zstd(block, keys_len, out);
        out.drain(..start);
        layout
    }
}

/// Pearson's statistic for uniform bytes is 256 * sum(count²) / n - n.
/// Its mean is 255 and its standard deviation at most sqrt(2 * 255).
/// Allow four standard deviations, so the tolerated skew per byte
/// falls as the block grows. One codec block fits the arithmetic in u64.
fn even_bytes(block: &[u8]) -> bool {
    const MARGIN: u64 = 90;
    let mut counts = [0u32; 256];
    for &b in block {
        counts[usize::from(b)] += 1;
    }
    let squares: u64 = counts.iter().map(|&c| u64::from(c) * u64::from(c)).sum();
    let n = block.len() as u64;
    256 * squares <= n * (n + 255 + MARGIN)
}

/// How a stored Zstandard payload abbreviates its frame.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Layout {
    /// The last Zstandard block is compressed and stored without its header.
    pub(super) single: bool,
    /// The first Zstandard block, stored without its header, if it holds
    /// exactly the lengths and keys of the run's block, so that they decode
    /// alone. The payload is then split.
    pub(super) keys: Option<KeysPart>,
}

impl Layout {
    /// A terminal raw block is already in decoded form. Borrow it only
    /// when it accounts for the entire section after the keys.
    pub(super) fn raw_values(self, stored: &[u8]) -> Option<&[u8]> {
        if self.single {
            return None;
        }
        let (last, data) = BlockHeader::read(stored.get(self.keys?.len()..)?)?;
        (last.last && last.kind == RAW && last.size == data.len() && last.size <= BLOCK_SIZE_MAX)
            .then_some(data)
    }

    pub(super) fn is_split(self) -> bool {
        self.keys.is_some()
    }
}

/// What the header of a split payload's first Zstandard block said.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct KeysPart {
    /// Whether the part is compressed rather than raw.
    pub(super) compressed: bool,
    /// Its stored length, at least 1 and at most [`MAX_LEN`](Self::MAX_LEN).
    pub(super) len: u16,
}

impl KeysPart {
    /// What a frame header has room for.
    pub(super) const MAX_LEN: usize = (1 << 10) - 1;

    pub(super) fn len(self) -> usize {
        usize::from(self.len)
    }

    fn header(self, last: bool) -> BlockHeader {
        BlockHeader {
            last,
            kind: if self.compressed { COMPRESSED } else { RAW },
            size: self.len(),
        }
    }
}

/// The fewest value bytes worth a Zstandard block of their own.
const MIN_SPLIT_VALUES: usize = 8 << 10;
/// Keys are split off if, compressed, they take at most this fraction of the
/// stored length a run aims at. Beyond it the boundary costs more bytes and
/// saves less decoding.
pub(super) const SPLIT_SHARE: usize = 4;

/// Whether an ordinary dictionary block has enough values to split off
/// the keys. The caller bounds streaming input to one codec block.
fn splits(len: usize, keys_len: usize) -> bool {
    keys_len.saturating_mul(2 * SPLIT_SHARE) <= len && len - keys_len >= MIN_SPLIT_VALUES
}

/// Compresses `block` into one frame with a Zstandard block boundary after
/// `keys_len` bytes. Returns the first block and where the second starts, or
/// `None`, with the frame unfinished, if the first takes more than `limit`
/// bytes.
fn compress_split(
    ctx: &mut CCtx<'_>,
    block: &[u8],
    keys_len: usize,
    limit: usize,
    out: &mut Vec<u8>,
) -> Option<(KeysPart, usize)> {
    const BOUNDED: &str = "codec worst-case output bound";
    ctx.reset(ResetDirective::SessionOnly)
        .expect("between frames");
    ctx.set_pledged_src_size(Some(block.len() as u64))
        .expect("before the frame");
    let mut output = OutBuffer::around(out);
    let mut add = |output: &mut OutBuffer<'_, Vec<u8>>, part, directive| {
        let mut input = InBuffer::around(part);
        let pending = ctx
            .compress_stream2(output, &mut input, directive)
            .expect(BOUNDED);
        assert!(pending == 0 && input.pos() == part.len(), "{BOUNDED}");
    };
    let (keys, values) = block.split_at(keys_len);
    add(&mut output, keys, ZSTD_e_flush);
    let boundary = output.pos();
    let (first, _) =
        BlockHeader::read(&output.as_slice()[FRAME_HEADER_LEN..]).expect("an encoded block");
    let described = matches!(first.kind, RAW | COMPRESSED)
        && (1..=limit.min(KeysPart::MAX_LEN)).contains(&first.size)
        && FRAME_HEADER_LEN + BLOCK_HEADER_LEN + first.size == boundary;
    if !described {
        return None;
    }
    add(&mut output, values, ZSTD_e_end);
    let keys = KeysPart {
        compressed: first.kind == COMPRESSED,
        len: first.size as u16,
    };
    Some((keys, boundary))
}

/// Largest decoded length of one Zstandard block.
pub(super) const BLOCK_SIZE_MAX: usize = 128 << 10;

/// Length of the frame header this encoder writes: a descriptor and a window.
const FRAME_HEADER_LEN: usize = 2;
const BLOCK_HEADER_LEN: usize = 3;

/// A Zstandard block header's fields.
#[derive(Clone, Copy)]
struct BlockHeader {
    last: bool,
    kind: u32,
    size: usize,
}

const RAW: u32 = 0;
const COMPRESSED: u32 = 2;

impl BlockHeader {
    /// The header `bytes` start with, and what follows it.
    fn read(bytes: &[u8]) -> Option<(Self, &[u8])> {
        let (header, rest) = bytes.split_first_chunk::<BLOCK_HEADER_LEN>()?;
        let word = u32::from_le_bytes([header[0], header[1], header[2], 0]);
        let header = Self {
            last: word & 1 != 0,
            kind: (word >> 1) & 3,
            size: (word >> 3) as usize,
        };
        Some((header, rest))
    }

    /// Its stored length and the least and most bytes it decodes to. Raw and
    /// RLE blocks declare their exact decoded size; compressed blocks decode
    /// to at most 128 KiB.
    fn bounds(self) -> Option<(usize, usize, usize)> {
        let size = self.size;
        match self.kind {
            _ if size > BLOCK_SIZE_MAX => None,
            RAW => Some((size, size, size)),
            1 => Some((1, size, size)),
            COMPRESSED if size >= 2 => Some((size, 0, BLOCK_SIZE_MAX)),
            _ => None,
        }
    }

    fn write(self, out: &mut Vec<u8>) {
        let word = ((self.size as u32) << 3) | (self.kind << 1) | u32::from(self.last);
        out.extend_from_slice(&word.to_le_bytes()[..BLOCK_HEADER_LEN]);
    }
}

fn write_frame_header(decoded_len: usize, out: &mut Vec<u8>) {
    let log = decoded_len.max(1024).next_power_of_two().ilog2();
    out.clear();
    out.extend_from_slice(&[0, ((log - 10) << 3) as u8]);
}

/// Writes the frame that `stored` abbreviates: an empty descriptor, a window
/// covering `decoded_len`, and the block headers `layout` implies. A window
/// at least the decoded length admits every offset the encoder could use.
/// `None` if a split payload is shorter than its first part.
pub(super) fn rebuild_frame(
    layout: Layout,
    decoded_len: usize,
    stored: &[u8],
    out: &mut Vec<u8>,
) -> Option<()> {
    write_frame_header(decoded_len, out);
    let mut last = stored;
    if let Some(keys) = layout.keys {
        let (first, rest) = stored.split_at_checked(keys.len())?;
        keys.header(false).write(out);
        out.extend_from_slice(first);
        last = rest;
    }
    if layout.single {
        BlockHeader {
            last: true,
            kind: COMPRESSED,
            size: last.len(),
        }
        .write(out);
    }
    out.extend_from_slice(last);
    Some(())
}

/// Writes a complete frame of a split payload's first part alone.
fn rebuild_keys(
    keys: KeysPart,
    decoded_len: usize,
    stored: &[u8],
    out: &mut Vec<u8>,
) -> Option<()> {
    write_frame_header(decoded_len, out);
    keys.header(true).write(out);
    out.extend_from_slice(stored.get(..keys.len())?);
    Some(())
}

/// Size the compression tables for `len` input bytes.
fn set_level(ctx: &mut CCtx<'_>, literals: ParamSwitch, len: usize, level: i32) {
    for parameter in [
        CParameter::CompressionLevel(level),
        CParameter::LiteralCompressionMode(literals),
        CParameter::SrcSizeHint(len as u32),
    ] {
        ctx.set_parameter(parameter)
            .expect("supported level parameter");
    }
}

pub(super) fn plausible_decoded_len(
    codec: Codec,
    layout: Layout,
    stored: &[u8],
    decoded_len: usize,
) -> bool {
    match codec {
        Codec::None => stored.len() == decoded_len,
        // One compressed block is smaller than its input, at most 128 KiB.
        Codec::Zstd if layout.single && layout.keys.is_none() => {
            decoded_len <= BLOCK_SIZE_MAX && (2..=BLOCK_SIZE_MAX).contains(&stored.len())
        }
        Codec::Zstd => block_decoded_bounds(layout, stored)
            .is_some_and(|(min, max)| (min..=max).contains(&decoded_len)),
    }
}

/// Without a content-size field, bound allocation from the block headers.
/// This inspects no compressed data. The Zstd decoder still validates it and
/// must produce exactly the outer frame's decoded length.
fn block_decoded_bounds(layout: Layout, stored: &[u8]) -> Option<(usize, usize)> {
    let mut rest = stored;
    let (mut min, mut max) = (0usize, 0usize);
    if let Some(keys) = layout.keys {
        (_, min, max) = keys.header(false).bounds()?;
        rest = stored.get(keys.len()..)?;
    }
    if layout.single {
        // One compressed block is smaller than its input.
        let fits = (2..=BLOCK_SIZE_MAX).contains(&rest.len());
        return fits.then_some((min, max + BLOCK_SIZE_MAX));
    }
    loop {
        let (header, tail) = BlockHeader::read(rest)?;
        let (stored_len, lower, upper) = header.bounds()?;
        rest = tail.get(stored_len..)?;
        min = min.checked_add(lower)?;
        max = max.checked_add(upper)?;
        if header.last {
            return rest.is_empty().then_some((min, max));
        }
    }
}

/// One reusable context per reader. A frame compressed with a shared
/// dictionary decodes with that dictionary's prepared `DDict`; the frame is
/// rebuilt from the stored payload into a reused buffer.
#[derive(Default)]
pub(super) struct Decompressor {
    zstd: Option<DCtx<'static>>,
    frame: Vec<u8>,
}
impl Decompressor {
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn context_bytes(&self) -> usize {
        self.zstd.as_ref().map_or(0, DCtx::sizeof)
    }
    /// Decompresses `stored` to the front of `output`, which is as long as the
    /// whole block, and returns the bytes written. With `keys_only`, which
    /// needs a split payload, those are the lengths and keys alone.
    pub(super) fn decompress(
        &mut self,
        layout: Layout,
        keys_only: bool,
        stored: &[u8],
        output: &mut [u8],
        dictionary: Option<&SharedDictionary>,
    ) -> Option<usize> {
        if keys_only {
            rebuild_keys(layout.keys?, output.len(), stored, &mut self.frame)?;
        } else {
            rebuild_frame(layout, output.len(), stored, &mut self.frame)?;
        }
        let ctx = self.zstd.get_or_insert_with(|| {
            let mut ctx = DCtx::create();
            ctx.set_parameter(DParameter::Format(FrameFormat::Magicless))
                .expect("supported magicless format");
            ctx
        });
        let written = match dictionary {
            Some(dict) => ctx.decompress_using_ddict(output, &self.frame, &dict.ddict),
            None => ctx.decompress_using_dict(output, &self.frame, &[]),
        };
        // Keep only a block-sized copy buffer after an oversized record.
        if self.frame.capacity() > BLOCK_SIZE_MAX {
            self.frame = Vec::new();
        }
        written.ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raw_blocks_return_to_compression_on_skew_or_a_periodic_retry() {
        let mut encoder = Compressor::new(Codec::Zstd);
        let mut decoder = Decompressor::default();
        let mut out = Vec::new();
        let mut rng = crate::test_support::Rng(42);
        let mut noise: Vec<u8> = (0..4096).map(|_| rng.next() as u8).collect();
        noise[0] = 0;
        encoder.begin_segment(noise.len());
        let mut encode = |block: &[u8], keys_len| {
            let (layout, start) = encoder.encode_zstd(block, keys_len, &mut out);
            let stored = &out[start..];
            let mut decoded = vec![0; block.len()];
            assert_eq!(
                decoder.decompress(layout, false, stored, &mut decoded, None),
                Some(block.len())
            );
            assert_eq!(decoded, block);
            (start == 0, stored.len() < block.len())
        };
        assert_eq!(encode(&noise, 13), (false, false));
        assert_eq!(encode(&noise, 13), (true, false));
        assert_eq!(encode(&[0; 4096], 13), (false, true));
        assert_eq!(encode(&noise, 13), (false, false));
        // Each byte occurs equally often but the entire alphabet repeats.
        let repeated: Vec<_> = (0..=255).cycle().take(4096).collect();
        for _ in 1..RETRY_EVERY {
            assert_eq!(encode(&repeated, 13), (true, false));
        }
        assert_eq!(encode(&repeated, 13), (false, true));
        assert_eq!(encode(&repeated, 13), (false, true));
        assert_eq!(encode(&noise, 13), (false, false));
        assert_eq!(encode(&repeated, repeated.len()), (false, true));
    }

    #[test]
    fn compressed_zstd_block_headers_shorter_than_two_bytes_are_rejected() {
        for size in [0u32, 1] {
            let header = (size << 3) | (2 << 1) | 1;
            let mut bytes = header.to_le_bytes()[..3].to_vec();
            bytes.resize(3 + size as usize, 0);
            assert!(block_decoded_bounds(Layout::default(), &bytes).is_none());
            assert!(!plausible_decoded_len(
                Codec::Zstd,
                Layout::default(),
                &bytes,
                16
            ));
        }
    }
}
