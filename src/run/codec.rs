//! Zstandard contexts and raw block encoding. Stored Zstandard payloads omit
//! every header byte the run's frame header and index determine; size checks
//! bound decode allocations. Contexts are reused; each decode borrows the
//! run's shared prepared tables.

use super::dictionary::SharedDictionary;
use std::sync::Arc;

use zstd_safe::{CCtx, CParameter, DCtx, DParameter, FrameFormat, ParamSwitch};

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

/// Conservative allowance for private literal-mode tables and probe scratch.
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

#[cfg(test)]
thread_local! {
    pub(super) static DICT_LOADS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) struct Compressor {
    codec: Codec,
    literals: ParamSwitch,
    pub(super) context: Option<Arc<super::dictionary::DictionaryContext>>,
    probe: Option<Box<Compressor>>,
    probe_buf: Vec<u8>,
    pub(super) dictionary: Option<Arc<SharedDictionary>>,
    zstd: Option<CCtx<'static>>,
}

impl Compressor {
    pub(super) fn new(encoding: impl Into<Encoding>) -> Self {
        let Encoding {
            codec,
            raw_literals,
        } = encoding.into();
        Self {
            codec,
            context: None,
            probe: None,
            probe_buf: Vec::new(),
            dictionary: None,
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
    #[cfg(test)]
    pub(super) fn context_bytes(&self) -> usize {
        self.zstd.as_ref().map_or(0, CCtx::sizeof)
    }
    /// Configures bounded-buffer compression. Normal encoding borrows a
    /// shared CDict at each call; literal mode prepares a private context.
    pub(super) fn begin_segment(&mut self, dictionary: &[u8], block_len: usize) {
        if let Some(ctx) = &mut self.zstd {
            set_level(ctx, self.literals, block_len);
            let dictionary = if matches!(self.literals, ParamSwitch::Disable) {
                self.dictionary
                    .as_ref()
                    .map_or(dictionary, |d| d.bytes.as_ref())
            } else {
                dictionary
            };
            #[cfg(test)]
            if !dictionary.is_empty() {
                DICT_LOADS.with(|n| n.set(n.get() + 1));
            }
            ctx.load_dictionary(dictionary)
                .expect("raw segment dictionary");
        }
    }

    /// Updates the source-size hint without reloading any dictionary.
    pub(super) fn set_hint(&mut self, block_len: usize) {
        if let Some(ctx) = &mut self.zstd {
            set_level(ctx, self.literals, block_len);
        }
    }

    /// Encodes `block` into `out` without its implied headers or dictionary
    /// observations. Returns whether `out` is a single compressed block.
    pub(super) fn encode(&mut self, block: &[u8], out: &mut Vec<u8>) -> bool {
        out.clear();
        match &mut self.zstd {
            Some(ctx) => {
                out.reserve(zstd_safe::compress_bound(block.len()));
                if let Some(dict) = &self.dictionary
                    && !matches!(self.literals, ParamSwitch::Disable)
                {
                    ctx.compress_using_cdict(out, block, &dict.cdict)
                        .expect("codec worst-case output bound");
                    let start = standard_header_len(out);
                    strip_implied(out, start)
                } else {
                    ctx.compress2(out, block)
                        .expect("codec worst-case output bound");
                    strip_implied(out, 2)
                }
            }
            None => {
                out.extend_from_slice(block);
                false
            }
        }
    }

    /// Records a committed block's raw and compressed sizes in the keyspace's
    /// dictionary context, running the periodic no-dictionary probe.
    pub(super) fn observe(&mut self, block: &[u8], stored_len: usize) {
        if let Some(context) = &self.context {
            let probe_len = if self.dictionary.is_some()
                && context
                    .blocks
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    % super::dictionary::PROBE_INTERVAL
                    == 0
            {
                let encoding = Encoding {
                    codec: Codec::Zstd,
                    raw_literals: matches!(self.literals, ParamSwitch::Disable),
                };
                let probe = self
                    .probe
                    .get_or_insert_with(|| Box::new(Self::new(encoding)));
                probe.begin_segment(&[], block.len());
                probe.encode(block, &mut self.probe_buf);
                let len = self.probe_buf.len();
                if self.probe_buf.capacity() > 2 * BLOCK_SIZE_MAX {
                    self.probe_buf = Vec::new();
                } else {
                    self.probe_buf.clear();
                }
                len
            } else {
                0
            };
            context.observe(block.len(), stored_len, probe_len);
        }
    }

    /// Encodes `block` into `out` without its implied headers. Returns whether
    /// `out` is a single compressed block, otherwise a frame's block sequence.
    pub(super) fn compress(&mut self, block: &[u8], out: &mut Vec<u8>) -> bool {
        let single = self.encode(block, out);
        self.observe(block, out.len());
        single
    }
}

/// Largest decoded length of one Zstandard block.
pub(super) const BLOCK_SIZE_MAX: usize = 128 << 10;

/// Removes the frame header of `start` bytes, which the run's frame header
/// determines, and the block header of a frame holding one compressed block,
/// which the stored length determines. Returns whether that block header was
/// removed.
fn strip_implied(out: &mut Vec<u8>, start: usize) -> bool {
    let header = u32::from_le_bytes([out[start], out[start + 1], out[start + 2], 0]);
    let single = header & 7 == 5 && (header >> 3) as usize == out.len() - start - 3;
    out.drain(..start + if single { 3 } else { 0 });
    single
}

/// Writes the frame that `stored` abbreviates: an empty descriptor, a window
/// covering `decoded_len`, and for a single block its header. A window at
/// least the decoded length admits every offset the encoder could use.
pub(super) fn rebuild_frame(single: bool, decoded_len: usize, stored: &[u8], out: &mut Vec<u8>) {
    let log = decoded_len.max(1024).next_power_of_two().ilog2();
    out.clear();
    out.extend_from_slice(&[0, ((log - 10) << 3) as u8]);
    if single {
        let header = ((stored.len() as u32) << 3) | 5;
        out.extend_from_slice(&header.to_le_bytes()[..3]);
    }
    out.extend_from_slice(stored);
}

/// Header length of the standard frame the safe one-shot CDict API emits.
fn standard_header_len(out: &[u8]) -> usize {
    let descriptor = out[4];
    let single = descriptor & 32 != 0;
    let dictionary_len = [0, 1, 2, 4][(descriptor & 3) as usize];
    let size_len = match descriptor >> 6 {
        0 => usize::from(single),
        1 => 2,
        2 => 4,
        _ => 8,
    };
    5 + usize::from(!single) + dictionary_len + size_len
}

/// Level 3 with `literals`, its tables sized for `len` input bytes.
fn set_level(ctx: &mut CCtx<'static>, literals: ParamSwitch, len: usize) {
    for parameter in [
        CParameter::CompressionLevel(ZSTD_LEVEL),
        CParameter::LiteralCompressionMode(literals),
        CParameter::SrcSizeHint(len as u32),
    ] {
        ctx.set_parameter(parameter)
            .expect("supported level parameter");
    }
}

pub(super) fn plausible_decoded_len(
    codec: Codec,
    single: bool,
    stored: &[u8],
    decoded_len: usize,
) -> bool {
    match codec {
        Codec::None => stored.len() == decoded_len,
        // One compressed block is smaller than its input, at most 128 KiB.
        Codec::Zstd if single => {
            decoded_len <= BLOCK_SIZE_MAX && (2..=BLOCK_SIZE_MAX).contains(&stored.len())
        }
        Codec::Zstd => block_decoded_bounds(stored)
            .is_some_and(|(min, max)| (min..=max).contains(&decoded_len)),
    }
}

/// Without a content-size field, bound allocation from the block headers.
/// Raw/RLE blocks declare their exact decoded size; compressed blocks decode
/// to at most 128 KiB. This inspects no compressed data. The Zstd decoder still
/// validates it and must produce exactly the outer frame's decoded length.
fn block_decoded_bounds(stored: &[u8]) -> Option<(usize, usize)> {
    let mut rest = stored;
    let (mut min, mut max) = (0usize, 0usize);
    loop {
        let (header, tail) = rest.split_first_chunk::<3>()?;
        let header = u32::from_le_bytes([header[0], header[1], header[2], 0]);
        let size = (header >> 3) as usize;
        if size > BLOCK_SIZE_MAX {
            return None;
        }
        let (stored_len, lower, upper) = match (header >> 1) & 3 {
            0 => (size, size, size),
            1 => (1, size, size),
            2 if size >= 2 => (size, 0, BLOCK_SIZE_MAX),
            _ => return None,
        };
        rest = tail.get(stored_len..)?;
        min = min.checked_add(lower)?;
        max = max.checked_add(upper)?;
        if header & 1 != 0 {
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
    pub(super) fn decompress(
        &mut self,
        codec: Codec,
        single: bool,
        stored: &[u8],
        output: &mut [u8],
        dictionary: Option<&SharedDictionary>,
    ) -> Option<usize> {
        match codec {
            Codec::Zstd => {
                rebuild_frame(single, output.len(), stored, &mut self.frame);
                let stored = self.frame.as_slice();
                let ctx = self.zstd.get_or_insert_with(|| {
                    let mut ctx = DCtx::create();
                    ctx.set_parameter(DParameter::Format(FrameFormat::Magicless))
                        .expect("supported magicless format");
                    ctx
                });
                let written = match dictionary {
                    Some(dict) => ctx.decompress_using_ddict(output, stored, &dict.ddict).ok(),
                    None => ctx.decompress_using_dict(output, stored, &[]).ok(),
                };
                // Keep only a block-sized copy buffer after an oversized record.
                if self.frame.capacity() > BLOCK_SIZE_MAX {
                    self.frame = Vec::new();
                }
                written
            }
            Codec::None => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compressed_zstd_block_headers_shorter_than_two_bytes_are_rejected() {
        for size in [0u32, 1] {
            let header = (size << 3) | (2 << 1) | 1;
            let mut bytes = header.to_le_bytes()[..3].to_vec();
            bytes.resize(3 + size as usize, 0);
            assert!(block_decoded_bounds(&bytes).is_none());
            assert!(!plausible_decoded_len(Codec::Zstd, false, &bytes, 16));
        }
    }
}
