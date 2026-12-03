//! Zstandard contexts and raw block encoding. Stored Zstandard frames omit
//! fields supplied by the run header; size checks bound decode allocations.
//! Contexts are reused; each decode borrows the run's shared prepared tables.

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

pub(super) struct Compressor {
    codec: Codec,
    literals: ParamSwitch,
    pub(super) context: Option<Arc<super::dictionary::DictionaryContext>>,
    probe: Option<Box<Compressor>>,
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
            ctx.load_dictionary(dictionary)
                .expect("raw segment dictionary");
        }
    }

    pub(super) fn compress(&mut self, block: &[u8], out: &mut Vec<u8>) {
        out.clear();
        match &mut self.zstd {
            Some(ctx) => {
                out.reserve(zstd_safe::compress_bound(block.len()));
                if let Some(dict) = &self.dictionary
                    && !matches!(self.literals, ParamSwitch::Disable)
                {
                    ctx.compress_using_cdict(out, block, &dict.cdict)
                        .expect("codec worst-case output bound");
                    magicless(out, block.len());
                } else {
                    ctx.compress2(out, block)
                        .expect("codec worst-case output bound");
                }
            }
            None => out.extend_from_slice(block),
        }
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
                let mut bytes = Vec::new();
                probe.compress(block, &mut bytes);
                bytes.len()
            } else {
                0
            };
            context.observe(block.len(), out.len(), probe_len);
        }
    }
}

// The safe one-shot CDict API emits a standard frame. Remove its redundant
// fields while keeping its block stream unchanged. The window is rounded up
// only for single-segment frames, whose original window equals the input.
fn magicless(out: &mut Vec<u8>, raw_len: usize) {
    let descriptor = out[4];
    let single = descriptor & 32 != 0;
    let window = if single {
        let log = raw_len.max(1024).next_power_of_two().ilog2();
        ((log - 10) << 3) as u8
    } else {
        out[5]
    };
    let dictionary_len = [0, 1, 2, 4][(descriptor & 3) as usize];
    let size_len = match descriptor >> 6 {
        0 => usize::from(single),
        1 => 2,
        2 => 4,
        _ => 8,
    };
    let start = 5 + usize::from(!single) + dictionary_len + size_len;
    out.copy_within(start.., 2);
    out.truncate(out.len() - start + 2);
    out[..2].copy_from_slice(&[0, window]);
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

pub(super) fn plausible_decoded_len(codec: Codec, stored: &[u8], decoded_len: usize) -> bool {
    match codec {
        Codec::None => stored.len() == decoded_len,
        Codec::Zstd => magicless_decoded_bounds(stored)
            .is_some_and(|(min, max)| (min..=max).contains(&decoded_len)),
    }
}

/// Without a content-size field, bound allocation from the block headers.
/// Raw/RLE blocks declare their exact decoded size; compressed blocks decode
/// to at most 128 KiB. This inspects no compressed data. The Zstd decoder still
/// validates it and must produce exactly the outer frame's decoded length.
fn magicless_decoded_bounds(stored: &[u8]) -> Option<(usize, usize)> {
    // No content size, single-segment flag, checksum, dictionary ID or reserved
    // bits. The second byte is the window descriptor, checked by Zstd itself.
    if stored.first() != Some(&0) {
        return None;
    }
    let mut rest = stored.get(2..)?;
    let (mut min, mut max) = (0usize, 0usize);
    loop {
        let (header, tail) = rest.split_first_chunk::<3>()?;
        let header = u32::from_le_bytes([header[0], header[1], header[2], 0]);
        let size = (header >> 3) as usize;
        if size > 128 << 10 {
            return None;
        }
        let (stored_len, lower, upper) = match (header >> 1) & 3 {
            0 => (size, size, size),
            1 => (1, size, size),
            2 => (size, 0, 128 << 10),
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

/// One reusable context per reader, with no prepared dictionary or block cache.
#[derive(Default)]
pub(super) struct Decompressor {
    zstd: Option<DCtx<'static>>,
}
impl Decompressor {
    #[cfg_attr(not(any(test, feature = "diagnostics")), allow(dead_code))]
    pub(super) fn context_bytes(&self) -> usize {
        self.zstd.as_ref().map_or(0, DCtx::sizeof)
    }
    pub(super) fn decompress(
        &mut self,
        codec: Codec,
        stored: &[u8],
        output: &mut [u8],
        dictionary: Option<&SharedDictionary>,
    ) -> Option<usize> {
        match codec {
            Codec::Zstd => {
                let ctx = self.zstd.get_or_insert_with(|| {
                    let mut ctx = DCtx::create();
                    ctx.set_parameter(DParameter::Format(FrameFormat::Magicless))
                        .expect("supported magicless format");
                    ctx
                });
                match dictionary {
                    Some(dict) => ctx.decompress_using_ddict(output, stored, &dict.ddict).ok(),
                    None => ctx.decompress_using_dict(output, stored, &[]).ok(),
                }
            }
            Codec::None => None,
        }
    }
}
