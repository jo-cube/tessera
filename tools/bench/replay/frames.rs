//! Charges the stored bits of sampled Zstandard frames to the parts of the
//! run blocks they decode to.
//!
//! Every literal and every sequence of a frame is decoded (RFC 8878) and its
//! exact bit cost goes to the part of the block it produces. A sequence
//! belongs to the part its copy starts in. Table descriptions go to the parts
//! that use the table, by their share of the bits coded with it. Block
//! headers, section headers, initial states and padding form their own total.
//! The walk checks itself: copies must reproduce the decoded block, code
//! lengths must add up to the stream sizes and all charges to the frame.

use tessera::diagnostics::SegmentSample;

/// Header and restarts, record lengths, key bytes, values.
pub const PARTS: [&str; 4] = ["restarts", "lengths", "keys", "values"];
/// Frames whose keys decode alone, and the others by whether they hold the
/// four records from which the builder limits how much a hit expands.
pub const CLASSES: [&str; 3] = ["keys_apart", "whole", "whole_under_4"];
const FRAME_HEADER: usize = 8;

#[derive(Clone, Copy, Default)]
pub struct Part {
    /// Decoded bytes.
    pub raw: u64,
    pub literals: u64,
    pub literal_bits: u64,
    /// Copies from inside the block and from the dictionary.
    pub copies: [u64; 2],
    pub copied: [u64; 2],
    pub copy_bits: [u64; 2],
    /// Descriptions of Huffman and sequence tables.
    pub huffman_bits: f64,
    pub fse_bits: f64,
}

#[derive(Clone, Default)]
pub struct Split {
    pub frames: u64,
    pub split_frames: u64,
    pub records: u64,
    pub raw: u64,
    /// Stored bytes with the engine's frame header.
    pub stored: u64,
    /// Zstandard block and section headers, initial states and padding.
    pub header_bits: f64,
    pub parts: [Part; 4],
    /// Frames, records, decoded and stored bytes by [`CLASSES`], and frames
    /// right after a block of at least 4 records.
    pub classes: [[u64; 5]; 3],
    /// Compressed literal sections, those with a new Huffman table, and
    /// sequence tables by whether they are described anew.
    pub literal_sections: [u64; 2],
    pub sequence_tables: [u64; 2],
}

/// Reads forward, least significant bit first.
struct Forward<'a> {
    bytes: &'a [u8],
    at: usize,
}
impl Forward<'_> {
    fn read(&mut self, count: u32) -> u32 {
        (0..count).fold(0, |value, bit| {
            let byte = self.bytes[self.at / 8];
            let set = (byte >> (self.at % 8)) & 1;
            self.at += 1;
            value | u32::from(set) << bit
        })
    }
}

/// Reads backward from the end mark. Bits before the start are zero.
struct Backward<'a> {
    bytes: &'a [u8],
    left: i64,
}
impl<'a> Backward<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        let last = *bytes.last().expect("nonempty bitstream");
        assert_ne!(last, 0, "end mark");
        let left = bytes.len() as i64 * 8 - i64::from(last.leading_zeros()) - 1;
        Self { bytes, left }
    }
    fn read(&mut self, count: u32) -> u32 {
        self.left -= i64::from(count);
        (0..count).fold(0, |value, bit| {
            let at = self.left + i64::from(bit);
            if at < 0 {
                return value;
            }
            let byte = self.bytes[at as usize / 8];
            value | u32::from((byte >> (at % 8)) & 1) << bit
        })
    }
}

#[derive(Clone, Default)]
struct Fse {
    log: u32,
    /// Symbol, bits to the next state and its base.
    states: Vec<(u8, u32, u32)>,
}
impl Fse {
    fn single(symbol: u8) -> Self {
        Self {
            log: 0,
            states: vec![(symbol, 0, 0)],
        }
    }
    fn new(counts: &[i32], log: u32) -> Self {
        let size = 1usize << log;
        let mut symbols = vec![0u8; size];
        let mut next: Vec<u32> = counts.iter().map(|&c| c.unsigned_abs()).collect();
        let mut high = size;
        for (symbol, &count) in counts.iter().enumerate() {
            if count < 0 {
                high -= 1;
                symbols[high] = symbol as u8;
            }
        }
        let mut at = 0;
        for (symbol, &count) in counts.iter().enumerate() {
            for _ in 0..count.max(0) {
                symbols[at] = symbol as u8;
                loop {
                    at = (at + (size >> 1) + (size >> 3) + 3) & (size - 1);
                    if at < high {
                        break;
                    }
                }
            }
        }
        let states = symbols
            .iter()
            .map(|&symbol| {
                let state = next[usize::from(symbol)];
                next[usize::from(symbol)] += 1;
                let bits = log - state.ilog2();
                (symbol, bits, (state << bits) - size as u32)
            })
            .collect();
        Self { log, states }
    }
    /// A table description and its length.
    fn read(bytes: &[u8]) -> (Self, usize) {
        let mut input = Forward { bytes, at: 0 };
        let log = input.read(4) + 5;
        let mut left = 1i32 << log;
        let mut counts = Vec::new();
        while left > 0 {
            let bits = (left + 1).ilog2() + 1;
            let mut value = input.read(bits) as i32;
            let mask = (1 << (bits - 1)) - 1;
            let cutoff = (1 << bits) - 1 - (left + 1);
            if value & mask < cutoff {
                input.at -= 1;
                value &= mask;
            } else if value > mask {
                value -= cutoff;
            }
            let count = value - 1;
            left -= count.abs();
            counts.push(count);
            if count == 0 {
                loop {
                    let zeros = input.read(2);
                    counts.extend((0..zeros).map(|_| 0));
                    if zeros != 3 {
                        break;
                    }
                }
            }
        }
        assert_eq!(left, 0, "sequence table counts");
        (Self::new(&counts, log), input.at.div_ceil(8))
    }
}

/// Code lengths by symbol, and the description's length.
fn huffman(bytes: &[u8]) -> (Vec<u32>, usize) {
    let first = usize::from(bytes[0]);
    let mut weights = Vec::new();
    let used;
    if first >= 128 {
        let count = first - 127;
        used = 1 + count.div_ceil(2);
        for i in 0..count {
            let byte = bytes[1 + i / 2];
            weights.push(u32::from(if i % 2 == 0 { byte >> 4 } else { byte & 15 }));
        }
    } else {
        used = 1 + first;
        let (table, len) = Fse::read(&bytes[1..used]);
        let mut input = Backward::new(&bytes[1 + len..used]);
        let mut states = [input.read(table.log), input.read(table.log)];
        'all: loop {
            for i in 0..2 {
                let (symbol, bits, base) = table.states[states[i] as usize];
                weights.push(u32::from(symbol));
                states[i] = base + input.read(bits);
                if input.left < 0 {
                    weights.push(u32::from(table.states[states[1 - i] as usize].0));
                    break 'all;
                }
            }
        }
    }
    let sum: u32 = weights
        .iter()
        .filter(|&&w| w > 0)
        .map(|w| 1 << (w - 1))
        .sum();
    let max = sum.ilog2() + 1;
    let rest = (1 << max) - sum;
    assert!(rest.is_power_of_two(), "Huffman weights");
    weights.push(rest.ilog2() + 1);
    let lengths = weights
        .iter()
        .map(|&w| if w > 0 { max + 1 - w } else { 0 })
        .collect();
    (lengths, used)
}

const LITERAL_BASE: [(u32, u32); 20] = [
    (16, 1),
    (18, 1),
    (20, 1),
    (22, 1),
    (24, 2),
    (28, 2),
    (32, 3),
    (40, 3),
    (48, 4),
    (64, 6),
    (128, 7),
    (256, 8),
    (512, 9),
    (1024, 10),
    (2048, 11),
    (4096, 12),
    (8192, 13),
    (16384, 14),
    (32768, 15),
    (65536, 16),
];
const COPY_BASE: [(u32, u32); 21] = [
    (35, 1),
    (37, 1),
    (39, 1),
    (41, 1),
    (43, 2),
    (47, 2),
    (51, 3),
    (59, 3),
    (67, 4),
    (83, 4),
    (99, 5),
    (131, 7),
    (259, 8),
    (515, 9),
    (1027, 10),
    (2051, 11),
    (4099, 12),
    (8195, 13),
    (16387, 14),
    (32771, 15),
    (65539, 16),
];

/// Default tables for literal lengths, offsets and copy lengths.
fn defaults() -> [Fse; 3] {
    let mut literal = vec![2; 36];
    literal[0] = 4;
    literal[1] = 3;
    literal[25] = 3;
    for i in [13, 14, 15, 27, 28, 29, 30, 31] {
        literal[i] = 1;
    }
    literal[32..].fill(-1);
    let mut offset = vec![1; 29];
    offset[6..9].fill(2);
    offset[24..].fill(-1);
    let mut copy = vec![1; 53];
    copy[1] = 4;
    copy[2] = 3;
    copy[3..9].fill(2);
    copy[46..].fill(-1);
    [
        Fse::new(&literal, 6),
        Fse::new(&offset, 5),
        Fse::new(&copy, 6),
    ]
}

/// What one Zstandard block hands to the next, starting from a dictionary.
#[derive(Clone)]
struct Tables {
    huffman: Vec<u32>,
    fse: [Fse; 3],
    offsets: [u32; 3],
}

struct Dictionary<'a> {
    tables: Tables,
    content: &'a [u8],
}
impl<'a> Dictionary<'a> {
    fn read(bytes: &'a [u8]) -> Self {
        let empty = Tables {
            huffman: Vec::new(),
            fse: Default::default(),
            offsets: [1, 4, 8],
        };
        if bytes.is_empty() {
            return Self {
                tables: empty,
                content: bytes,
            };
        }
        assert_eq!(
            bytes[..4],
            0xec30_a437u32.to_le_bytes(),
            "a trained dictionary"
        );
        let (huffman, len) = huffman(&bytes[8..]);
        let mut at = 8 + len;
        let mut next = || {
            let (table, len) = Fse::read(&bytes[at..]);
            at += len;
            table
        };
        let (offset, copy, literal) = (next(), next(), next());
        let offsets =
            [0, 4, 8].map(|i| u32::from_le_bytes(bytes[at + i..at + i + 4].try_into().unwrap()));
        Self {
            tables: Tables {
                huffman,
                fse: [literal, offset, copy],
                offsets,
            },
            content: &bytes[at + 12..],
        }
    }
}

fn little(bytes: &[u8]) -> usize {
    bytes.iter().rev().fold(0, |n, &b| n << 8 | usize::from(b))
}

/// Ends of the block's four parts.
pub fn parts(block: &[u8]) -> [usize; 4] {
    let number = |at| little(&block[at..at + 4]);
    let flags = block[0];
    if flags & 16 != 0 {
        // Ranges of consecutive keys: a row ordinal and a full key each.
        let (key, ranges) = (number(5), number(9));
        let end = 14 + ranges * (2 + key);
        return [14 + 2 * ranges, 14 + 2 * ranges, end, block.len()];
    }
    let (count, lengths, keys) = (number(1), number(5), number(9));
    let mut at = 13;
    let fixed = flags & 2 != 0;
    if fixed {
        while block[at] >= 128 {
            at += 1;
        }
        at += 1;
    }
    let direct = flags & 7 == 7;
    let stride = 4 + if direct { 0 } else { 4 } + if fixed { 0 } else { 4 };
    let restarts = at + count.div_ceil(16) * stride;
    let lengths = restarts + lengths;
    [restarts, lengths, lengths + keys, block.len()]
}

/// One Zstandard block's charges before its tables are shared out.
#[derive(Default)]
struct Charges {
    literal: [u64; 4],
    copy: [u64; 4],
    header: u64,
    huffman: u64,
    fse: u64,
}

struct Walk<'a> {
    block: &'a [u8],
    ends: [usize; 4],
    dictionary: &'a [u8],
    tables: Tables,
    defaults: &'a [Fse; 3],
    at: usize,
}

impl Walk<'_> {
    fn part(&self, at: usize) -> usize {
        self.ends.iter().position(|&end| at < end).expect("inside")
    }

    fn compressed(&mut self, data: &[u8], out: &mut Split) -> Charges {
        let mut charges = Charges::default();
        let mode = data[0] & 3;
        let format = (data[0] >> 2) & 3;
        let (header, literals, stored, streams) = if mode < 2 {
            let (len, shift) = [(1, 3), (2, 4), (1, 3), (3, 4)][usize::from(format)];
            let count = little(&data[..len]) >> shift;
            (len, count, if mode == 1 { 1 } else { count }, 1)
        } else {
            let (len, bits) = [(3, 10), (3, 10), (4, 14), (5, 18)][usize::from(format)];
            let word = little(&data[..len]) >> 4;
            let mask = (1 << bits) - 1;
            let streams = if format == 0 { 1 } else { 4 };
            (len, word & mask, word >> bits, streams)
        };
        let section = &data[header..header + stored];
        let mut described = 0;
        if mode >= 2 {
            out.literal_sections[usize::from(mode == 2)] += 1;
        }
        if mode == 2 {
            let (lengths, len) = huffman(section);
            self.tables.huffman = lengths;
            described = len;
        }
        charges.huffman = 8 * described as u64;
        charges.header = 8 * header as u64;
        let bytes = self.sequences(&data[header + stored..], literals, &mut charges, out);
        // The bits of each literal, and the streams they should fill.
        let cost = |byte: u8| match mode {
            0 => 8,
            1 => 0,
            _ => self.tables.huffman[usize::from(byte)],
        };
        for &(part, byte) in &bytes {
            let bits = u64::from(cost(byte));
            assert!(bits > 0 || mode == 1, "literal without a code");
            charges.literal[part] += bits;
            out.parts[part].literals += 1;
            out.parts[part].literal_bits += bits;
        }
        if mode == 1 {
            charges.header += 8;
        } else if mode >= 2 {
            let span = if streams == 1 {
                literals
            } else {
                literals.div_ceil(4)
            };
            let filled: usize = bytes
                .chunks(span)
                .map(|stream| {
                    let bits: u32 = stream.iter().map(|&(_, byte)| cost(byte)).sum();
                    bits as usize / 8 + 1
                })
                .sum();
            let jump = if streams == 4 { 6 } else { 0 };
            assert_eq!(filled + jump + described, stored, "literal streams");
            charges.header += 8 * (stored - described) as u64 - charges.literal.iter().sum::<u64>();
        }
        charges
    }

    /// Decodes the sequences and returns each literal with its part.
    fn sequences(
        &mut self,
        data: &[u8],
        literals: usize,
        charges: &mut Charges,
        out: &mut Split,
    ) -> Vec<(usize, u8)> {
        let mut bytes = Vec::with_capacity(literals);
        let (count, mut at) = match data[0] {
            n @ 0..=127 => (usize::from(n), 1),
            255 => (little(&data[1..3]) + 0x7f00, 3),
            n => ((usize::from(n) - 128) * 256 + usize::from(data[1]), 2),
        };
        if count > 0 {
            let modes = data[at];
            at += 1;
            charges.header += 8 * at as u64;
            let tables = at;
            for (i, shift) in [6, 4, 2].into_iter().enumerate() {
                let mode = (modes >> shift) & 3;
                match mode {
                    0 => self.tables.fse[i] = self.defaults[i].clone(),
                    1 => {
                        self.tables.fse[i] = Fse::single(data[at]);
                        at += 1;
                    }
                    2 => {
                        let (table, len) = Fse::read(&data[at..]);
                        self.tables.fse[i] = table;
                        at += len;
                    }
                    _ => {}
                }
                out.sequence_tables[usize::from(mode == 2)] += 1;
            }
            charges.fse = 8 * (at - tables) as u64;
            let stream = &data[at..];
            let mut input = Backward::new(stream);
            let padding = stream.len() as i64 * 8 - input.left;
            let before = input.left;
            let [ll, of, ml] = self.tables.fse.clone();
            let mut states = [input.read(ll.log), input.read(of.log), input.read(ml.log)];
            charges.header += (padding + before - input.left) as u64;
            for i in 0..count {
                let before = input.left;
                let codes = [
                    ll.states[states[0] as usize],
                    of.states[states[1] as usize],
                    ml.states[states[2] as usize],
                ];
                let offset = (1u32 << codes[1].0) + input.read(u32::from(codes[1].0));
                let extra = |code: u8, first: usize, add: u32, table: &[(u32, u32)]| {
                    let code = usize::from(code);
                    if code < first {
                        (code as u32 + add, 0)
                    } else {
                        table[code - first]
                    }
                };
                let (base, bits) = extra(codes[2].0, 32, 3, &COPY_BASE);
                let copy = (base + input.read(bits)) as usize;
                let (base, bits) = extra(codes[0].0, 16, 0, &LITERAL_BASE);
                let literal = (base + input.read(bits)) as usize;
                if i + 1 < count {
                    for (state, code) in [(0, codes[0]), (2, codes[2]), (1, codes[1])] {
                        states[state] = code.2 + input.read(code.1);
                    }
                }
                self.literals(literal, &mut bytes);
                let offset = self.offset(offset, literal == 0) as usize;
                let start = self.at;
                for _ in 0..copy {
                    let source = if offset <= self.at {
                        self.block[self.at - offset]
                    } else {
                        self.dictionary[self.dictionary.len() - (offset - self.at)]
                    };
                    assert_eq!(source, self.block[self.at], "copy");
                    self.at += 1;
                }
                let part = self.part(start);
                let bits = (before - input.left) as u64;
                let far = usize::from(offset > start);
                charges.copy[part] += bits;
                out.parts[part].copies[far] += 1;
                out.parts[part].copied[far] += copy as u64;
                out.parts[part].copy_bits[far] += bits;
            }
            assert_eq!(input.left, 0, "sequence stream");
        } else {
            charges.header += 8;
        }
        let rest = literals - bytes.len();
        self.literals(rest, &mut bytes);
        bytes
    }

    fn literals(&mut self, count: usize, out: &mut Vec<(usize, u8)>) {
        for _ in 0..count {
            out.push((self.part(self.at), self.block[self.at]));
            self.at += 1;
        }
    }

    /// Resolves a stored offset against the three most recent ones.
    fn offset(&mut self, stored: u32, no_literals: bool) -> u32 {
        let recent = &mut self.tables.offsets;
        if stored > 3 {
            *recent = [stored - 3, recent[0], recent[1]];
            return recent[0];
        }
        let index = stored as usize - 1 + usize::from(no_literals);
        let offset = if index == 3 {
            recent[0] - 1
        } else {
            recent[index]
        };
        match index {
            0 => {}
            1 => *recent = [offset, recent[0], recent[2]],
            _ => *recent = [offset, recent[0], recent[1]],
        }
        offset
    }
}

impl Split {
    /// Adds one frame, given with the headers its stored form implies.
    fn add(
        &mut self,
        frame: &[u8],
        block: &[u8],
        after_4: bool,
        dictionary: &Dictionary,
        defaults: &[Fse; 3],
    ) {
        let ends = parts(block);
        let mut walk = Walk {
            block,
            ends,
            dictionary: dictionary.content,
            tables: dictionary.tables.clone(),
            defaults,
            at: 0,
        };
        let mut rest = &frame[2..];
        let mut implied = 2;
        let mut bits = 0u64;
        let mut index = 0;
        let mut keys_apart = false;
        loop {
            let word = little(&rest[..3]);
            let (last, kind, size) = (word & 1 != 0, (word >> 1) & 3, word >> 3);
            let stored = if kind == 1 { 1 } else { size };
            let data = &rest[3..3 + stored];
            let start = walk.at;
            let mut charges = Charges::default();
            match kind {
                2 => charges = walk.compressed(data, self),
                _ => {
                    // Raw bytes count as literals; one repeated byte is free.
                    for _ in 0..size {
                        let part = walk.part(walk.at);
                        let cost = if kind == 0 { 8 } else { 0 };
                        self.parts[part].literals += 1;
                        self.parts[part].literal_bits += cost;
                        charges.literal[part] += cost;
                        walk.at += 1;
                    }
                    charges.header += if kind == 1 { 8 } else { 0 };
                }
            }
            // The run leaves out the last block's header if it is compressed,
            // and the first one's if that block holds just the keys.
            let split = index == 0
                && !last
                && kind != 1
                && block.len() <= 128 << 10
                && start == 0
                && walk.at == ends[2]
                && stored < 1 << 10;
            keys_apart |= split;
            if split || (last && kind == 2) {
                implied += 3;
            } else {
                charges.header += 24;
            }
            let share = |total: u64, bits: &[u64; 4]| {
                let sum: u64 = bits.iter().sum();
                bits.map(|b| match sum {
                    0 => 0.0,
                    _ => total as f64 * b as f64 / sum as f64,
                })
            };
            let huffman = share(charges.huffman, &charges.literal);
            let fse = share(charges.fse, &charges.copy);
            for (part, (h, f)) in self.parts.iter_mut().zip(huffman.into_iter().zip(fse)) {
                part.huffman_bits += h;
                part.fse_bits += f;
            }
            self.header_bits += charges.header as f64;
            if charges.copy.iter().sum::<u64>() == 0 {
                self.header_bits += charges.fse as f64;
            }
            bits += charges.header
                + charges.huffman
                + charges.fse
                + charges.literal.iter().sum::<u64>()
                + charges.copy.iter().sum::<u64>();
            rest = &rest[3 + stored..];
            index += 1;
            if last {
                break;
            }
        }
        assert!(rest.is_empty() && walk.at == block.len(), "whole frame");
        assert_eq!(bits, 8 * (frame.len() - implied) as u64, "all bits charged");
        let mut start = 0;
        for (part, end) in self.parts.iter_mut().zip(ends) {
            part.raw += (end - start) as u64;
            start = end;
        }
        let records = little(&block[1..5]) as u64;
        let raw = block.len() as u64;
        let stored = (frame.len() - implied + FRAME_HEADER) as u64;
        self.frames += 1;
        self.split_frames += u64::from(keys_apart);
        self.records += records;
        self.raw += raw;
        self.stored += stored;
        let class = match (keys_apart, records) {
            (true, _) => 0,
            (_, 4..) => 1,
            _ => 2,
        };
        for (total, n) in
            self.classes[class]
                .iter_mut()
                .zip([1, records, raw, stored, u64::from(after_4)])
        {
            *total += n;
        }
    }
}

/// Splits every `step`-th frame of `segments`, starting with the first.
pub fn split<'a>(segments: impl Iterator<Item = &'a SegmentSample>, step: usize) -> Split {
    let defaults = defaults();
    let mut out = Split::default();
    let mut ordinal = 0usize;
    for segment in segments {
        let dictionary = Dictionary::read(&segment.dictionary);
        let mut after_4 = false;
        for (frame, block) in segment.frames.iter().zip(&segment.blocks) {
            if ordinal.is_multiple_of(step) {
                out.add(frame, block, after_4, &dictionary, &defaults);
            }
            after_4 = little(&block[1..5]) >= 4;
            ordinal += 1;
        }
    }
    out
}
