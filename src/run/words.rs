//! A value starts with its original length, or zero followed by literal bytes.
//! Codes 2 and up name a dictionary word (text and a number spelling).
//! Code 0 spells one word inline. Code 1 repeats a row of words, with a
//! constant, stride, delta stream or absolute stream for each number.
//! No history crosses a value boundary.

use super::MAX_DICTIONARY;
use crate::block::{
    MAX_VALUE_LEN,
    varint::{encoded_len as len, read, write as put},
};

// Gap bytes followed by one number. Kind is also a spelling instruction.
const END: u8 = 0;
const INT: u8 = 1;
const DATE: u8 = 2;
const KEY: u8 = 32;
#[derive(Clone, Copy, Hash, Eq, PartialEq, Ord, PartialOrd)]
struct Word<'a> {
    gap: &'a [u8],
    kind: u8,
}
#[derive(Clone, Copy)]
struct Token<'a> {
    word: Word<'a>,
    n: u64,
}
fn digits(s: &[u8]) -> Option<u64> {
    s.iter().try_fold(0u64, |v, &b| {
        v.checked_mul(10)?.checked_add((b - b'0') as u64)
    })
}
fn calendar(s: &[u8], y: u32) -> Option<u64> {
    if s.len() < 10
        || s[4] != b'-'
        || s[7] != b'-'
        || !s[5..7].iter().chain(&s[8..10]).all(u8::is_ascii_digit)
    {
        return None;
    }
    let m = digits(&s[5..7])? as u32;
    let d = digits(&s[8..10])? as u32;
    let leap = y.is_multiple_of(4) && (!y.is_multiple_of(100) || y.is_multiple_of(400));
    if y == 0
        || m == 0
        || m > 12
        || d == 0
        || d > [31, 28 + leap as u32, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m as usize - 1]
    {
        return None;
    }
    // Start the year in March so that the extra day ends the year.
    let y = y - u32::from(m <= 2);
    let m = if m <= 2 { m + 9 } else { m - 3 };
    Some((365 * y + y / 4 - y / 100 + y / 400 + (153 * m + 2) / 5 + d - 1) as u64)
}
fn ymd(n: u32) -> (u32, u32, u32) {
    let cycle = n / 146097;
    let n = n % 146097;
    let y = (n - n / 1460 + n / 36524 - n / 146096) / 365;
    let d = n - (365 * y + y / 4 - y / 100);
    let m = (5 * d + 2) / 153;
    (
        cycle * 400 + y + u32::from(m >= 10),
        if m < 10 { m + 3 } else { m - 9 },
        d - (153 * m + 2) / 5 + 1,
    )
}
fn count(s: &[u8]) -> usize {
    s.iter().take_while(|b| b.is_ascii_digit()).count()
}
/// Start at the end of any verified gap. An unrepresentable number
/// extends the gap, so the actual spelling can still differ.
#[inline(always)]
fn token<'a>(key: &[u8], rest: &mut &'a [u8], mut i: usize) -> Token<'a> {
    let s = *rest;
    while i < s.len() {
        if !s[i].is_ascii_digit() {
            // Test eight lanes for 48..58. Clearing the high bits first
            // prevents carries between bytes, including for binary data.
            if let Some(bytes) = s[i..].first_chunk::<8>() {
                let x = u64::from_le_bytes(*bytes);
                let high = 0x8080808080808080;
                let lo = x & !high;
                let digits = (lo + 0x5050505050505050) & !(lo + 0x4646464646464646) & !x & high;
                i += digits.trailing_zeros() as usize / 8;
                continue;
            }
            i += 1;
            continue;
        }
        // Accept one or two decimal places with a single integer digit
        // without scanning either part twice.
        if let [whole, b'.', a, b, c, ..] = s[i..]
            && a.is_ascii_digit()
            && (!b.is_ascii_digit() || b != b'0' && !c.is_ascii_digit())
        {
            let mut n = u64::from(whole - b'0') * 100 + u64::from(a - b'0') * 10;
            if b.is_ascii_digit() {
                n += u64::from(b - b'0');
            }
            *rest = &s[i + 3 + usize::from(b.is_ascii_digit())..];
            return Token {
                word: Word {
                    gap: &s[..i],
                    kind: DATE + 2,
                },
                n,
            };
        }
        let start = i;
        let mut v = u64::from(s[i] - b'0');
        i += 1;
        while let Some(&b) = s.get(i)
            && b.is_ascii_digit()
        {
            v = v.wrapping_mul(10).wrapping_add(u64::from(b - b'0'));
            i += 1;
        }
        let width = i - start;
        let t = &s[start..i];
        let (kind, n) = if width == 4
            && let Some(day) = calendar(&s[start..], v as u32)
        {
            i = start + 10;
            (DATE, day)
        } else {
            if width > 1 && t[0] == b'0' {
                continue;
            }
            // Only a full-width integer can have wrapped.
            if width > u64::MAX.ilog10() as usize && digits(t).is_none() {
                continue;
            }
            let frac = if s.get(i) == Some(&b'.') {
                count(&s[i + 1..])
            } else {
                0
            };
            if frac != 0 {
                let f = &s[i + 1..i + 1 + frac];
                i += 1 + frac;
                let scale = frac.next_multiple_of(2);
                if scale > u64::MAX.ilog10() as usize || frac > 1 && f.last() == Some(&b'0') {
                    continue;
                }
                let fraction = digits(f).expect("at most eighteen digits")
                    * if scale == frac { 1 } else { 10 };
                let Some(x) = v
                    .checked_mul(if scale == 2 {
                        100
                    } else {
                        10u64.pow(scale as u32)
                    })
                    .and_then(|x| x.checked_add(fraction))
                else {
                    continue;
                };
                (DATE + scale as u8, x)
            } else if key.starts_with(t) && !key.get(width).is_some_and(u8::is_ascii_digit) {
                (KEY + 2 * width as u8, 0)
            } else if key.ends_with(t)
                && !key
                    .get(key.len().wrapping_sub(width + 1))
                    .is_some_and(u8::is_ascii_digit)
            {
                (KEY + 2 * width as u8 + 1, 0)
            } else {
                (INT, v)
            }
        };
        *rest = &s[i..];
        return Token {
            word: Word {
                gap: &s[..start],
                kind,
            },
            n,
        };
    }
    *rest = &[];
    Token {
        word: Word { gap: s, kind: END },
        n: 0,
    }
}
fn diff(x: u64, prev: u64) -> u64 {
    let d = x.wrapping_sub(prev) as i64;
    ((d << 1) ^ (d >> 63)) as u64
}
fn step(n: u64) -> u64 {
    (n >> 1) ^ (0u64.wrapping_sub(n & 1))
}
const PAIRS: [[u8; 2]; 100] = {
    let mut a = [[0; 2]; 100];
    let mut i = 0;
    while i < 100 {
        a[i] = [b'0' + i as u8 / 10, b'0' + i as u8 % 10];
        i += 1;
    }
    a
};
#[inline(always)]
fn pair(x: u64) -> [u8; 2] {
    PAIRS[x as usize]
}
#[inline]
fn date(n: u64) -> [u8; 10] {
    let (y, m, d) = ymd(n as u32);
    let [a, b] = pair((y / 100) as u64);
    let [c, e] = pair((y % 100) as u64);
    let [f, g] = pair(m as u64);
    let [h, i] = pair(d as u64);
    [a, b, c, e, b'-', f, g, b'-', h, i]
}
// One 128-bit copy for short spellings. The next field overwrites any
// extra bytes, and unpack discards the spare space after the last field.
const COPY: usize = 16;

struct Output<'a> {
    buf: &'a mut [u8],
    at: usize,
}

impl Output<'_> {
    #[inline(always)]
    fn copy(&mut self, src: &[u8], len: usize) {
        let dst = &mut self.buf[self.at..];
        if len <= COPY
            && let Some(chunk) = src.first_chunk::<COPY>()
        {
            dst[..COPY].copy_from_slice(chunk);
        } else {
            dst[..len].copy_from_slice(&src[..len]);
        }
        self.at += len;
    }

    #[inline(always)]
    fn extend_from_slice(&mut self, bytes: &[u8]) {
        self.buf[self.at..self.at + bytes.len()].copy_from_slice(bytes);
        self.at += bytes.len();
    }

    fn push(&mut self, byte: u8) {
        self.buf[self.at] = byte;
        self.at += 1;
    }

    fn repeat(&mut self, start: usize, len: usize) {
        self.buf.copy_within(start..start + len, self.at);
        self.at += len;
    }
}

#[inline(always)]
fn integer(out: &mut Output<'_>, mut x: u64) {
    if x < 10 {
        out.push(b'0' + x as u8);
        return;
    }
    if x < 100 {
        out.extend_from_slice(&pair(x));
        return;
    }
    let mut a = [0; 20 + COPY];
    let mut p = 20;
    while x >= 100 {
        p -= 2;
        a[p..p + 2].copy_from_slice(&pair(x % 100));
        x /= 100;
    }
    if x >= 10 {
        p -= 2;
        a[p..p + 2].copy_from_slice(&pair(x))
    } else {
        p -= 1;
        a[p] = b'0' + x as u8
    }
    out.copy(&a[p..], 20 - p);
}
#[inline(always)]
fn hundredths(out: &mut Output<'_>, n: u64) {
    let [a, b] = pair(n % 100);
    if n < 1000 {
        out.extend_from_slice(&[b'0' + (n / 100) as u8, b'.', a])
    } else {
        integer(out, n / 100);
        out.extend_from_slice(&[b'.', a])
    }
    if b != b'0' {
        out.push(b)
    }
}
#[inline]
fn decimal(out: &mut Output<'_>, n: u64, w: u8) {
    if w == 2 {
        hundredths(out, n);
        return;
    }
    let q = 10u64.pow(w as u32);
    integer(out, n / q);
    let mut n = n % q;
    let mut a = [0; 20];
    a[0] = b'.';
    let mut p = w as usize;
    while p > 1 {
        a[p - 1..=p].copy_from_slice(&pair(n % 100));
        n /= 100;
        p -= 2
    }
    if p == 1 {
        a[1] = b'0' + n as u8
    }
    let mut end = w as usize;
    while end > 1 && a[end] == b'0' {
        end -= 1
    }
    out.extend_from_slice(&a[..=end])
}

fn hash(w: Word) -> usize {
    let mut h = w.kind as u64;
    let (chunks, tail) = w.gap.as_chunks::<8>();
    for chunk in chunks {
        h = (h.rotate_left(23) ^ u64::from_le_bytes(*chunk)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
    let mut end = [0; 8];
    end[..tail.len()].copy_from_slice(tail);
    h = (h.rotate_left(23) ^ u64::from_le_bytes(end)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (h ^ (h >> 29)) as usize
}

fn literal(out: &mut Vec<u8>, w: Word) {
    out.push(w.kind);
    put(out, w.gap.len() as u64);
    out.extend_from_slice(w.gap);
}

/// Reads of already verified frames need only stay within the slice.
#[inline(always)]
fn take<const CHECK: bool>(s: &mut &[u8]) -> Option<u64> {
    if CHECK {
        return read(s).ok();
    }
    let first = *s.split_off_first()?;
    if first < 128 {
        return Some(first as u64);
    }
    let mut n = (first & 127) as u64;
    for shift in (7..64).step_by(7) {
        let b = *s.split_off_first()?;
        n |= ((b & 127) as u64) << shift;
        if b < 128 {
            return Some(n);
        }
    }
    None
}

fn number(s: &mut &[u8]) -> Option<usize> {
    usize::try_from(read(s).ok()?).ok()
}

/// Keep the rest of the input available for a fixed-width copy, even
/// when the text itself is shorter. Only the prefix belongs to the word.
#[derive(Clone, Copy)]
struct Spelling<'a> {
    rest: &'a [u8],
    len: u32,
    kind: u8,
}

impl<'a> Spelling<'a> {
    fn word(self) -> Word<'a> {
        Word {
            gap: &self.rest[..self.len as usize],
            kind: self.kind,
        }
    }
}

#[inline]
fn parse<'a>(s: &mut &'a [u8]) -> Option<Spelling<'a>> {
    let kind = *s.split_off_first()?;
    let size = number(s)?;
    let rest = *s;
    s.split_off(..size)?;
    match kind {
        END if size == 0 => None,
        0..=21 | 34..=73 => Some(Spelling {
            kind,
            rest,
            len: size.try_into().ok()?,
        }),
        _ => None,
    }
}

/// The checkpoint stores just the ordered spellings. Both indexes are
/// rebuilt from those bytes, also when learning a new dictionary.
pub(crate) struct Words {
    pub(crate) bytes: Box<[u8]>,
    spans: Box<[u64]>,
    slots: Box<[u16]>,
}

impl Words {
    pub(crate) fn learn<'a>(rows: impl Iterator<Item = (&'a [u8], &'a [u8])>) -> Option<Self> {
        Self::grow(None, rows)
    }

    /// Preserve every old code until the list runs out of room. A new
    /// list still has to beat the incumbent on the held-out rows.
    pub(crate) fn grow<'a>(
        base: Option<&Self>,
        rows: impl Iterator<Item = (&'a [u8], &'a [u8])>,
    ) -> Option<Self> {
        let mut freq = std::collections::HashMap::new();
        for (key, mut value) in rows {
            while !value.is_empty() {
                let t = token(key, &mut value, 0);
                if freq.len() < u16::MAX as usize {
                    *freq.entry(t.word).or_insert(0usize) += 1;
                } else if let Some(n) = freq.get_mut(&t.word) {
                    *n += 1;
                }
            }
        }
        let mut ranked: Vec<_> = freq.into_iter().filter(|&(_, n)| n > 1).collect();
        ranked.sort_unstable_by_key(|&(w, n)| (std::cmp::Reverse(n), w));
        let mut base = base;
        loop {
            let mut bytes = base.map_or_else(Vec::new, |w| w.bytes.to_vec());
            let mut id = base.map_or(0, |w| w.spans.len()) as u64 + 2;
            let mut full = false;
            for &(w, n) in &ranked {
                let cost = 1 + len(w.gap.len() as u64) + w.gap.len();
                if cost + len(id) * n >= (cost + 1) * n
                    || base.is_some_and(|old| old.slots[old.slot(w, hash(w))] != 0)
                {
                    continue;
                }
                if id > u16::MAX as u64 || bytes.len() + cost > MAX_DICTIONARY {
                    full = true;
                    continue;
                }
                literal(&mut bytes, w);
                id += 1;
            }
            if full && base.is_some_and(|old| bytes.len() == old.bytes.len()) {
                base = None;
                continue;
            }
            return Self::open(&bytes);
        }
    }

    pub(crate) fn open(bytes: &[u8]) -> Option<Self> {
        if bytes.is_empty() || bytes.len() > MAX_DICTIONARY {
            return None;
        }
        let mut s = bytes;
        let mut spans = vec![];
        while !s.is_empty() {
            let word = parse(&mut s)?;
            let offset = bytes.len() - word.rest.len();
            if spans.len() >= u16::MAX as usize - 1 {
                return None;
            }
            // One load gives the text offset, length and spelling kind.
            const { assert!(MAX_DICTIONARY < 1 << 24) };
            spans.push((offset as u64) << 32 | u64::from(word.len) << 8 | u64::from(word.kind));
        }
        let mut words = Self {
            bytes: bytes.into(),
            slots: vec![0; (spans.len() * 2).next_power_of_two()].into(),
            spans: spans.into(),
        };
        for i in 0..words.spans.len() {
            let w = words.word(i);
            let slot = words.slot(w, hash(w));
            if words.slots[slot] != 0 {
                return None;
            }
            words.slots[slot] = (i + 2) as u16;
        }
        Some(words)
    }

    pub(crate) fn memory(&self) -> usize {
        self.bytes.len() + size_of_val(&*self.spans) + size_of_val(&*self.slots)
    }

    #[inline]
    fn spelling(&self, i: usize) -> Spelling<'_> {
        let span = self.spans[i];
        Spelling {
            rest: &self.bytes[(span >> 32) as usize..],
            len: (span as u32) >> 8,
            kind: span as u8,
        }
    }

    fn word(&self, i: usize) -> Word<'_> {
        self.spelling(i).word()
    }

    fn slot(&self, w: Word, h: usize) -> usize {
        let mask = self.slots.len() - 1;
        let mut slot = h & mask;
        while self.slots[slot] != 0 && self.word(self.slots[slot] as usize - 2) != w {
            slot = (slot + 1) & mask;
        }
        slot
    }
}

// Keep one small window of tokens even for a value of many mebibytes.
// A group has at most one machine-independent bit mask's worth of fields.
const WIDTH: usize = u64::BITS as usize;
const WINDOW: usize = super::SAMPLE_CHUNK / size_of::<Part>();
#[derive(Clone, Copy)]
struct Part {
    n: u64,
    start: u32,
    end: u32,
    id: u16,
    next: u16,
    kind: u8,
}
impl Part {
    fn spelling<'a>(&self, v: &'a [u8]) -> Word<'a> {
        Word {
            gap: &v[self.start as usize..self.end as usize],
            kind: self.kind,
        }
    }
    fn same(&self, other: &Self, v: &[u8]) -> bool {
        self.id == other.id && (self.id != 0 || self.spelling(v) == other.spelling(v))
    }
    fn emit(&self, out: &mut Vec<u8>, v: &[u8]) {
        put(out, self.id as u64);
        if self.id == 0 {
            literal(out, self.spelling(v));
        }
    }
    fn single(&self, out: &mut Vec<u8>, v: &[u8]) {
        self.emit(out, v);
        if numeric(self.kind) {
            put(out, self.n);
        }
    }
}
fn numeric(kind: u8) -> bool {
    kind > END && kind < KEY
}

#[derive(Default)]
pub(crate) struct Packer {
    parts: Vec<Part>,
    // One prediction per low byte of the preceding code. The first
    // code uses slot zero. A miss only costs an ordinary lookup.
    follows: Vec<u16>,
    pub(crate) out: Vec<u8>,
    pub(crate) render: usize,
}

impl Packer {
    pub(crate) fn capacity(&self) -> usize {
        self.parts.capacity() * size_of::<Part>()
            + self.out.capacity()
            + self.follows.capacity() * size_of::<u16>()
    }

    pub(crate) fn pack(&mut self, words: &Words, key: &[u8], v: &[u8]) -> &[u8] {
        self.encode::<false>(words, key, v)
    }

    pub(crate) fn encode<const SCORE: bool>(
        &mut self,
        words: &Words,
        key: &[u8],
        v: &[u8],
    ) -> &[u8] {
        self.out.clear();
        self.render = 0;
        if v.is_empty() {
            return &self.out;
        }
        put(&mut self.out, v.len() as u64);
        if self.follows.is_empty() {
            self.follows.resize(256, 0);
        }
        let mut previous = 0;
        let mut last = [0u16; 256];
        let mut rest = v;
        while !rest.is_empty() && self.out.len() < v.len() {
            if self.parts.len() == WINDOW {
                self.flush(v);
                last.fill(0);
            }
            let guess = self.follows[previous];
            let index = (guess as usize).wrapping_sub(2);
            let prediction = (index < words.spans.len())
                .then(|| words.word(index))
                .filter(|w| {
                    rest.get(w.gap.len()).is_some_and(u8::is_ascii_digit) && rest.starts_with(w.gap)
                });
            let skip = prediction.map_or(0, |w| w.gap.len());
            let t = token(key, &mut rest, skip);
            let (slot, id) =
                if prediction.is_some_and(|w| w.kind == t.word.kind && skip == t.word.gap.len()) {
                    (guess as u8, guess)
                } else {
                    let h = hash(t.word);
                    let id = words.slots[words.slot(t.word, h)];
                    self.follows[previous] = id;
                    (if id == 0 { h as u8 } else { id as u8 }, id)
                };
            previous = id as u8 as usize;
            if SCORE {
                // The renderer writes digits in pairs. A word needs a
                // lookup, or a kind and length when spelled inline.
                self.render += 1
                    + 2 * usize::from(id == 0)
                    + match t.word.kind {
                        END => 0,
                        DATE => 4,
                        KEY.. => 1,
                        _ => 1 + t.n.checked_ilog10().unwrap_or(0) as usize / 2,
                    };
            }
            let start = t.word.gap.as_ptr() as usize - v.as_ptr() as usize;
            let part = Part {
                n: t.n,
                start: start as u32,
                end: (start + t.word.gap.len()) as u32,
                id,
                next: 0,
                kind: t.word.kind,
            };
            let i = self.parts.len();
            let prev = std::mem::replace(&mut last[slot as usize], (i + 1) as u16);
            if prev != 0 {
                let j = prev as usize - 1;
                if i - j <= WIDTH && self.parts[j].same(&part, v) {
                    self.parts[j].next = (i - j) as u16;
                }
            }
            self.parts.push(part);
        }
        if self.out.len() < v.len() {
            self.flush(v);
        } else {
            self.parts.clear();
        }
        if self.out.len() >= v.len() {
            self.out.clear();
            self.render = 0;
            self.out.reserve_exact(v.len() + 1);
            self.out.push(0);
            self.out.extend_from_slice(v);
        }
        &self.out
    }

    fn flush(&mut self, v: &[u8]) {
        let mut a = &self.parts[..];
        let out = &mut self.out;
        while !a.is_empty() {
            let w = a[0].next as usize;
            let mut end = w;
            while w != 0
                && end + w <= a.len()
                && a[end..end + w].iter().zip(a).all(|(x, y)| x.same(y, v))
            {
                end += w;
            }
            if end == w {
                a[0].single(out, v);
                a = &a[1..];
                continue;
            }
            let start = out.len();
            group(out, v, &a[..end], w);
            // A stream of numbers pays at least one byte each in
            // addition to the word IDs when written as singles.
            if out.len() - start >= end
                && (end < 2 * w + 3 || !a[..w].iter().all(|t| numeric(t.kind)))
            {
                let group = out.len();
                for part in &a[..end] {
                    part.single(out, v);
                }
                let singles = out.len() - group;
                if singles < group - start {
                    out.copy_within(group.., start);
                    out.truncate(start + singles);
                } else {
                    out.truncate(group);
                }
            }
            a = &a[end..];
        }
        self.parts.clear();
    }
}
fn group(out: &mut Vec<u8>, v: &[u8], a: &[Part], width: usize) {
    put(out, 1);
    put(out, width as u64);
    put(out, (a.len() / width) as u64);
    let mut modes = [0; WIDTH];
    for j in 0..width {
        let t = a[j];
        t.emit(out, v);
        let mut mode = 0;
        if numeric(t.kind) {
            let stride = diff(a[j + width].n, t.n);
            let (mut progression, mut absolute, mut delta, mut prev) = (true, 0, 0, t.n);
            for x in a[j + width..].iter().step_by(width) {
                let d = diff(x.n, prev);
                progression &= d == stride;
                delta += len(d);
                absolute += len(x.n);
                prev = x.n;
            }
            mode = if progression && stride == 0 {
                0
            } else if progression && len(stride) <= absolute.min(delta) {
                1
            } else if delta < absolute {
                2
            } else {
                3
            };
            out.push(mode);
            put(out, t.n);
            if mode == 1 {
                put(out, stride)
            }
        }
        modes[j] = mode;
    }
    if modes[..width].iter().all(|m| *m < 2) {
        return;
    }
    for (i, &mode) in (width..a.len()).zip(modes[..width].iter().cycle()) {
        match mode {
            2 => put(out, diff(a[i].n, a[i - width].n)),
            3 => put(out, a[i].n),
            _ => (),
        }
    }
}

#[derive(Clone, Copy)]
struct Field<'a> {
    spelling: Spelling<'a>,
    mode: u8,
    n: u64,
    stride: u64,
    end: usize,
}

impl Field<'_> {
    #[inline(always)]
    fn write<const CHECK: bool>(
        &self,
        key: &[u8],
        out: &mut Output<'_>,
        left: &mut usize,
    ) -> Option<()> {
        let n = self.n;
        let k = self.spelling.kind;
        let len = self.spelling.len as usize;
        if CHECK {
            let digits = |x: u64| x.checked_ilog10().unwrap_or(0) as usize + 1;
            let suffix = match k {
                END => 0,
                INT => digits(n),
                DATE => {
                    if !(1..=9999).contains(&ymd(u32::try_from(n).ok()?).0) {
                        return None;
                    }
                    10
                }
                KEY.. => {
                    let width = ((k - KEY) / 2) as usize;
                    if width > key.len() {
                        return None;
                    }
                    width
                }
                _ => {
                    // As in decimal(), keep at least one digit on each side
                    // of the point and trim only trailing fractional zeros.
                    let scale = (k - DATE) as usize;
                    let mut value = n;
                    let mut trim = 0;
                    while trim + 1 < scale && value.is_multiple_of(10) {
                        value /= 10;
                        trim += 1;
                    }
                    digits(n).max(scale + 1) + 1 - trim
                }
            };
            *left = left.checked_sub(len)?.checked_sub(suffix)?;
            return Some(());
        }
        out.copy(self.spelling.rest, len);
        match k {
            END => (),
            INT => integer(out, n),
            DATE => out.extend_from_slice(&date(n)),
            KEY.. => {
                let w = ((k - KEY) / 2) as usize;
                out.extend_from_slice(if k.is_multiple_of(2) {
                    &key[..w]
                } else {
                    &key[key.len() - w..]
                });
            }
            _ => decimal(out, n, k - DATE),
        }
        Some(())
    }
}

/// Emit runs of small decimals together. For fixed-width progressions
/// copy the first row and change just the varying digits.
fn repeat(
    out: &mut Output<'_>,
    fields: &mut [Field],
    s: &mut &[u8],
    start: usize,
    count: usize,
) -> Option<bool> {
    let bytes = out.at - start;
    if let [f] = fields
        && let [sep] = f.spelling.word().gap
        && f.spelling.kind == DATE + 2
        && f.mode == 3
    {
        for _ in 0..count {
            let n = take::<false>(s)?;
            if n < 1000 {
                let [a, b] = pair(n % 100);
                let fragment = [*sep, b'0' + (n / 100) as u8, b'.', a, b];
                out.extend_from_slice(&fragment[..4 + usize::from(b != b'0')]);
            } else {
                out.push(*sep);
                hundredths(out, n)
            }
        }
        return Some(true);
    }
    // A monotone integer progression with endpoints of equal width cannot
    // change width. Check endpoints in a wider domain to exclude wrapping.
    if fields.iter().all(|f| {
        if f.mode == 0 {
            return true;
        }
        if f.mode != 1 {
            return false;
        }
        if f.spelling.kind == DATE {
            return true;
        }
        if f.spelling.kind != INT {
            return false;
        }
        let end = f.n as i128 + (f.stride as i64 as i128) * count as i128;
        (0..=u64::MAX as i128).contains(&end)
            && f.n.checked_ilog10() == (end as u64).checked_ilog10()
    }) {
        for _ in 0..count {
            let p = out.at;
            out.repeat(start, bytes);
            for f in fields.iter_mut().filter(|f| f.mode != 0) {
                f.n = f.n.wrapping_add(f.stride);
                let mut j = p + f.end;
                if f.spelling.kind == DATE {
                    out.buf[j - 10..j].copy_from_slice(&date(f.n))
                } else {
                    let mut n = f.n;
                    while n >= 100 {
                        out.buf[j - 2..j].copy_from_slice(&pair(n % 100));
                        j -= 2;
                        n /= 100
                    }
                    if n < 10 {
                        out.buf[j - 1] = b'0' + n as u8
                    } else {
                        out.buf[j - 2..j].copy_from_slice(&pair(n))
                    }
                }
            }
        }
        return Some(true);
    }
    Some(false)
}

/// Logical length of a value produced by the packer or checked at opening.
pub(crate) fn original(mut s: &[u8]) -> usize {
    match s.first() {
        None => 0,
        Some(0) => s.len() - 1,
        _ => number(&mut s).expect("checked value length"),
    }
}

impl Words {
    /// The old list is a prefix of this one, so its codes still work.
    /// Copy unchanged spans around newly known inline words, leaving
    /// `out` empty if the input can be copied as is. Only values kept
    /// whole need the packer again.
    pub(crate) fn recode<'a>(&'a self, mut s: &'a [u8], out: &mut Vec<u8>) -> bool {
        out.clear();
        let mut pending = s;
        if s.is_empty() {
            return true;
        }
        if take::<false>(&mut s) == Some(0) {
            return false;
        }
        while !s.is_empty() {
            let first = take::<false>(&mut s).expect("checked code");
            let group = first == 1;
            let (width, count) = if group {
                (
                    take::<false>(&mut s).expect("checked width"),
                    take::<false>(&mut s).expect("checked count"),
                )
            } else {
                (1, 1)
            };
            let mut varying = 0;
            for _ in 0..width {
                let id = if group {
                    take::<false>(&mut s).expect("checked code")
                } else {
                    first
                };
                let before = s;
                let f = self
                    .field::<false>(&mut s, id as usize, group)
                    .expect("checked field");
                if id == 0 {
                    let word = f.spelling.word();
                    let code = self.slots[self.slot(word, hash(word))];
                    if code != 0 {
                        // Replace only the zero, kind, gap length and gap.
                        // A code is at most three bytes, no longer than
                        // even the shortest inline spelling.
                        out.extend_from_slice(&pending[..pending.len() - before.len() - 1]);
                        put(out, u64::from(code));
                        let n = word.gap.len();
                        pending = &before[1 + len(n as u64) + n..];
                    }
                }
                varying += u64::from(f.mode >= 2);
            }
            // Only differences and absolute numbers have a tail.
            for _ in 0..varying * (count - 1) {
                take::<false>(&mut s).expect("checked number");
            }
        }
        if !out.is_empty() {
            out.extend_from_slice(pending);
        }
        true
    }

    /// Count reconstructed bytes without allocating the declared size.
    /// Each spelling consumes at least one output byte.
    #[cfg(test)]
    pub(crate) fn validate(&self, key: &[u8], s: &[u8]) -> Option<usize> {
        self.decode::<true>(key, s, &mut Vec::new())
    }

    pub(crate) fn unpack(&self, key: &[u8], s: &[u8], out: &mut Vec<u8>) {
        let size = self.decode::<false>(key, s, out).expect("checked value");
        out.truncate(size);
    }

    fn decode<'a, const CHECK: bool>(
        &'a self,
        key: &[u8],
        mut s: &'a [u8],
        out: &mut Vec<u8>,
    ) -> Option<usize> {
        if s.is_empty() {
            return Some(0);
        }
        let size = usize::try_from(take::<CHECK>(&mut s)?).ok()?;
        if size == 0 {
            if CHECK {
                return (s.len() <= MAX_VALUE_LEN).then_some(s.len());
            }
            out.clear();
            out.extend_from_slice(s);
            return Some(s.len());
        }
        if CHECK {
            if size > MAX_VALUE_LEN || size <= s.len() + len(size as u64) {
                return None;
            }
        } else {
            out.reserve_exact((size + COPY).saturating_sub(out.len()));
            out.resize(size + COPY, 0);
        }
        let out = &mut Output { buf: out, at: 0 };
        let mut left = size;
        let mut fields = [Field {
            spelling: Spelling {
                kind: END,
                rest: &[],
                len: 0,
            },
            mode: 0,
            n: 0,
            stride: 0,
            end: 0,
        }; WIDTH];
        while !s.is_empty() {
            let id = usize::try_from(take::<CHECK>(&mut s)?).ok()?;
            if id != 1 {
                let f = self.field::<CHECK>(&mut s, id, false)?;
                f.write::<CHECK>(key, out, &mut left)?;
                continue;
            }
            let width = usize::try_from(take::<CHECK>(&mut s)?).ok()?;
            let count = usize::try_from(take::<CHECK>(&mut s)?).ok()?;
            if CHECK && (width == 0 || count < 2 || count > left / width) {
                return None;
            }
            let row = fields.get_mut(..width)?;
            let start = out.at;
            let before = left;
            let mut constant = true;
            for f in row.iter_mut() {
                let id = usize::try_from(take::<CHECK>(&mut s)?).ok()?;
                *f = self.field::<CHECK>(&mut s, id, true)?;
                constant &= f.mode == 0;
                f.write::<CHECK>(key, out, &mut left)?;
                if !CHECK {
                    f.end = out.at - start;
                }
            }
            if constant {
                if CHECK {
                    left = left.checked_sub((before - left).checked_mul(count - 1)?)?;
                } else {
                    let mut remaining = (out.at - start) * (count - 1);
                    while remaining > 0 {
                        let n = remaining.min(out.at - start);
                        out.repeat(start, n);
                        remaining -= n;
                    }
                }
            } else if !CHECK && repeat(out, row, &mut s, start, count - 1)? {
                continue;
            } else {
                for _ in 1..count {
                    for f in row.iter_mut() {
                        f.n = match f.mode {
                            0 => f.n,
                            1 => f.n.wrapping_add(f.stride),
                            2 => f.n.wrapping_add(step(take::<CHECK>(&mut s)?)),
                            _ => take::<CHECK>(&mut s)?,
                        };
                        f.write::<CHECK>(key, out, &mut left)?;
                    }
                }
            }
        }
        (if CHECK { left == 0 } else { out.at == size }).then_some(size)
    }

    #[inline(always)]
    fn field<'a, const CHECK: bool>(
        &'a self,
        s: &mut &'a [u8],
        id: usize,
        group: bool,
    ) -> Option<Field<'a>> {
        let word = match id {
            0 => parse(s)?,
            1 => return None,
            _ if id - 2 < self.spans.len() => self.spelling(id - 2),
            _ => return None,
        };
        let mut f = Field {
            spelling: word,
            mode: 0,
            n: 0,
            stride: 0,
            end: 0,
        };
        if numeric(word.kind) {
            if group {
                f.mode = *s.split_off_first()?;
                if CHECK && f.mode > 3 {
                    return None;
                }
            }
            f.n = take::<CHECK>(s)?;
            if f.mode == 1 {
                f.stride = step(take::<CHECK>(s)?);
            }
        }
        Some(f)
    }
}

#[cfg(test)]
#[path = "tests/words.rs"]
mod tests;
