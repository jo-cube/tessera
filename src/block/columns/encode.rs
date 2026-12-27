//! Compare successive rows against a group's first value. Delimiters only
//! suggest boundaries. Every byte outside a field must match literally.
use super::*;
use crate::block::common_prefix_len;

type Row<'a> = (&'a [u8], &'a [u8]);

fn put(b: &mut Vec<u8>, n: usize) {
    b.extend_from_slice(&(n as u16).to_le_bytes())
}

fn literal(b: &mut Vec<u8>, s: &[u8]) {
    put(b, s.len());
    b.extend_from_slice(s)
}

struct Hole<'a> {
    a: usize,
    z: usize,
    values: Vec<&'a [u8]>,
}
struct Group<'a> {
    text: &'a [u8],
    keys: Vec<&'a [u8]>,
    holes: Vec<Hole<'a>>,
}
// Delimiters are only a heuristic. The encoder must match all remaining bytes.
fn end(x: &[u8], delim: u8) -> Option<usize> {
    x.iter().position(|&c| c == delim)
}
fn delimiter(c: u8) -> bool {
    matches!(c, b'"' | b',' | b']' | b'}')
}
fn field(text: &[u8], from: usize, at: usize, stop: usize) -> Option<(usize, usize)> {
    let mut a = at;
    while a > from {
        let c = text[a - 1];
        if c == b'"' || c == b',' || c == b'[' || (c == b':' && a >= 2 && text[a - 2] == b'"') {
            break;
        }
        a -= 1;
    }
    if a == from || at >= stop {
        return None;
    }
    let q = text[a - 1] == b'"';
    let z = at
        + text[at..stop]
            .iter()
            .position(|&c| if q { c == b'"' } else { delimiter(c) })?;
    if q && text.get(z + 1) == Some(&b':') {
        return None;
    }
    Some((a, z))
}
impl<'a> Group<'a> {
    fn new((k, v): Row<'a>) -> Self {
        Self {
            text: v,
            keys: vec![k],
            holes: vec![],
        }
    }
    fn accept(&mut self, (k, mut v): Row<'a>) -> Option<()> {
        let mut i = 0;
        let mut at = 0;
        let text = self.text;
        let mut found = [&[][..]; FIELDS];
        // Adding a hole remains exact for earlier rows even when this row fails later.
        loop {
            let stop = self.holes.get(i).map_or(text.len(), |h| h.a);
            let lit = &text[at..stop];
            if !v.starts_with(lit) {
                if self.holes.len() == FIELDS {
                    return None;
                }
                let p = at + common_prefix_len(lit, v);
                let (a, z) = field(text, at, p, stop)?;
                self.holes.insert(
                    i,
                    Hole {
                        a,
                        z,
                        values: vec![&text[a..z]; self.keys.len()],
                    },
                );
                v = &v[a - at..];
            } else {
                v = &v[lit.len()..];
                if i == self.holes.len() {
                    break;
                }
            }
            let h = &self.holes[i];
            let width = h.z - h.a;
            let delim = text[h.z];
            let w = if v.get(width) == Some(&delim) {
                width
            } else {
                end(v, delim)?
            };
            found[i] = &v[..w];
            v = &v[w..];
            at = h.z;
            i += 1;
        }
        if !v.is_empty() {
            return None;
        }
        self.keys.push(k);
        for (h, &x) in self.holes.iter_mut().zip(&found) {
            h.values.push(x)
        }
        Some(())
    }
    fn emit(&self, buf: &mut Vec<u8>) {
        buf.push(self.keys.len() as u8);
        let mut at = 0;
        for h in &self.holes {
            let c = h.values.as_slice();
            if c.iter().all(|&x| x == c[0]) {
                continue;
            }
            literal(buf, &self.text[at..h.a]);
            at = h.z;
            if let Some((p, tail)) = key_match(&self.keys, c) {
                buf.extend_from_slice(&[SLICE, p, tail]);
                continue;
            }
            if let Some((sep, part)) = component_match(&self.keys, c) {
                buf.extend_from_slice(&[PART, sep, part]);
                continue;
            }
            column(buf, c)
        }
        literal(buf, &self.text[at..]);
        buf.push(END)
    }
}
fn key_match(keys: &[&[u8]], vals: &[&[u8]]) -> Option<(u8, u8)> {
    let k = keys[0];
    let x = vals[0];
    if x.is_empty() || x.len() > k.len() {
        return None;
    }
    for p in 0..=k.len() - x.len() {
        if !k[p..].starts_with(x) {
            continue;
        }
        let tail = k.len() - p - x.len();
        if keys
            .iter()
            .zip(vals)
            .all(|(k, x)| k.get(p..k.len().saturating_sub(tail)) == Some(*x) && k.len() >= p + tail)
        {
            return Some((p as u8, tail as u8));
        }
    }
    None
}
fn component_match(keys: &[&[u8]], c: &[&[u8]]) -> Option<(u8, u8)> {
    let k = keys[0];
    let x = c[0];
    if x.is_empty() {
        return None;
    }
    let sep = if k.contains(&0) {
        0
    } else {
        *k.iter().find(|a| !a.is_ascii_alphanumeric())?
    };
    for (i, y) in k.split(|&a| a == sep).take(8).enumerate() {
        if y == x
            && keys
                .iter()
                .zip(c)
                .all(|(key, &v)| key.split(|&a| a == sep).nth(i) == Some(v))
        {
            return Some((sep, i as u8));
        }
    }
    None
}
fn hash(x: &[u8]) -> usize {
    let n = x.len();
    let a = if n >= 4 {
        u32::from_le_bytes(x[n - 4..].try_into().unwrap())
            ^ u32::from_le_bytes(x[..4].try_into().unwrap()).rotate_left(7)
    } else {
        x.iter().fold(0u32, |s, c| (s << 8) | *c as u32)
    };
    ((a ^ (n as u32)).wrapping_mul(2654435761) >> 24) as usize
}

// A collision can add a redundant entry. Only an exact match can reuse one.
fn column(b: &mut Vec<u8>, values: &[&[u8]]) {
    let n = values.len();
    let mut choices = [&[][..]; ROWS / 2];
    let mut codes = [0; ROWS];
    let mut table = [0u8; 256];
    let mut count = 0;
    let mut list = n >= 4;
    if list {
        for (code, &x) in codes.iter_mut().zip(values) {
            let slot = &mut table[hash(x)];
            if *slot != 0 && choices[*slot as usize - 1] == x {
                *code = *slot - 1;
            } else {
                if count == n / 2 {
                    list = false;
                    break;
                }
                choices[count] = x;
                *code = count as u8;
                count += 1;
                *slot = count as u8;
            }
        }
    }
    let items = if list { &choices[..count] } else { values };
    let kind = if items.iter().all(|x| x.len() == items[0].len()) {
        FIXED
    } else if items.iter().all(|x| x.len() <= u8::MAX as usize) {
        SHORT
    } else {
        ENDS
    };
    b.push(kind | if list { LIST } else { 0 });
    if list {
        b.extend_from_slice(&codes[..n]);
        b.push(count as u8);
    }
    if kind == FIXED {
        put(b, items[0].len());
    } else {
        if kind == SHORT {
            b.extend(items.iter().map(|x| x.len() as u8));
        }
        let span = if kind == SHORT { RESTART_INTERVAL } else { 1 };
        let mut sum = 0;
        for chunk in items.chunks(span) {
            sum += chunk.iter().map(|x| x.len()).sum::<usize>();
            put(b, sum);
        }
    }
    for x in items {
        b.extend_from_slice(x);
    }
}

pub(in crate::block) fn encode(rows: &[Row], b: &mut Vec<u8>, limit: usize) -> bool {
    let mut groups = Vec::<Group>::new();
    let mut recent = 0;
    let mut order = [0u8; ROWS];
    for (id, &row) in order.iter_mut().zip(rows) {
        if groups.is_empty() || groups[recent].accept(row).is_none() {
            if let Some(g) =
                (0..groups.len()).find(|&g| g != recent && groups[g].accept(row).is_some())
            {
                recent = g;
            } else {
                recent = groups.len();
                if recent == GROUPS {
                    return false;
                }
                groups.push(Group::new(row));
            }
        }
        *id = recent as u8;
    }
    b.clear();
    b.push(groups.len() as u8);
    if groups.len() > 1 {
        b.extend_from_slice(&order[..rows.len()]);
        b.resize(b.len() + 2 * (groups.len() - 1), 0);
    }
    for (i, g) in groups.iter().enumerate() {
        if i > 0 {
            let at = 1 + rows.len() + 2 * (i - 1);
            let offset = b.len() as u16;
            b[at..at + 2].copy_from_slice(&offset.to_le_bytes());
        }
        g.emit(b);
        // This also bounds every cumulative length written as a u16.
        if b.len() > limit.min(u16::MAX as usize) {
            return false;
        }
    }
    true
}
// Probe two rows without allocating, summing only identical spans.
fn similar(mut a: &[u8], mut b: &[u8]) -> bool {
    let need = a.len().max(b.len()) * 3 / 4;
    let mut shared = 0;
    for _ in 0..=FIELDS {
        let p = common_prefix_len(a, b);
        let Some((start, z)) = field(a, 0, p, a.len()) else {
            return shared + p >= need;
        };
        shared += start;
        if shared >= need {
            return true;
        }
        let Some(rest) = b.get(start..) else {
            return false;
        };
        let Some(w) = end(rest, a[z]) else {
            return false;
        };
        a = &a[z..];
        b = &rest[w..];
    }
    false
}

// A repeated key can disappear entirely from the values. Check only a
// cache line before spending time comparing the literal spans.
pub(in crate::block) fn promising(k: &[u8], a: &[u8], b: &[u8]) -> bool {
    let key = k.rsplit(|&c| c == 0).next().unwrap_or_default();
    a.len().min(b.len()) >= 128
        && a.len().max(b.len()) <= MAX_SHARED_WIDTH / 2
        && (4..=64).contains(&key.len())
        && a[..64].windows(key.len()).any(|x| x == key)
        && similar(a, b)
}
