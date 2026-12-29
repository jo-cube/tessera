//! One literal text per group, interrupted by fields from the key or a
//! column. All positions are relative to this block's values section.
mod encode;
pub(super) use encode::encode;

use super::{MAX_SHARED_WIDTH, RESTART_INTERVAL};

pub(super) const ROWS: usize = 8 * RESTART_INTERVAL;
const GROUPS: usize = 8;
const FIELDS: usize = 32;
const END: u8 = 0;
const SLICE: u8 = 1;
const PART: u8 = 2;
const FIXED: u8 = 3;
const SHORT: u8 = 4;
const ENDS: u8 = 5;
const LIST: u8 = 8;

fn word(bytes: &[u8], at: usize) -> Option<usize> {
    Some(u16::from_le_bytes(*bytes.get(at..)?.first_chunk()?) as usize)
}

struct Input<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Input<'_> {
    fn take(&mut self, n: usize) -> Option<u16> {
        let start = self.at;
        self.at = start.checked_add(n)?;
        (self.at <= self.bytes.len()).then_some(start as u16)
    }

    fn byte(&mut self) -> Option<u8> {
        Some(self.bytes[self.take(1)? as usize])
    }

    fn word(&mut self) -> Option<usize> {
        word(self.bytes, self.take(2)? as usize)
    }
}

#[derive(Clone, Copy, Debug)]
enum Field {
    End,
    Key(u8, u8),
    Component(u8, u8),
    Column {
        ids: u16,
        count: u8,
        data: u16,
        end: u16,
        kind: u8,
        arg: u16,
        next: (u8, u16),
    },
}

#[derive(Clone, Copy, Debug)]
struct Piece {
    start: u16,
    len: u16,
    field: Field,
}

impl Field {
    fn read(input: &mut Input<'_>, rows: u8, check: bool) -> Option<Self> {
        let tag = input.byte()?;
        match tag {
            END => return Some(Self::End),
            SLICE => return Some(Self::Key(input.byte()?, input.byte()?)),
            PART => return Some(Self::Component(input.byte()?, input.byte()?)),
            _ => {}
        }
        let (ids, count) = if tag & LIST != 0 {
            let ids = input.take(rows as usize)?;
            let count = input.byte()?;
            if count == 0 || count > rows / 2 {
                return None;
            }
            if check {
                // IDs are assigned in order of first appearance.
                let mut next = 0;
                for &id in &input.bytes[ids as usize..input.at - 1] {
                    if id > next {
                        return None;
                    }
                    next += u8::from(id == next);
                }
                if next != count {
                    return None;
                }
            }
            (ids, count)
        } else {
            (0, rows)
        };
        let n = count as usize;
        let kind = tag & !LIST;
        let (arg, bytes) = match kind {
            FIXED => {
                let width = input.word()?;
                (width as u16, n * width)
            }
            SHORT => {
                let lengths = input.take(n)?;
                let sums = input.take(2 * n.div_ceil(RESTART_INTERVAL))?;
                if check {
                    let mut sum = 0;
                    for (i, chunk) in input.bytes[lengths as usize..sums as usize]
                        .chunks(RESTART_INTERVAL)
                        .enumerate()
                    {
                        sum += chunk.iter().map(|&x| x as usize).sum::<usize>();
                        if sum != word(input.bytes, sums as usize + 2 * i)? {
                            return None;
                        }
                    }
                }
                (lengths, word(input.bytes, input.at - 2)?)
            }
            ENDS => {
                let ends = input.take(2 * n)?;
                if check {
                    let mut last = 0;
                    for i in 0..n {
                        let end = word(input.bytes, ends as usize + 2 * i)?;
                        if end < last {
                            return None;
                        }
                        last = end;
                    }
                }
                (ends, word(input.bytes, input.at - 2)?)
            }
            _ => return None,
        };
        let data = input.take(bytes)?;
        Some(Self::Column {
            ids,
            count,
            data,
            end: input.at as u16,
            kind,
            arg,
            next: (0, 0),
        })
    }

    #[inline]
    fn get<'a>(&mut self, bytes: &'a [u8], key: &'a [u8], row: usize) -> Option<&'a [u8]> {
        let Self::Column {
            ids,
            count,
            data,
            end,
            kind,
            arg,
            ref mut next,
        } = *self
        else {
            return match *self {
                Self::Key(front, back) => {
                    key.get(front as usize..key.len().checked_sub(back as usize)?)
                }
                Self::Component(sep, part) if part < 8 => {
                    key.split(|&b| b == sep).nth(part as usize)
                }
                Self::End => Some(&[]),
                _ => None,
            };
        };
        let i = if ids == 0 {
            row
        } else {
            *bytes.get(ids as usize + row)? as usize
        };
        if i >= count as usize {
            return None;
        }
        let a = arg as usize;
        let (start, stop) = match kind {
            FIXED => (i * a, (i + 1) * a),
            SHORT => {
                // Columns of list entries can jump even in a forward scan.
                let mut start = next.1 as usize;
                if i != next.0 as usize {
                    let base = i / RESTART_INTERVAL;
                    start = if base == 0 {
                        0
                    } else {
                        word(bytes, a + count as usize + 2 * (base - 1))?
                    };
                    for &len in bytes.get(a + base * RESTART_INTERVAL..a + i)? {
                        start += len as usize;
                    }
                }
                let stop = start + *bytes.get(a + i)? as usize;
                *next = ((i + 1) as u8, stop as u16);
                (start, stop)
            }
            _ => (
                if i == 0 {
                    0
                } else {
                    word(bytes, a + 2 * i - 2)?
                },
                word(bytes, a + 2 * i)?,
            ),
        };
        bytes.get(data as usize..end as usize)?.get(start..stop)
    }
}

/// Offsets and running counts are valid until the cursor changes blocks.
#[derive(Clone, Debug, Default)]
pub(super) struct Plan {
    groups: [(u16, u16, u8); GROUPS],
    // Next block index and number of members already counted per group.
    ranks: [(u8, u8); GROUPS],
    pieces: Vec<Piece>,
}

impl Plan {
    pub(super) fn capacity(&self) -> usize {
        self.pieces.capacity() * size_of::<Piece>()
    }

    pub(super) fn reset(&mut self) {
        self.pieces.clear();
        self.groups.fill((0, 0, 0));
        self.ranks.fill((0, 0));
    }

    fn compile(&mut self, bytes: &[u8], count: usize, group: usize, check: bool) -> Option<()> {
        let groups = *bytes.first()? as usize;
        let dir = if groups == 1 { 1 } else { 1 + count };
        let start = if group == 0 {
            dir + 2 * (groups - 1)
        } else {
            word(bytes, dir + 2 * group - 2)?
        };
        let stop = if group + 1 == groups {
            bytes.len()
        } else {
            word(bytes, dir + 2 * group)?
        };
        let mut input = Input {
            bytes: bytes.get(..stop)?,
            at: start,
        };
        let rows = input.byte()?;
        if rows == 0 || rows as usize > count {
            return None;
        }
        let first = self.pieces.len();
        for _ in 0..=FIELDS {
            let len = input.word()?;
            let start = input.take(len)?;
            let field = Field::read(&mut input, rows, check)?;
            self.pieces.push(Piece {
                start,
                len: len as u16,
                field,
            });
            if matches!(field, Field::End) {
                if input.at != stop {
                    return None;
                }
                self.groups[group] = (first as u16, self.pieces.len() as u16, rows);
                return Some(());
            }
        }
        None
    }

    #[cfg(test)]
    pub(super) fn validate(&mut self, bytes: &[u8], count: usize) -> Option<()> {
        self.reset();
        let groups = *bytes.first()? as usize;
        if !(1..=GROUPS).contains(&groups) {
            return None;
        }
        let mut sizes = [0u8; GROUPS];
        if groups == 1 {
            sizes[0] = count as u8;
        } else {
            for &g in bytes.get(1..=count)? {
                *sizes[..groups].get_mut(g as usize)? += 1;
            }
        }
        for (g, &size) in sizes[..groups].iter().enumerate() {
            self.compile(bytes, count, g, true)?;
            if self.groups[g].2 != size {
                return None;
            }
        }
        Some(())
    }

    pub(super) fn assemble(
        &mut self,
        bytes: &[u8],
        count: usize,
        index: usize,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<()> {
        if index >= count || key.len() > u8::MAX as usize {
            return None;
        }
        let groups = *bytes.first()? as usize;
        let (group, row) = if groups == 1 {
            (0, index)
        } else {
            let order = bytes.get(1..=count)?;
            let id = order[index];
            if groups > GROUPS || id as usize >= groups {
                return None;
            }
            let rank = &mut self.ranks[id as usize];
            if index < rank.0 as usize {
                *rank = (0, 0);
            }
            let row = rank.1
                + order[rank.0 as usize..index]
                    .iter()
                    .map(|&x| u8::from(x == id))
                    .sum::<u8>();
            *rank = ((index + 1) as u8, row + 1);
            (id as usize, row as usize)
        };
        if self.groups[group].2 == 0 && self.compile(bytes, count, group, false).is_none() {
            self.reset();
            return None;
        }
        let (start, end, rows) = self.groups[group];
        if row >= rows as usize {
            return None;
        }
        out.clear();
        for piece in &mut self.pieces[start as usize..end as usize] {
            let at = piece.start as usize;
            let literal = bytes.get(at..at + piece.len as usize)?;
            let field = piece.field.get(bytes, key, row)?;
            if out.len() + literal.len() + field.len() > MAX_SHARED_WIDTH {
                return None;
            }
            out.extend_from_slice(literal);
            out.extend_from_slice(field);
        }
        Some(())
    }
}
