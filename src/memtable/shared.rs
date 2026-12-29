//! One radix tree shared by writers. Edges name either rows or forks.
//! Allocate forks only where keys diverge, and history only on replacement.
//! The last row holds the stamp for every operation in its group.
mod arena;
use arena::{Address, Arena, Data};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::*};

const TAG: u32 = 1 << 31;
const READY: u64 = 1 << 63;
const CLOSED: u64 = TAG as u64;
const PAGE: usize = 256;
// Three digits per byte. The first uses two bits and reserves zero
// for the end of a key. The other two use all eight children.
const RADIX: usize = 8;
const PER_BYTE: usize = 3;

#[derive(Clone, Copy)]
pub struct Op<'a> {
    pub space: u32,
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Memory,
    Full,
    Frozen,
    Failed,
}

#[derive(Default, Debug)]
pub struct Work {
    pub admitted_again: u64,
    pub routed_again: u64,
    pub published_again: u64,
    pub payload: u64,
}

#[derive(Default)]
struct Slot {
    address: AtomicU64,
    stamp: AtomicU64,
    last: AtomicU32,
    history: AtomicU32,
}

#[derive(Default)]
struct Branch {
    sample: AtomicU32,
    at: AtomicU32,
    children: [AtomicU32; RADIX],
}

#[derive(Default)]
struct Links {
    older: AtomicU32,
    contender: AtomicU32,
    skip: AtomicU32,
    depth: AtomicU32,
    floor: AtomicU64,
}

struct Pages<T> {
    directory: Box<[OnceLock<Box<[T]>>]>,
    next: Counter,
}

impl<T: Default> Pages<T> {
    fn new(n: usize) -> Self {
        Self {
            directory: (0..n).map(|_| OnceLock::new()).collect(),
            next: Counter(AtomicU64::new(0)),
        }
    }
    fn count(&self) -> usize {
        self.next.0.load(Relaxed) as usize
    }
    fn allocated(&self, n: usize) -> usize {
        size_of_val(&*self.directory) + n.div_ceil(PAGE) * PAGE * size_of::<T>()
    }
    #[inline]
    fn get(&self, id: u32) -> Option<&T> {
        let i = (id - 1) as usize;
        Some(&self.directory[i / PAGE].get()?[i % PAGE])
    }
    fn add(&self, id: u32) -> &T {
        let i = (id - 1) as usize;
        &self.directory[i / PAGE].get_or_init(|| (0..PAGE).map(|_| T::default()).collect())
            [i % PAGE]
    }
    fn allocate(&self) -> (u32, &T) {
        let id = self.next.0.fetch_add(1, Relaxed) as u32 + 1;
        (id, self.add(id))
    }
}

/// Zero is the end of a key. Smaller keys visit smaller children.
fn digit(key: &[u8], at: usize) -> usize {
    let Some(byte) = key.get(at / PER_BYTE) else {
        return 0;
    };
    match at % PER_BYTE {
        0 => 1 + usize::from(byte >> 6),
        1 => usize::from((byte >> 3) & 7),
        _ => usize::from(byte & 7),
    }
}

/// The path already matched up to start, possibly partway into a byte.
fn common(a: &[u8], b: &[u8], start: usize) -> usize {
    let end = a.len().min(b.len());
    for i in start / PER_BYTE..end {
        let diff = a[i] ^ b[i];
        if diff != 0 {
            return i * PER_BYTE + (1 + diff.leading_zeros() as usize) / 3;
        }
    }
    end * PER_BYTE
}

#[repr(align(128))]
struct Counter(AtomicU64);

const HEAD: usize = 4;
const OVERHEAD: usize = HEAD + size_of::<Slot>() + size_of::<Branch>();

pub struct Table {
    // (charged bytes, closed bit | row count)
    reserved: Counter,
    // A losing offer leaves a gap. Wait for completions separately.
    issued: Counter,
    finished: Counter,
    failed: AtomicBool,
    root: AtomicU32,
    limit: u32,
    capacity: u32,
    rows: Pages<Slot>,
    forks: Pages<Branch>,
    links: Pages<Links>,
    arena: Arena,
}

struct InFlight<'a>(&'a Table);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.failed.store(true, Release);
        }
    }
}

#[derive(Clone, Copy)]
enum Stage {
    Reserved,
    Linking,
    Linked(u32),
    Publishing,
    Ready,
    Numbered,
    Published,
    Visit,
    Closed,
}

#[cfg(test)]
mod hooks {
    use super::*;
    type Hook = Box<dyn FnMut(Stage)>;
    thread_local! { pub static HOOK: std::cell::RefCell<Option<Hook>> = const {std::cell::RefCell::new(None)}; }
}

#[inline]
fn hook(stage: Stage) {
    #[cfg(test)]
    hooks::HOOK.with_borrow_mut(|h| {
        if let Some(f) = h {
            f(stage);
        }
    });
    #[cfg(not(test))]
    if let Stage::Linked(id) = stage {
        let _ = id;
    }
}

impl Table {
    /// Reserve enough for a fork or a replacement at each insertion.
    /// The charge reported separately counts actual pages, including slack.
    pub fn new(capacity: u32, limit: u32) -> Result<Self, Error> {
        if capacity >= TAG {
            return Err(Error::Full);
        }
        let n = (capacity as usize)
            .min(limit as usize / OVERHEAD)
            .div_ceil(PAGE);
        let base = size_of::<Self>() + 3 * n * size_of::<OnceLock<Box<[Slot]>>>();
        if base > limit as usize {
            return Err(Error::Memory);
        }
        Ok(Self {
            reserved: Counter(AtomicU64::new((base as u64) << 32)),
            issued: Counter(AtomicU64::new(0)),
            finished: Counter(AtomicU64::new(0)),
            root: AtomicU32::new(0),
            failed: AtomicBool::new(false),
            limit,
            capacity,
            rows: Pages::new(n),
            forks: Pages::new(n),
            links: Pages::new(n),
            arena: Arena::new(limit as usize),
        })
    }

    pub fn charged(&self) -> usize {
        let n = (self.reserved.0.load(Acquire) as u32 & !TAG) as usize;
        size_of::<Self>()
            + self.rows.allocated(n)
            + self.forks.allocated(self.forks.count())
            + self.links.allocated(self.links.count())
            + self.arena.allocated()
    }

    fn check(&self) -> Result<(), Error> {
        if self.failed.load(Acquire) {
            Err(Error::Failed)
        } else {
            Ok(())
        }
    }

    fn reserve(&self, ops: &[Op<'_>], work: &mut Work) -> Result<u32, Error> {
        self.check()?;
        if ops.is_empty() || ops.len() > self.capacity as usize {
            return Err(Error::Full);
        }
        let mut bytes = 0u64;
        for op in ops {
            if op.key.len() > crate::block::MAX_KEY_LEN
                || op
                    .value
                    .is_some_and(|v| v.len() > crate::block::MAX_VALUE_LEN)
            {
                return Err(Error::Full);
            }
            bytes += (OVERHEAD + 4 + op.key.len() + op.value.map_or(0, <[u8]>::len)) as u64;
            if bytes > u64::from(self.limit) {
                return Err(Error::Memory);
            }
        }
        let mut old = self.reserved.0.load(Relaxed);
        loop {
            if old & CLOSED != 0 {
                return Err(Error::Frozen);
            }
            let first = old as u32 + 1;
            if ops.len() > (self.capacity - old as u32) as usize {
                return Err(Error::Full);
            }
            if (old >> 32) + bytes > u64::from(self.limit) {
                return Err(Error::Memory);
            }
            let new = old + (bytes << 32) + ops.len() as u64;
            match self
                .reserved
                .0
                .compare_exchange_weak(old, new, Relaxed, Relaxed)
            {
                Ok(_) => {
                    return Ok(first);
                }
                Err(now) => {
                    old = now;
                    work.admitted_again += 1;
                }
            }
        }
    }

    #[inline]
    fn slot(&self, id: u32) -> &Slot {
        self.rows.get(id).unwrap()
    }

    #[inline]
    fn data(&self, id: u32) -> Data<'_> {
        self.arena
            .read(Address(self.slot(id).address.load(Relaxed)))
    }

    fn prepare(&self, id: u32, last: u32, op: Op<'_>, work: &mut Work) -> &Slot {
        let slot = self.rows.add(id);
        slot.address.store(self.arena.append(op).0, Relaxed);
        slot.last.store(last, Relaxed);
        work.payload += (4 + op.key.len() + op.value.map_or(0, <[u8]>::len)) as u64;
        slot
    }

    fn history(&self, slot: &Slot) -> Option<&Links> {
        let h = slot.history.load(Relaxed);
        (h != 0).then(|| self.links.get(h).unwrap())
    }

    // A jump omits the interior of two consecutive equal-length jumps.
    // Count their starts too. If a stamp is still missing after loading
    // the counter, any future offer must end strictly above that load.
    fn jump(&self, older: u32, links: &Links) {
        let step = |id| {
            self.history(self.slot(id)).map_or((0, id, u64::MAX), |h| {
                (
                    h.depth.load(Relaxed),
                    h.skip.load(Relaxed),
                    h.floor.load(Relaxed),
                )
            })
        };
        let (depth, b, lo) = step(older);
        let (second, c, hi) = step(b);
        let merge = depth > 0 && depth - second == second - step(c).0;
        let (skip, floor) = if merge {
            let cut = self.issued.0.load(Acquire);
            let view = View { table: self, cut };
            let bound = |id| {
                let end = view.end(self.slot(id).last.load(Relaxed));
                if end == 0 { cut + 1 } else { end }
            };
            (c, lo.min(hi).min(bound(older)).min(bound(b)))
        } else {
            (older, u64::MAX)
        };
        links.older.store(older, Relaxed);
        links.contender.store(older, Relaxed);
        links.depth.store(depth + 1, Relaxed);
        links.skip.store(skip, Relaxed);
        links.floor.store(floor, Relaxed);
    }

    /// An edge above us may grow a new parent. It cannot detach us.
    /// Only a race on our target edge can invalidate this insertion.
    fn link(&self, id: u32, new: &Slot, op: Op<'_>, work: &mut Work) -> bool {
        let prefix = op.space.to_be_bytes();
        let key = crate::memtable::Key {
            prefix: &prefix,
            key: op.key,
        };
        let digit_at = |at| {
            if at < 4 * PER_BYTE {
                digit(&prefix, at)
            } else {
                digit(op.key, at - 4 * PER_BYTE)
            }
        };
        let mut edge = &self.root;
        let mut start = 0;
        let mut fork = None;
        let mut history = None;
        loop {
            let old = edge.load(Acquire);
            let mut target = id;
            let mut undo = None;
            let mut replaces = false;
            if old != 0 {
                let branch = (old & TAG != 0).then(|| self.forks.get(old & !TAG).unwrap());
                let at = branch.map_or(usize::MAX, |b| b.at.load(Relaxed) as usize);
                if let Some(b) = branch
                    && at == start
                {
                    edge = &b.children[digit_at(at)];
                    start = at + 1;
                    continue;
                }
                let sample = branch.map_or(old, |b| b.sample.load(Relaxed));
                let (diff, len, d) = {
                    let data = self.data(sample);
                    let other = data.key();
                    let shared = if start < 4 * PER_BYTE {
                        common(&prefix, other, start)
                    } else {
                        4 * PER_BYTE
                    };
                    let diff = if shared < 4 * PER_BYTE {
                        shared
                    } else {
                        4 * PER_BYTE
                            + common(op.key, &other[4..], start.saturating_sub(4 * PER_BYTE))
                    };
                    (diff, other.len(), digit(other, diff))
                };
                if let Some(b) = branch
                    && diff >= at
                {
                    edge = &b.children[digit_at(at)];
                    start = at + 1;
                    continue;
                }
                if branch.is_none() && diff == key.len() * PER_BYTE && key.len() == len {
                    let (h, links) = *history.get_or_insert_with(|| self.links.allocate());
                    self.jump(old, links);
                    new.history.store(h, Relaxed);
                    replaces = true;
                } else {
                    let (index, f) = *fork.get_or_insert_with(|| self.forks.allocate());
                    let a = &f.children[digit_at(diff)];
                    let b = &f.children[d];
                    f.sample.store(id, Relaxed);
                    f.at.store(diff as u32, Relaxed);
                    a.store(id, Relaxed);
                    b.store(old, Relaxed);
                    undo = Some((a, b));
                    target = index | TAG;
                }
            }
            hook(Stage::Linking);
            if edge.compare_exchange(old, target, Release, Relaxed).is_ok() {
                return replaces;
            }
            if let Some((a, b)) = undo {
                a.store(0, Relaxed);
                b.store(0, Relaxed);
            } else {
                new.history.store(0, Relaxed);
            }
            work.routed_again += 1;
        }
    }

    /// Offers for a group race on that group's stamp alone. A helper
    /// always offers a range *after* its snapshot. Losing offers are holes.
    fn offer(&self, stamp: &AtomicU64, ready: u64) -> Result<u64, u64> {
        let len = ready - READY;
        let end = self.issued.0.fetch_add(len, AcqRel) + len;
        assert!(end < READY, "sequence exhausted");
        hook(Stage::Numbered);
        stamp
            .compare_exchange(ready, end, AcqRel, Acquire)
            .map(|_| end)
    }

    fn publish(&self, last: u32, len: u32, work: &mut Work) -> u64 {
        hook(Stage::Publishing);
        let stamp = &self.slot(last).stamp;
        let ready = READY + u64::from(len);
        stamp.store(ready, Release);
        hook(Stage::Ready);
        match self.offer(stamp, ready) {
            Ok(end) => end,
            Err(end) => {
                work.published_again += 1;
                end
            }
        }
    }

    /// Both atomic and individually ordered groups may commit as one.
    /// The result is the first sequence number, in input order.
    pub fn write(&self, ops: &[Op<'_>], work: &mut Work) -> Result<u64, Error> {
        let first = self.reserve(ops, work)?;
        let guard = InFlight(self);
        hook(Stage::Reserved);
        let last = first + ops.len() as u32 - 1;
        let mut overwritten = false;
        for (i, &op) in ops.iter().enumerate() {
            let id = first + i as u32;
            let slot = self.prepare(id, last, op, work);
            overwritten |= self.link(id, slot, op, work);
            hook(Stage::Linked(id));
        }
        let end = self.publish(last, ops.len() as u32, work);
        hook(Stage::Published);
        if overwritten {
            let view = View {
                table: self,
                cut: end,
            };
            // In input order so a repeated key can use its previous shortcut.
            for id in first..=last {
                view.shorten(id);
            }
        }
        self.finished.0.fetch_add(ops.len() as u64, Release);
        drop(guard);
        self.check()?;
        Ok(end - u64::from(last - first))
    }

    pub fn snapshot(&self) -> Result<View<'_>, Error> {
        let cut = self.issued.0.load(Acquire);
        self.check()?;
        Ok(View { table: self, cut })
    }

    pub fn freeze(&self) -> Result<View<'_>, Error> {
        let count = self.reserved.0.fetch_or(CLOSED, Relaxed) as u32 & !TAG;
        hook(Stage::Closed);
        loop {
            if self.finished.0.load(Acquire) == u64::from(count) {
                self.arena.seal();
                return self.snapshot();
            }
            self.check()?;
            std::thread::yield_now();
        }
    }
}

pub struct Row<'a> {
    data: Data<'a>,
    pub seq: u64,
}
impl Row<'_> {
    pub fn space(&self) -> u32 {
        u32::from_be_bytes(self.data.key()[..4].try_into().unwrap())
    }
    pub fn key(&self) -> &[u8] {
        &self.data.key()[4..]
    }
    pub fn value(&self) -> Option<&[u8]> {
        self.data.value()
    }
}
#[derive(Clone, Copy)]
pub struct View<'a> {
    table: &'a Table,
    cut: u64,
}

impl<'a> View<'a> {
    pub fn bound(self) -> u64 {
        self.cut
    }

    fn end(self, last: u32) -> u64 {
        let Some(slot) = self.table.rows.get(last) else {
            return 0;
        };
        let stamp = &slot.stamp;
        let state = stamp.load(Acquire);
        if state < READY {
            state
        } else {
            self.table
                .offer(stamp, state)
                .unwrap_or_else(|winner| winner)
        }
    }

    /// Bypass only predecessors that this row supersedes. A predecessor
    /// installed first may publish later, so stop at the first unknown or
    /// higher sequence. Its own shortcut will resume the search there.
    fn shorten(self, id: u32) {
        let slot = self.table.slot(id);
        let Some(links) = self.table.history(slot) else {
            return;
        };
        let older = links.older.load(Relaxed);
        let mut next = older;
        while next != 0 {
            let prev = self.table.slot(next);
            let end = self.end(prev.last.load(Relaxed));
            if end == 0 || end > self.bound() {
                break;
            }
            next = self
                .table
                .history(prev)
                .map_or(0, |h| h.contender.load(Relaxed));
        }
        if next != older {
            links.contender.store(next, Relaxed);
        }
    }

    fn newest(self, mut id: u32) -> Option<Row<'a>> {
        let mut best = 0;
        let mut found = None;
        while id != 0 {
            hook(Stage::Visit);
            let slot = self.table.slot(id);
            let last = slot.last.load(Relaxed);
            let end = self.end(last);
            let visible = end != 0 && end <= self.cut;
            if visible {
                let seq = end - u64::from(last - id);
                if seq > best {
                    best = seq;
                    found = Some(slot.address.load(Relaxed));
                }
            }
            let Some(h) = self.table.history(slot) else {
                break;
            };
            id = if visible {
                h.contender.load(Relaxed)
            } else if h.floor.load(Relaxed) > self.cut {
                h.skip.load(Relaxed)
            } else {
                h.older.load(Relaxed)
            };
        }
        found.map(|address| Row {
            data: self.table.arena.read(Address(address)),
            seq: best,
        })
    }

    pub fn get(self, space: u32, key: &[u8]) -> Option<Row<'a>> {
        let mut link = self.table.root.load(Acquire);
        while link & TAG != 0 {
            let b = self.table.forks.get(link & !TAG).unwrap();
            let at = b.at.load(Relaxed) as usize;
            let d = if at < 4 * PER_BYTE {
                digit(&space.to_be_bytes(), at)
            } else {
                digit(key, at - 4 * PER_BYTE)
            };
            link = b.children[d].load(Acquire);
        }
        let row = self.newest(link)?;
        (row.space() == space && row.key() == key).then_some(row)
    }

    pub fn scan(self, space: u32, key: &[u8]) -> Cursor<'a> {
        let mut cursor = Cursor {
            view: self,
            lower: Vec::new(),
            stack: Vec::new(),
            next: 0,
        };
        cursor.seek(self, space, key);
        cursor
    }
}

/// Keeps the unvisited right siblings. A later fork above an edge already
/// taken adds only invisible keys. Below it the old keys still occur once.
pub struct Cursor<'a> {
    view: View<'a>,
    lower: Vec<u8>,
    stack: Vec<(&'a Branch, usize)>,
    next: u32,
}

impl<'a> Cursor<'a> {
    /// Start a new range, reusing only the buffers from the previous seek.
    pub fn seek(&mut self, view: View<'a>, space: u32, key: &[u8]) {
        self.view = view;
        self.stack.clear();
        self.lower.clear();
        self.lower.extend_from_slice(&space.to_be_bytes());
        self.lower.extend_from_slice(key);
        let lower = self.lower.as_slice();
        let mut next = view.table.root.load(Acquire);
        let mut start = 0;
        while next & TAG != 0 {
            let b = view.table.forks.get(next & !TAG).unwrap();
            let at = b.at.load(Relaxed) as usize;
            if at != start {
                let data = view.table.data(b.sample.load(Relaxed));
                let other = data.key();
                let diff = common(lower, other, start);
                if diff < at {
                    if digit(lower, diff) > digit(other, diff) {
                        next = 0;
                    }
                    break;
                }
            }
            let d = digit(lower, at);
            self.stack.push((b, d + 1));
            start = at + 1;
            next = b.children[d].load(Acquire);
        }
        if next != 0 && next & TAG == 0 && view.table.data(next).key() < lower {
            next = 0;
        }
        self.next = next;
    }
}

impl<'a> Iterator for Cursor<'a> {
    type Item = Row<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let link = std::mem::take(&mut self.next);
            if link & TAG != 0 {
                let b = self.view.table.forks.get(link & !TAG).unwrap();
                self.stack.push((b, 0));
            } else if let Some(row) = self.view.newest(link) {
                return Some(row);
            }
            while self.next == 0 {
                let (b, i) = self.stack.last_mut()?;
                if *i >= RADIX {
                    self.stack.pop();
                } else {
                    self.next = b.children[*i].load(Acquire);
                    *i += 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
