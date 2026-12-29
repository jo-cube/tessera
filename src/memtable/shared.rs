//! One radix tree shared by writers. Edges name either rows or forks.
//! Allocate forks only where keys diverge, and history only on replacement.
//! The last row holds the stamp for every operation in its group.
pub(crate) mod arena;
use super::{
    ENTRY_OVERHEAD, Key,
    credit::{self, Credit},
    slots::Slots,
};
use crate::chunk::ChunkPool;
use crate::engine::shared_writes::{Scope, note};
use arena::{Address, Arena, Data};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::*};

const TAG: u32 = 1 << 31;

// A power of two keeps indexing cheap. Even the largest array fits
// several such pages in one step of ledger credit.
pub(super) const PAGE: usize = 256;
// Three digits per byte. The first uses two bits and reserves zero
// for the end of a key. The other two use all eight children.
const RADIX: usize = 8;
const PER_BYTE: usize = 3;

#[derive(Default)]
pub(super) struct Work {
    #[cfg(test)]
    routed_again: u64,
    #[cfg(test)]
    published_again: u64,
    #[cfg(test)]
    payload: u64,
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
    directory: Slots<OnceLock<Box<[T]>>>,
    next: Counter,
}

impl<T: Default> Pages<T> {
    fn new() -> Self {
        Self {
            directory: Slots::new(),
            next: Counter(AtomicU64::new(0)),
        }
    }
    fn count(&self) -> usize {
        self.next.0.load(Relaxed) as usize
    }
    fn allocated(&self, n: usize) -> usize {
        Slots::<OnceLock<Box<[T]>>>::allocated(n.div_ceil(PAGE))
            + n.div_ceil(PAGE) * PAGE * size_of::<T>()
    }
    #[inline]
    fn get(&self, id: u32) -> Option<&T> {
        let i = (id - 1) as usize;
        Some(&self.directory.get((i / PAGE) as u32)?.get()?[i % PAGE])
    }
    fn add(&self, id: u32) -> &T {
        let i = (id - 1) as usize;
        let page = self.directory.add((i / PAGE) as u32);
        // Initialize outside the once lock. A descheduled allocator
        // must not hold up every writer arriving at a page boundary.
        if page.get().is_none() {
            let _ = page.set((0..PAGE).map(|_| T::default()).collect());
        }
        &page.get().unwrap()[i % PAGE]
    }
    fn allocate(&self, credit: &Credit) -> (u32, &T) {
        note(Scope::Global, 1);
        let id = self.next.0.fetch_add(1, Relaxed) as u32 + 1;
        let n = id as usize;
        if (n - 1).is_multiple_of(PAGE) {
            credit.add(self.allocated(n) - self.allocated(n - 1));
        }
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

/// One clock across rotations, bulk publication and helpers. Even an
/// unsuccessful offer consumes its interval. Zero means no stamp yet.
#[repr(align(128))]
#[derive(Default)]
pub(crate) struct Clock {
    issued: AtomicU64,
    tail: AtomicU64,
    failed: AtomicBool,
}
impl Clock {
    // A single draw can overshoot by one per concurrent caller. Keep
    // the upper half out of this counter so even those draws cannot wrap.
    const HALF: u64 = 1 << 63;

    pub(crate) fn restore(&self, seq: u64) {
        self.tail.store(seq.max(Self::HALF), Relaxed);
        self.issued.store(seq.min(Self::HALF), Release);
    }

    pub(crate) fn current(&self) -> u64 {
        assert!(!self.failed.load(Acquire), "a table write panicked");
        let n = self.issued.load(Acquire);
        if n < Self::HALF {
            n
        } else {
            self.tail.load(Acquire).max(Self::HALF)
        }
    }
    pub(crate) fn draw(&self, len: u32) -> Option<u64> {
        note(Scope::Global, 1);
        let len = u64::from(len);
        let start = if len == 1 {
            let n = self.issued.fetch_add(1, AcqRel);
            if n < Self::HALF {
                return Some(n + 1);
            }
            self.issued.fetch_sub(1, Relaxed);
            Self::HALF
        } else {
            let n = self
                .issued
                .fetch_update(AcqRel, Acquire, |v| {
                    (v < Self::HALF).then(|| (v + len).min(Self::HALF))
                })
                .unwrap_or(Self::HALF);
            if n + len <= Self::HALF {
                return Some(n + len);
            }
            n
        };
        // A batch spanning the midpoint can use its prefix only if it
        // wins the first tail interval. Otherwise leave a gap as usual.
        let next = |v: u64| (if v <= Self::HALF { start } else { v }).checked_add(len);
        self.tail
            .fetch_update(AcqRel, Acquire, next)
            .ok()
            .and_then(next)
    }
}

pub(super) struct Table {
    reserved: Counter,
    pub(super) clock: Arc<Clock>,
    pub(super) credit: Arc<Credit>,
    root: AtomicU32,
    rows: Pages<Slot>,
    forks: Pages<Branch>,
    links: Pages<Links>,
    pub(super) arena: Arena,
    // Paid arena bytes at the last return of unused credit.
    settled: AtomicU64,
    #[cfg(test)]
    capacity: u32,
    #[cfg(test)]
    limit: u32,
}

struct InFlight<'a>(&'a Table);

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.clock.failed.store(true, Release);
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stage {
    Reserved,
    Linking,
    Linked(u32),
    Publishing,
    Ready,
    Numbered,
    Published,
    Visit,
}

#[cfg(test)]
pub(crate) mod hooks {
    use super::*;
    use std::sync::mpsc;
    pub(crate) fn pause(
        at: impl Fn(Stage) -> bool + Send + 'static,
    ) -> (impl FnOnce() + Send, mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (ready, paused) = mpsc::channel();
        let (go, until) = mpsc::channel();
        (
            move || {
                let mut once = true;
                HOOK.set(Some(Box::new(move |s| {
                    if once && at(s) {
                        once = false;
                        ready.send(()).unwrap();
                        until.recv().unwrap();
                    }
                })));
            },
            paused,
            go,
        )
    }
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
    pub(super) fn create(pool: &ChunkPool, clock: Arc<Clock>) -> Self {
        Self {
            reserved: Counter(AtomicU64::new(0)),
            clock,
            credit: Arc::new(Credit::new(pool.ledger())),
            root: AtomicU32::new(0),
            rows: Pages::new(),
            forks: Pages::new(),
            links: Pages::new(),
            arena: Arena::new(pool),
            settled: AtomicU64::new(0),
            #[cfg(test)]
            capacity: u32::MAX,
            #[cfg(test)]
            limit: u32::MAX,
        }
    }

    pub(super) fn used(&self) -> usize {
        (self.reserved.0.load(Acquire) >> 32) as usize
    }
    pub(super) fn count(&self) -> usize {
        self.reserved.0.load(Acquire) as u32 as usize
    }
    pub(super) fn len(&self) -> usize {
        self.count() - self.links.count()
    }
    fn body(state: u64) -> usize {
        (state >> 32) as usize - (state as u32 as usize) * (ENTRY_OVERHEAD - 4)
    }
    pub(super) fn memory(&self, budget: usize) -> super::MemoryUsage {
        let state = self.reserved.0.load(Acquire);
        let n = state as u32 as usize;
        let arena_bytes = Self::body(state);
        let charged = if n == 0 {
            0
        } else {
            arena_bytes
                + size_of::<Self>()
                + self.rows.allocated(n)
                + self.forks.allocated(self.forks.count())
                + self.links.allocated(self.links.count())
                + self.arena.directory_bytes()
        };
        super::MemoryUsage {
            charged,
            payload: arena_bytes - 4 * n,
            arena_bytes,
            budget,
        }
    }

    /// Called with all writers excluded. Return unused steps and charge
    /// the exact occupied pages, including partially filled index pages.
    pub(super) fn settle(&self) {
        let m = self.memory(0);
        self.credit.settle(m.charged);
        self.settled.store(m.arena_bytes as u64, Relaxed);
    }

    /// The two halves change together. The upper half bounds all records
    /// including a fork per key, the lower half hands out consecutive IDs.
    pub(super) fn reserve(&self, len: usize, charge: usize, limit: usize) -> Option<u32> {
        let mut old = self.reserved.0.load(Relaxed);
        loop {
            let used = (old >> 32) as usize;
            if charge > u32::MAX as usize - used || (used != 0 && used + charge > limit) {
                return None;
            }
            let new = old + ((charge as u64) << 32) + len as u64;
            note(Scope::Global, 1);
            if let Err(now) = self
                .reserved
                .0
                .compare_exchange_weak(old, new, Relaxed, Relaxed)
            {
                old = now;
                continue;
            }
            let paid = self.settled.load(Relaxed) as usize;
            let steps = |bytes: usize| (bytes - paid).div_ceil(credit::STEP);
            let before = old as u32 as usize;
            let mut add = (steps(Self::body(new)) - steps(Self::body(old))) * credit::STEP;
            if before.div_ceil(PAGE) != (before + len).div_ceil(PAGE) {
                add += self.rows.allocated(before + len) - self.rows.allocated(before);
                if before == 0 {
                    add += size_of::<Self>();
                }
            }
            if add != 0 {
                self.credit.add(add);
            }
            return Some(old as u32 + 1);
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
            let cut = self.clock.current();
            let view = View { table: self, cut };
            let bound = |id| {
                let end = view.end(id, self.slot(id)).0;
                if end == 0 { cut.saturating_add(1) } else { end }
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
    fn link(&self, id: u32, new: &Slot, key: Key<'_>, _work: &mut Work) -> bool {
        let offset = key.prefix.len() * PER_BYTE;
        let digit_at = |at| {
            if at < offset {
                digit(key.prefix, at)
            } else {
                digit(key.key, at - offset)
            }
        };
        let mut edge = &self.root;
        let mut start = 0;
        let mut fork = None;
        let mut history = None;
        loop {
            #[cfg(feature = "diagnostics")]
            super::work::visit();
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
                    #[cfg(feature = "diagnostics")]
                    super::work::compare(true);
                    let shared = if start < offset {
                        common(key.prefix, other, start)
                    } else {
                        offset
                    };
                    let diff = if shared < offset {
                        shared
                    } else {
                        offset
                            + common(
                                key.key,
                                &other[key.prefix.len()..],
                                start.saturating_sub(offset),
                            )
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
                    let (h, links) =
                        *history.get_or_insert_with(|| self.links.allocate(&self.credit));
                    self.jump(old, links);
                    new.history.store(h, Relaxed);
                    replaces = true;
                } else {
                    let (index, f) = *fork.get_or_insert_with(|| self.forks.allocate(&self.credit));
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
            #[cfg(test)]
            {
                _work.routed_again += 1;
            }
        }
    }

    /// Readers that see ready must settle the group. Their own offer
    /// falls after their cut. If it loses, the winner can precede the cut.
    fn offer(&self, slot: &Slot, len: u32) -> Result<u64, u64> {
        let Some(end) = self.clock.draw(len) else {
            let winner = slot.stamp.load(Acquire);
            if winner != 0 {
                return Err(winner);
            }
            panic!("sequence numbers are exhausted");
        };
        hook(Stage::Numbered);
        slot.stamp
            .compare_exchange(0, end, AcqRel, Acquire)
            .map(|_| end)
    }

    fn insert(
        &self,
        id: u32,
        last: u32,
        key: Key<'_>,
        value: Option<&[u8]>,
        work: &mut Work,
    ) -> bool {
        let slot = self.rows.add(id);
        slot.address
            .store(self.arena.append(key, value, &self.credit).0, Relaxed);
        slot.last.store(last, Relaxed);
        let changed = self.link(id, slot, key, work);
        hook(Stage::Linked(id));
        changed
    }

    /// Restore an already committed key with its original sequence.
    pub(super) fn restore(&self, id: u32, key: Key<'_>, value: Option<&[u8]>, seq: u64) {
        // A restored row is already committed, even with stamp zero.
        // Initialize it before the edge release publishes the row.
        self.rows.add(id).stamp.store(seq, Relaxed);
        let changed = self.insert(id, 0, key, value, &mut Work::default());
        if changed {
            View {
                table: self,
                cut: seq,
            }
            .shorten(id);
        }
    }

    pub(super) fn install<'a, P: AsRef<[u8]>>(
        &self,
        first: u32,
        ops: impl ExactSizeIterator<Item = (P, &'a [u8], Option<&'a [u8]>)>,
        _work: &mut Work,
    ) -> u64 {
        let _guard = InFlight(self);
        hook(Stage::Reserved);
        let len = ops.len() as u32;
        let last = first + len - 1;
        let mut overwritten = false;
        for (i, (prefix, key, value)) in ops.enumerate() {
            overwritten |= self.insert(
                first + i as u32,
                last,
                Key {
                    prefix: prefix.as_ref(),
                    key,
                },
                value,
                _work,
            );
        }
        hook(Stage::Publishing);
        let slot = self.slot(last);
        // The tagged last field belongs only to the stamp row. Its
        // release makes every link in the group visible before any draw.
        slot.last.store(TAG | len, Release);
        hook(Stage::Ready);
        let end = self.offer(slot, len).unwrap_or_else(|winner| {
            #[cfg(test)]
            {
                _work.published_again += 1;
            }
            winner
        });
        hook(Stage::Published);
        if overwritten {
            let view = View {
                table: self,
                cut: end,
            };
            for id in first..=last {
                view.shorten(id)
            }
        }
        end
    }

    /// The last smaller sibling on the search path contains the
    /// predecessor. Follow its rightmost edges without scanning the range.
    pub(super) fn before(&self, end: &[u8]) -> Option<&[u8]> {
        let mut link = self.root.load(Acquire);
        let mut left = 0;
        while link & TAG != 0 {
            let b = self.forks.get(link & !TAG).unwrap();
            let at = b.at.load(Relaxed) as usize;
            let data = self.data(b.sample.load(Relaxed));
            let diff = common(end, data.key(), 0);
            if diff < at {
                if data.key() < end {
                    left = link
                }
                link = 0;
                break;
            }
            let d = digit(end, at);
            if let Some(child) = b.children[..d]
                .iter()
                .rev()
                .map(|x| x.load(Relaxed))
                .find(|v| *v != 0)
            {
                left = child
            }
            link = b.children[d].load(Relaxed);
        }
        if link != 0 && self.data(link).key() < end {
            left = link
        }
        while left & TAG != 0 {
            left = self
                .forks
                .get(left & !TAG)
                .unwrap()
                .children
                .iter()
                .rev()
                .map(|x| x.load(Relaxed))
                .find(|v| *v != 0)
                .unwrap();
        }
        if left == 0 {
            return None;
        }
        Some(self.data(left).sealed(0).unwrap().key)
    }
    /// A frozen table has exactly one leaf per distinct key. Select
    /// evenly spaced leaves without fetching any intervening records or
    /// walking version chains. Every version has the same key.
    pub(super) fn split_keys(&self, want: usize) -> Vec<&[u8]> {
        let len = self.len();
        if want < 2 || len <= PAGE {
            return Vec::new();
        }
        let step = len.div_ceil(want);
        let mut path = Path {
            next: self.root.load(Acquire),
            ..Path::default()
        };
        std::iter::from_fn(|| path.leaf(self))
            .skip(step)
            .step_by(step)
            .map(|id| self.data(id).sealed(0).unwrap().key)
            .collect()
    }

    pub(super) fn view(&self, cut: u64) -> View<'_> {
        View { table: self, cut }
    }
}

pub(super) struct Row<'a> {
    pub(super) data: Data<'a>,
    pub seq: u64,
}
#[cfg(test)]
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

    fn end(self, id: u32, slot: &Slot) -> (u64, u32) {
        let word = slot.last.load(Acquire);
        // A restored row has its own stamp, including sequence zero.
        if word == 0 {
            return (slot.stamp.load(Acquire), 0);
        }
        let last = if word & TAG != 0 { id } else { word };
        let stamp = if last == id {
            slot
        } else {
            let Some(other) = self.table.rows.get(last) else {
                return (0, last);
            };
            other
        };
        let end = stamp.stamp.load(Acquire);
        if end != 0 {
            return (end, last);
        }
        let ready = stamp.last.load(Acquire);
        if ready & TAG == 0 {
            return (0, last);
        }
        (
            self.table
                .offer(stamp, ready & !TAG)
                .unwrap_or_else(|end| end),
            last,
        )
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
            let end = self.end(next, prev).0;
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

    #[inline]
    fn newest(self, mut id: u32) -> Option<Row<'a>> {
        let mut best = 0;
        let mut found = None;
        while id != 0 {
            hook(Stage::Visit);
            let slot = self.table.slot(id);
            let (end, last) = self.end(id, slot);
            let visible = (end != 0 || last == 0) && end <= self.cut;
            if visible {
                let seq = end - u64::from(last.saturating_sub(id));
                if found.is_none() || seq > best {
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

    #[inline]
    pub(super) fn find(self, key: Key<'_>) -> Option<Row<'a>> {
        let mut link = self.table.root.load(Acquire);
        let offset = key.prefix.len() * PER_BYTE;
        while link & TAG != 0 {
            #[cfg(feature = "diagnostics")]
            super::work::visit();
            let b = self.table.forks.get(link & !TAG).unwrap();
            let at = b.at.load(Relaxed) as usize;
            let d = if at < offset {
                digit(key.prefix, at)
            } else {
                digit(key.key, at - offset)
            };
            link = b.children[d].load(Acquire);
        }
        // Every version has the same key. A length mismatch rules out
        // the leaf without settling a group or borrowing a payload page.
        if link == 0 || Address(self.table.slot(link).address.load(Relaxed)).key_len() != key.len()
        {
            return None;
        }
        let row = self.newest(link)?;
        #[cfg(feature = "diagnostics")]
        super::work::compare(true);
        key.order(row.data.key()).is_eq().then_some(row)
    }
}

/// Keeps the unvisited right siblings. A later fork above an edge already
/// taken adds only invisible keys. Below it the old keys still occur once.
#[derive(Default)]
pub(super) struct Path {
    lower: Vec<u8>,
    stack: Vec<(u32, usize)>,
    next: u32,
}
impl Path {
    pub(super) fn retained_bytes(&self) -> usize {
        self.stack.capacity() * size_of::<(u32, usize)>() + self.lower.capacity()
    }
    pub(super) fn seek(&mut self, view: View<'_>, key: Key<'_>) {
        self.stack.clear();
        self.lower.clear();
        self.lower.extend_from_slice(key.prefix);
        self.lower.extend_from_slice(key.key);
        let lower = self.lower.as_slice();
        let mut next = view.table.root.load(Acquire);
        let mut start = 0;
        while next & TAG != 0 {
            #[cfg(feature = "diagnostics")]
            super::work::visit();
            let b = view.table.forks.get(next & !TAG).unwrap();
            let at = b.at.load(Relaxed) as usize;
            if at != start {
                #[cfg(feature = "diagnostics")]
                super::work::compare(true);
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
            self.stack.push((next & !TAG, d + 1));
            start = at + 1;
            next = b.children[d].load(Acquire);
        }
        if next != 0 && next & TAG == 0 {
            #[cfg(feature = "diagnostics")]
            super::work::compare(true);
            if view.table.data(next).key() < lower {
                next = 0;
            }
        }
        self.next = next;
    }
}

impl Path {
    #[inline]
    pub(super) fn next<'a>(&mut self, view: View<'a>) -> Option<Row<'a>> {
        loop {
            if let Some(row) = view.newest(self.leaf(view.table)?) {
                return Some(row);
            }
        }
    }

    #[inline]
    fn leaf(&mut self, table: &Table) -> Option<u32> {
        loop {
            let link = std::mem::take(&mut self.next);
            if link & TAG != 0 {
                self.stack.push((link & !TAG, 0));
            } else if link != 0 {
                return Some(link);
            }
            while self.next == 0 {
                let (b, i) = self.stack.last_mut()?;
                let fork = table.forks.get(*b).unwrap();
                while *i < RADIX {
                    self.next = fork.children[*i].load(Acquire);
                    *i += 1;
                    if self.next != 0 {
                        break;
                    }
                }
                if *i == RADIX {
                    self.stack.pop();
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
