use std::cell::Cell;

/// Work on the calling thread, including admission planning and cursor seeks.
/// Does not count stepping a cursor after the seek.
#[derive(Default, Clone, Copy, Debug)]
pub struct TreeWork {
    /// Branch and leaf searches.
    pub nodes: usize,
    /// Ordering probes, including repeated probes of the same key.
    pub comparisons: usize,
    /// Probes that fetch a key from the arena, excluding result fetching.
    pub arena_reads: usize,
}

thread_local! {
    static WORK: Cell<TreeWork> = Cell::default();
}

/// Returns and clears this thread's memtable work since the previous call.
pub fn take_tree_work() -> TreeWork {
    WORK.take()
}

#[inline]
fn count(update: impl FnOnce(&mut TreeWork)) {
    WORK.with(|work| {
        let mut counts = work.get();
        update(&mut counts);
        work.set(counts);
    });
}

pub(super) fn visit() {
    count(|w| w.nodes += 1);
}

pub(super) fn compare(arena: bool) {
    count(|w| {
        w.comparisons += 1;
        w.arena_reads += usize::from(arena);
    });
}
