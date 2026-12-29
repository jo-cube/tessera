//! An append-only array that its readers index without a lock while its one
//! writer adds to it. It grows by segments, each as long as all before it, so
//! that nothing already handed out moves.
use std::sync::OnceLock;

const FIRST: u64 = 16;
const SEGMENTS: usize = 29;

pub(super) struct Slots<T> {
    segments: [OnceLock<Box<[T]>>; SEGMENTS],
}

impl<T: Default> Slots<T> {
    pub(super) fn new() -> Self {
        Self {
            segments: [const { OnceLock::new() }; SEGMENTS],
        }
    }

    #[inline]
    fn place(index: u32) -> (usize, usize) {
        let n = u64::from(index) + FIRST;
        let segment = n.ilog2() - FIRST.ilog2();
        (segment as usize, (n - (FIRST << segment)) as usize)
    }

    #[cfg(test)]
    pub(super) fn allocated(count: usize) -> usize {
        ((count + FIRST as usize).next_power_of_two() - FIRST as usize) * size_of::<T>()
    }

    /// The slot at `index`, or `None` if its segment was never added.
    #[inline]
    pub(super) fn get(&self, index: u32) -> Option<&T> {
        let (segment, at) = Self::place(index);
        self.segments[segment].get()?.get(at)
    }

    /// The slot at `index`, adding its segment first if it is the first there.
    pub(super) fn add(&self, index: u32) -> &T {
        let (segment, at) = Self::place(index);
        &self.segments[segment]
            .get_or_init(|| (0..FIRST << segment).map(|_| T::default()).collect())[at]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_index_has_a_slot_of_its_own_in_segments_of_doubling_length() {
        let mut next = (0, 0);
        for index in 0..100_000 {
            assert_eq!(Slots::<u8>::place(index), next, "{index}");
            next.1 += 1;
            if next.1 == (FIRST as usize) << next.0 {
                next = (next.0 + 1, 0);
            }
        }
        let (segment, at) = Slots::<u8>::place(u32::MAX);
        assert!(segment < SEGMENTS && at < (FIRST as usize) << segment);
    }
}
