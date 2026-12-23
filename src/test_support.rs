//! Deterministic helpers shared by bounded robustness tests.

#[derive(Clone, Copy)]
pub(crate) struct Rng(pub(crate) u64);

impl Rng {
    pub(crate) fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub(crate) fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

/// `count` distinct keys, sorted, in the shapes that stress key order and
/// index separators: the empty key, runs of `0xff`, families with long
/// shared prefixes that differ late or only in length, keys that differ in
/// their first byte and share a long tail (so separators are far shorter
/// than keys), short binary keys, and a few lengths up to `max_len`.
pub(crate) fn edge_keys(rng: &mut Rng, count: usize, max_len: usize) -> Vec<Vec<u8>> {
    const BYTES: [u8; 6] = [0x00, 0x01, b'a', b'b', 0xfe, 0xff];
    let families = [vec![b'p'; 48], vec![0xff; 24], b"user/0000/".to_vec()];
    let mut keys = std::collections::BTreeSet::from([Vec::new()]);
    while keys.len() < count {
        let mut key = match rng.below(12) {
            0 | 1 => vec![0xff; 1 + rng.below(8)],
            2..5 => families[rng.below(families.len())].clone(),
            5..8 => {
                let tail = 8 + rng.below(56);
                [vec![BYTES[rng.below(BYTES.len())]], vec![0xaa; tail]].concat()
            }
            8 => vec![rng.next() as u8; 1 + rng.below(max_len)],
            _ => (0..rng.below(6)).map(|_| rng.next() as u8).collect(),
        };
        for _ in 0..rng.below(4) {
            key.push(BYTES[rng.below(BYTES.len())]);
        }
        key.truncate(max_len);
        keys.insert(key);
    }
    keys.into_iter().collect()
}

/// Fixed-width edge lengths covering below, on and above the byte-plane bounds
/// and varint boundaries.
pub(crate) fn edge_value_width(rng: &mut Rng) -> usize {
    const BOUNDS: [usize; 12] = [0, 1, 2, 3, 4, 8, 16, 32, 63, 64, 65, 127];
    match rng.below(10) {
        0..=5 => BOUNDS[rng.below(BOUNDS.len())],
        6..=8 => 2 + rng.below(63),
        _ => [128, 4095, 16_384][rng.below(3)],
    }
}

/// A value of `len` bytes whose positions vary across both record ordinal and
/// byte offset, so transposing or gathering the wrong plane or index cannot
/// match accidentally.
pub(crate) fn edge_value(rng: &mut Rng, ordinal: usize, len: usize) -> Vec<u8> {
    let salt = rng.next();
    if len > 128 {
        let mut out = vec![(salt ^ ordinal as u64) as u8; len];
        out[0] = (ordinal as u8).wrapping_mul(37);
        out[len / 2] = ((ordinal >> 8) as u8).wrapping_add(salt as u8);
        out[len - 1] = (ordinal as u8).wrapping_add(1);
        return out;
    }
    match rng.below(3) {
        // Structured record: low-variance high lanes, varying low lanes.
        0 => (0..len)
            .map(|b| {
                if b % 4 == 0 {
                    (ordinal as u8).wrapping_mul(37).wrapping_add(b as u8)
                } else {
                    (b as u8).wrapping_mul(13) ^ ((ordinal >> 8) as u8)
                }
            })
            .collect(),
        // Distinct byte per (ordinal, offset).
        1 => (0..len)
            .map(|b| {
                let mix = salt.wrapping_add((ordinal as u64).wrapping_mul(251) ^ (b as u64 * 17));
                (mix ^ (mix >> 8)) as u8
            })
            .collect(),
        // Mostly constant with distinct endpoints.
        _ => (0..len)
            .map(|b| {
                if b == 0 || b + 1 == len {
                    (ordinal as u8).wrapping_add(b as u8).wrapping_add(1)
                } else {
                    (salt as u8).wrapping_add(b as u8)
                }
            })
            .collect(),
    }
}

/// A probe near `keys`, or the empty key if there are none: one of the
/// keys, the empty key, a run of `0xff`, or a key cut short, extended by a
/// zero byte or with its last byte raised. These sit at every boundary the
/// keys make.
pub(crate) fn near(rng: &mut Rng, keys: &[Vec<u8>]) -> Vec<u8> {
    let Some(key) = keys.get(rng.below(keys.len().max(1))) else {
        return Vec::new();
    };
    let mut key = key.clone();
    match rng.below(7) {
        0 => key.clear(),
        1 => key = vec![0xff; 1 + rng.below(4)],
        2 => key.truncate(rng.below(key.len() + 1)),
        3 => key.push(0),
        4 => match key.last_mut() {
            Some(last) if *last < 0xff => *last += 1,
            _ => key.push(1),
        },
        _ => {}
    }
    key
}

/// The seed a long campaign uses in place of its fixed `seed`: `seed` itself
/// unless `TESSERA_TEST_SEED` holds a `u64`, and otherwise one derived from
/// both, so that each of a campaign's streams still differs.
///
/// # Panics
/// If `TESSERA_TEST_SEED` is set but is not a decimal `u64`.
pub(crate) fn campaign_seed(seed: u64) -> u64 {
    let Some(value) = std::env::var_os("TESSERA_TEST_SEED") else {
        return seed;
    };
    let base: u64 = value
        .to_str()
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("TESSERA_TEST_SEED is not a u64: {value:?}"));
    Rng(base ^ seed).next()
}

/// Every mutation has bounded output, including when replacing length fields.
pub(crate) fn mutate(
    original: &[u8],
    fields: &[(usize, usize)],
    iteration: usize,
    rng: &mut Rng,
) -> Vec<u8> {
    let mut bytes = original.to_vec();
    match iteration % 5 {
        0 => {
            let at = rng.below(bytes.len());
            bytes[at] ^= 1 << rng.below(8);
        }
        1 => bytes.truncate(rng.below(bytes.len())),
        2 => {
            let extra = 1 + rng.below(32);
            bytes.extend((0..extra).map(|_| rng.next() as u8));
        }
        3 => {
            let &(at, width) = &fields[rng.below(fields.len())];
            let value = [0, 1, u32::MAX as u64, u64::MAX, rng.next()][rng.below(5)];
            bytes[at..at + width].copy_from_slice(&value.to_le_bytes()[..width]);
        }
        4 => {
            let width = 1 + rng.below(bytes.len().min(32));
            let left = rng.below(bytes.len() - width + 1);
            let right = rng.below(bytes.len() - width + 1);
            for i in 0..width {
                bytes.swap(left + i, right + i);
            }
        }
        _ => unreachable!(),
    }
    bytes
}

/// An empty folder that goes away with its value.
pub(crate) struct Scratch(pub(crate) std::path::PathBuf);

/// How long a test waits for another thread before it reports a hang. It
/// bounds a stuck test, never the speed of the work it waits on, so it leaves
/// room for builds, compactions and dictionary training in a debug build on a
/// loaded machine. A test that passes never waits this long.
pub(crate) const HANG_GUARD: std::time::Duration = std::time::Duration::from_secs(60);

/// Publication makes records visible before the worker drops its temporary
/// source references. Retention assertions wait for that asynchronous cleanup.
pub(crate) fn wait_until(mut ready: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + HANG_GUARD;
    while !ready() {
        assert!(
            std::time::Instant::now() < deadline,
            "publication cleanup timed out"
        );
        std::thread::yield_now();
    }
}

impl Scratch {
    pub(crate) fn new(name: &str) -> Self {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "tessera-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
