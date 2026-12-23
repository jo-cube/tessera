//! Reads of generated pictures against a map of the newest updates, while
//! flushes and jobs change them.
//!
//! Keys come from the shared edge generator. Files of both kinds have every
//! encoding, prefix rule and value length the engine can meet, and one
//! picture mixes files written under different options, as a reopened store
//! does. One file can be damaged: a read may then fail where that file has a
//! say, and must be right everywhere else.

use super::*;
use crate::PrefixFilter;
use crate::block::MAX_KEY_LEN;
use crate::engine::{KeyPrefix, PartitionKey, multi};
use crate::ledger::Ledger;
use crate::run::{
    BlockCache, CorruptRun, Encoding, MAX_BLOCK_SIZE, SharedDictionary, raw_block_cap,
};
use crate::test_support::{campaign_seed, edge_keys, near};
use std::ops::Bound;

/// The newest update of each key: a value, or `None` for a deletion.
type Map = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

const ROWS: usize = 10;
const JOBS: usize = 2;

fn dictionary(ledger: &Arc<Ledger>) -> Arc<SharedDictionary> {
    let samples: Vec<Vec<u8>> = (0..1000).map(|i| text(i, 200 + i % 300)).collect();
    let sizes: Vec<usize> = samples.iter().map(Vec::len).collect();
    SharedDictionary::train(&samples.concat(), &sizes, 8 << 10, ledger.clone()).unwrap()
}

/// Repetitive text that `salt` makes distinct.
fn text(salt: usize, len: usize) -> Vec<u8> {
    let words = format!("{salt} compressible state of record {} ", salt % 7);
    words.bytes().cycle().take(len).collect()
}

fn update(value: &Option<Vec<u8>>) -> Value<'_> {
    value.as_deref().map_or(Value::Tombstone, Value::Bytes)
}

/// A prefix rule, which a keyspace keeps for life.
fn rule(rng: &mut Rng) -> PrefixFilter {
    let up_to = |delim| PrefixFilter::SegmentsUpTo { delim, count: 2 };
    [
        PrefixFilter::None,
        PrefixFilter::None,
        PrefixFilter::None,
        PrefixFilter::Prefix(1),
        PrefixFilter::Prefix(3),
        PrefixFilter::Segments {
            delim: b'/',
            count: 1,
        },
        up_to(b'/'),
        up_to(0xff),
    ][rng.below(8)]
}

/// How files are written, which a new dictionary or another open changes.
struct Policy<'a> {
    encoding: Encoding,
    dictionary: Option<&'a Arc<SharedDictionary>>,
    block: usize,
    prefix: PrefixFilter,
}

impl std::fmt::Debug for Policy<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            encoding, block, ..
        } = self;
        let dictionary = self.dictionary.is_some();
        write!(f, "{encoding:?} {block} {dictionary} {:?}", self.prefix)
    }
}

impl<'a> Policy<'a> {
    fn new(rng: &mut Rng, dictionary: &'a Arc<SharedDictionary>, prefix: PrefixFilter) -> Self {
        let codec = [Codec::None, Codec::Zstd, Codec::Zstd, Codec::Zstd][rng.below(4)];
        Self {
            encoding: Encoding {
                codec,
                raw_literals: codec == Codec::Zstd && rng.below(3) == 0,
            },
            dictionary: (codec == Codec::Zstd && rng.below(2) == 0).then_some(dictionary),
            block: [1, 256, 1024, 4096][rng.below(4)],
            prefix,
        }
    }

    fn builder(&self, pool: &ChunkPool, bottom: bool) -> RunBuilder<'a> {
        let mut builder = RunBuilder::in_pool(self.encoding, self.block, pool);
        builder.set_dictionary(self.dictionary);
        builder.prefix_filter(self.prefix, bottom);
        if bottom {
            builder.limit_filter_build_bytes(0);
        }
        builder
    }
}

/// What readers and workers keep between uses, shared by every case so that
/// state left by differently encoded files would show.
#[derive(Default)]
struct Buffers {
    point: Point,
    multi: multi::Workspace,
    merge: MergeWorkspace,
    scan: read::Scratch,
    work: Scratch,
}

type Finished = BTreeMap<(Kind, bool, bool), usize>;

/// A job, and the size its finished intervals reported.
struct Job {
    inputs: Vec<Id>,
    bottom: bool,
    size: u64,
}

/// A catalog, the updates it should show, and the jobs changing its files.
struct Case<'a> {
    rng: Rng,
    pool: &'a ChunkPool,
    policy: Policy<'a>,
    keys: Vec<Vec<u8>>,
    catalog: Catalog,
    map: Map,
    /// What each row should hold. Older ones have lower places in `current`.
    rows: BTreeMap<Id, Map>,
    next: Id,
    jobs: BTreeMap<Id, Job>,
    pieces: Vec<Piece>,
    /// How many jobs of each kind ended, at the bottom or not, and over
    /// several rows or one.
    finished: Finished,
    pinned: Option<(Arc<Picture>, Map)>,
    /// The key range of the damaged file, once there is one.
    damaged: Option<(Vec<u8>, Vec<u8>)>,
    failures: usize,
}

impl Case<'_> {
    fn id(&mut self) -> Id {
        self.next += 1;
        self.next
    }

    /// Mostly short values, among them those kept beside their key. Some are
    /// longer than a block or a page, and some of those do not compress.
    fn value(&mut self) -> Option<Vec<u8>> {
        let rng = &mut self.rng;
        let len = match rng.below(64) {
            0..14 => return None,
            14..18 => 0,
            18..30 => 1 + rng.below(4),
            30..57 => 5 + rng.below(60),
            57..61 => 1000 + rng.below(9000),
            61 => [32 << 10, 64 << 10][rng.below(2)] - 5 + rng.below(8),
            _ => 40_000 + rng.below(80_000),
        };
        Some(if rng.below(3) == 0 {
            (0..len).map(|_| rng.next() as u8).collect()
        } else {
            text(rng.next() as usize, len)
        })
    }

    /// Adds a newer row over some of the keys, in up to four files, the first
    /// of them damaged if that is asked for and possible.
    fn flush(&mut self, damage: bool) {
        let from = self.rng.below(self.keys.len());
        let to = from + 1 + self.rng.below(self.keys.len() - from);
        let share = 1 + self.rng.below(4);
        let mut rows = Vec::new();
        for i in from..to {
            if rows.is_empty() || self.rng.below(share) == 0 {
                rows.push((self.keys[i].clone(), self.value()));
            }
        }
        let bottom = self.catalog.current.rows.is_empty();
        let waiting = self.rng.below(2) == 0;
        let mut encoder = Flush::new(self.policy.encoding, self.policy.dictionary);
        let mut files = Vec::new();
        for part in rows.chunks(rows.len().div_ceil(1 + self.rng.below(4))) {
            let records = part.iter().map(|(key, value)| Record {
                key,
                seq: 1,
                value: update(value),
            });
            if waiting {
                let mut streams = Vec::new();
                encoder
                    .flush_streams(self.pool, self.policy.prefix, records, &mut streams)
                    .unwrap();
                files.extend(streams.into_iter().map(Data::Waiting));
            } else {
                let mut builder = self.policy.builder(self.pool, bottom);
                for r in records {
                    builder.add_catalog(r.key, r.value).unwrap();
                }
                files.push(Data::Packed(builder.finish()));
            }
        }
        if damage {
            // Uncompressed blocks are checked when a store opens, not at
            // each read.
            let hit = match &mut files[0] {
                Data::Waiting(keys) => Arc::get_mut(keys).unwrap().damage_value(),
                Data::Packed(run) if self.policy.encoding.codec == Codec::Zstd => {
                    *run = run.damaged_at(self.rng.below(run.frame_bytes()));
                    true
                }
                Data::Packed(_) => false,
            };
            let file = File::new(self.pool.ledger(), files[0].clone());
            let (first, last) = file.bounds();
            self.damaged = hit.then(|| (first.to_vec(), last.to_vec()));
        }
        let batch = Batch::from_data(self.pool, files.into_iter());
        let id = self.id();
        self.catalog.flush(1, id, None, batch).unwrap();
        self.rows.insert(id, rows.iter().cloned().collect());
        self.map.extend(rows);
    }

    /// Starts a job over neighbouring rows that one could take, preferably
    /// over several.
    fn start(&mut self) {
        let rows = &self.catalog.current.rows;
        let alike = |at: usize| {
            let fits = |r: &&Row| r.form == rows[at].form && r.owner.is_none();
            rows[at..].iter().take_while(fits).count()
        };
        let at = (0..4).map(|_| self.rng.below(rows.len()));
        let at = at.max_by_key(|&at| alike(at).min(2)).unwrap();
        let (form, len) = (rows[at].form, alike(at));
        // Some rows gather at the bottom before the first job.
        let few = rows.len() < 4 && self.rng.below(4) != 0;
        if len == 0 || form == Form::Gathered || few {
            return;
        }
        let end = at + len.min(1 + self.rng.below(len + 1));
        let kind = match form {
            Form::Stripe => Kind::Fold,
            // A merge joins rows, and nothing else calls for one.
            _ if end - at > 1 && self.rng.below(3) == 0 => Kind::Merge,
            _ => Kind::Gather,
        };
        let (older, owned) = (&rows[..at], &rows[at..end]);
        let bottom = Coverage::Job { kind, older, owned }.may_forget();
        if kind == Kind::Fold && !bottom && owned.len() == 1 {
            return;
        }
        let ids: Vec<Id> = owned.iter().map(|r| r.id).collect();
        let piece = piece(self.id(), kind, 1 + self.rng.below(5) as u32);
        let current = &self.catalog.current;
        let prepared = current
            .prepare_rows(self.pool, piece, &ids, bottom)
            .unwrap();
        let of = prepared.active.done.len() as u32;
        self.catalog.begin(prepared).unwrap();
        let job = Job {
            inputs: ids,
            bottom,
            size: 0,
        };
        self.jobs.insert(piece.job, job);
        self.pieces
            .extend((0..of).map(|index| Piece { index, of, ..piece }));
    }

    /// Builds one interval of a job. Its output is sometimes lost, as by a
    /// worker that fails, and the interval left to do again.
    fn work(&mut self, buffers: &mut Buffers) {
        let at = self.rng.below(self.pieces.len());
        let piece = self.pieces[at];
        let work = self.catalog.take(piece).unwrap();
        let bottom = work.is_bottom();
        let output = work
            .build_with(self.pool, &mut buffers.work, self.policy.prefix, || {
                self.policy.builder(self.pool, bottom)
            })
            .unwrap();
        if self.rng.below(8) == 0 {
            return;
        }
        self.jobs.get_mut(&piece.job).unwrap().size += output.size;
        let (_, finished) = self.catalog.apply(output).unwrap();
        self.pieces.swap_remove(at);
        if finished.is_some() {
            self.check_output(piece);
        }
    }

    /// The output of a finished job holds the newest update of each key in
    /// its inputs, deletions too unless nothing lies below, and is as large
    /// as its intervals said.
    fn check_output(&mut self, piece: Piece) {
        let job = self.jobs.remove(&piece.job).unwrap();
        let several = job.inputs.len() > 1;
        let shape = (piece.kind, job.bottom, several);
        *self.finished.entry(shape).or_default() += 1;
        let mut want = Map::new();
        for id in job.inputs {
            want.extend(self.rows.remove(&id).unwrap());
        }
        if job.bottom {
            want.retain(|_, value| value.is_some());
        }
        let size: usize = want
            .iter()
            .map(|(key, value)| input_len(key, update(value)))
            .sum();
        assert_eq!(job.size, size as u64, "{piece:?}");
        let rows = &self.catalog.current.rows;
        let Some(row) = rows.iter().find(|row| row.id == piece.job) else {
            assert!(want.is_empty(), "{piece:?}");
            return;
        };
        let alone = Picture::new(self.pool.ledger(), 1, 0, vec![row.clone()]);
        let (mut merge, mut spare) = (MergeWorkspace::default(), read::Scratch::default());
        let end = End::Range(Bound::Unbounded);
        let mut scan = Scan::new(&alone, &[], end, None, &mut merge, &mut spare).unwrap();
        let mut held = Map::new();
        while scan.advance().unwrap() {
            let (key, delete) = scan.head().unwrap();
            let key = key.to_vec();
            let value = (!delete).then(|| live(scan.record().unwrap().value).unwrap());
            held.insert(key, value);
        }
        assert!(held == want, "{piece:?} {:02x?}", held.keys());
        self.rows.insert(piece.job, want);
    }

    /// Reads the current picture, and the one pinned some steps ago.
    fn check(&mut self, buffers: &mut Buffers, cache: Option<&BlockCache>, context: &str) {
        self.read(buffers, cache, context);
        if let Some((picture, map)) = self.pinned.take() {
            let now = std::mem::replace(&mut self.catalog.current, picture);
            let map = std::mem::replace(&mut self.map, map);
            self.read(buffers, cache, &format!("{context} pinned"));
            let picture = std::mem::replace(&mut self.catalog.current, now);
            self.pinned = Some((picture, std::mem::replace(&mut self.map, map)));
        }
        if self.rng.below(6) == 0 {
            self.pinned = Some((self.catalog.pin(), self.map.clone()));
        }
    }

    /// Looks up every key and probes near them, one by one and many at once,
    /// and scans from anywhere, leaving some scans partway and some values
    /// unread.
    fn read(&mut self, buffers: &mut Buffers, cache: Option<&BlockCache>, context: &str) {
        let picture = self.catalog.pin();
        let Buffers {
            point,
            multi,
            merge,
            scan,
            ..
        } = buffers;
        let Self {
            rng,
            keys,
            map,
            damaged,
            failures,
            ..
        } = self;
        let held = |key: &[u8]| {
            let range = damaged.as_ref();
            range.is_some_and(|(first, last)| &first[..] <= key && key <= &last[..])
        };
        let probes: Vec<_> = (0..16).map(|_| near(rng, keys)).collect();
        for key in keys.iter().chain(&probes) {
            match point.lookup(&picture, key, cache) {
                Ok(found) => {
                    let found = found.and_then(|version| live(version.value));
                    let want = map.get(key).cloned().flatten();
                    assert_eq!(found, want, "{context} {key:02x?}");
                }
                Err(error) => {
                    assert!(held(key), "{context} {key:02x?} {error}");
                    *failures += 1;
                }
            }
        }
        // In any order, with keys twice.
        let mut order = *rng;
        let batch: Vec<&[u8]> = (0..32)
            .map(|_| match order.below(keys.len() + probes.len()) {
                at if at < keys.len() => &keys[at][..],
                at => &probes[at - keys.len()],
            })
            .collect();
        multi.prepare(&batch, PartitionKey::default(), 1);
        match multi.cut(&batch, KeyPrefix::new(1), |_| &[], Some(&picture), None) {
            Ok(()) => {
                for (key, found) in batch.iter().zip(multi.found()) {
                    let want = map.get(*key).and_then(Option::as_deref);
                    assert_eq!(found, want, "{context} {key:02x?}");
                }
            }
            Err(error) => {
                assert!(batch.iter().any(|key| held(key)), "{context} {error}");
                *failures += 1;
            }
        }
        for _ in 0..6 {
            let start = near(rng, keys);
            let stop = near(rng, keys);
            let shared = start.iter().zip(&stop).take_while(|(a, b)| a == b).count();
            let (end, common) = match rng.below(5) {
                0 | 1 => (End::Prefix(&start), Some(&start[..])),
                2 => (End::Range(Bound::Unbounded), None),
                3 => (End::Range(Bound::Included(&stop)), Some(&start[..shared])),
                _ => (End::Range(Bound::Excluded(&stop)), Some(&start[..shared])),
            };
            let context = format!("{context} scan {start:02x?} {stop:02x?}");
            let probe = common.and_then(|prefix| self.policy.prefix.probe(prefix));
            let mut want = map
                .range(start.clone()..)
                .take_while(|(key, _)| end.admits(key))
                .filter_map(|(key, value)| Some((key, value.as_deref()?)));
            let left = [usize::MAX, rng.below(8)][rng.below(2)];
            let mut read = || -> Result<(), CorruptRun> {
                let mut cursor = Scan::new(&picture, &start, end, probe.as_ref(), merge, scan)?;
                for _ in 0..left {
                    let more = cursor.advance();
                    // An error stays, and so does the end.
                    if more != Ok(true) {
                        assert_eq!(cursor.advance(), more, "{context}");
                    }
                    if !more? {
                        assert_eq!(want.next(), None, "{context}");
                        assert!(cursor.head().is_none());
                        break;
                    }
                    let (key, delete) = cursor.head().unwrap();
                    if delete {
                        assert_eq!(map.get(key), Some(&None), "{context} {key:02x?}");
                        continue;
                    }
                    let (expected, value) = want.next().unwrap();
                    assert_eq!(key, expected, "{context}");
                    if rng.below(4) != 0 {
                        let record = cursor.record();
                        if let Err(error) = record {
                            assert_eq!(cursor.record().unwrap_err(), error);
                            assert_eq!(cursor.advance(), Err(error));
                            return Err(error);
                        }
                        let Record {
                            key, value: got, ..
                        } = record?;
                        let want = (&expected[..], Value::Bytes(value));
                        assert_eq!((key, got), want, "{context}");
                    }
                }
                Ok(())
            };
            if let Err(error) = read() {
                let crossed = damaged
                    .as_ref()
                    .is_some_and(|(first, last)| start <= *last && end.admits(first.max(&start)));
                assert!(crossed, "{context} {error}");
                *failures += 1;
            }
        }
    }
}

fn pictures(seed: u64, cases: usize) {
    let mut seeds = Rng(seed);
    let ledger = Ledger::new();
    let dictionary = dictionary(&ledger);
    let mut buffers = Buffers::default();
    let mut finished = Finished::new();
    let (mut failures, mut copied) = (0, 0);
    for number in 0..cases {
        let mut rng = Rng(seeds.next());
        let pool = ChunkPool::new(0);
        let rule = rule(&mut rng);
        let cache = (rng.below(2) == 0)
            .then(|| BlockCache::new(1 << 20, raw_block_cap(MAX_BLOCK_SIZE), pool.ledger()));
        let (count, longest) = (2 + rng.below(120), [12, 96, 600][rng.below(3)]);
        let mut keys = edge_keys(&mut rng, count, longest);
        if rng.below(4) == 0 {
            keys.push(vec![0xff; MAX_KEY_LEN]);
        }
        let damage = rng.below(4) == 0;
        let mut case = Case {
            keys,
            policy: Policy::new(&mut rng, &dictionary, rule),
            rng,
            pool: &pool,
            catalog: Catalog::new(&pool, 1),
            map: Map::new(),
            rows: BTreeMap::new(),
            next: 0,
            jobs: BTreeMap::new(),
            pieces: Vec::new(),
            finished: Finished::new(),
            pinned: None,
            damaged: None,
            failures: 0,
        };
        for step in 0..60 {
            if case.rng.below(8) == 0 {
                case.policy = Policy::new(&mut case.rng, &dictionary, rule);
            }
            let rows = case.catalog.current.rows.len();
            // A job that read the damaged file would fail.
            let work = case.damaged.is_none();
            if step > 0 && (rows == 0 || rows < ROWS && case.rng.below(4) == 0) {
                case.flush(damage && work && step >= 40);
            } else if work && rows > 0 && case.catalog.jobs.len() < JOBS && case.rng.below(2) == 0 {
                case.start();
            } else if work && !case.pieces.is_empty() {
                case.work(&mut buffers);
            } else if step > 0 {
                continue;
            }
            let (rows, policy) = (&case.catalog.current, &case.policy);
            let context = format!("case {number} step {step} rows {rows:?} {policy:?}");
            case.check(&mut buffers, cache.as_ref(), &context);
        }
        for (shape, jobs) in std::mem::take(&mut case.finished) {
            *finished.entry(shape).or_default() += jobs;
        }
        failures += case.failures;
        copied += pool.counters().blocks_reused;
        drop((case, cache));
        buffers.work = Scratch::default();
        assert_eq!(pool.ledger().used(), 0, "case {number}");
    }
    // A merge joins several rows and forgets nothing. One row alone is folded
    // only at the bottom.
    assert_eq!(finished.len(), 1 + 4 + 3, "{finished:?}");
    assert!(failures > 0);
    assert!(copied > 0, "no fold copied a block as it was");
}

#[test]
fn pictures_read_like_the_newest_updates_while_jobs_change_their_files() {
    pictures(0x7069_6374, 24);
}

#[test]
#[ignore = "long picture model campaign"]
fn long_pictures_read_like_the_newest_updates_while_jobs_change_their_files() {
    pictures(campaign_seed(0x7069_6374), 1500);
}

#[test]
fn a_scan_decodes_no_value_of_a_replaced_update() {
    let pool = ChunkPool::new(0);
    let dictionary = dictionary(pool.ledger());
    let policy = Policy {
        encoding: Codec::Zstd.into(),
        dictionary: Some(&dictionary),
        block: MAX_BLOCK_SIZE,
        prefix: PrefixFilter::None,
    };
    // Too random to compress as far as the keys do, so that blocks keep the
    // two apart.
    let value = |i: u32, id: u64| {
        let mut rng = Rng(u64::from(i) << 8 | id);
        let mut value = text(i as usize, 440);
        value.extend((0..64).map(|_| rng.next() as u8));
        value
    };
    // A bottom file has no key filter and decodes its blocks whole, so the
    // two rows with the same keys lie above one with a later key.
    let mut catalog = Catalog::new(&pool, 1);
    let mut blocks = 0;
    for (id, keys) in [(1, 2000..2001u32), (2, 0..2000), (3, 0..2000)] {
        let mut builder = policy.builder(&pool, id == 1);
        for i in keys {
            builder
                .add_catalog(&i.to_be_bytes(), Value::Bytes(&value(i, id)))
                .unwrap();
        }
        let run = builder.finish();
        blocks = run.block_count() as u64;
        let batch = Batch::packed(&pool, vec![run]);
        catalog.flush(1, id, None, batch).unwrap();
    }
    let (mut merge, mut spare) = (MergeWorkspace::default(), read::Scratch::default());
    let end = End::Range(Bound::Unbounded);
    let mut scan = Scan::new(&catalog.current, &[], end, None, &mut merge, &mut spare).unwrap();
    while scan.advance().unwrap() {
        let record = scan.record().unwrap();
        let i = u32::from_be_bytes(record.key.try_into().unwrap());
        let newest = if i < 2000 { 3 } else { 1 };
        assert_eq!(record.value, Value::Bytes(&value(i, newest)));
    }
    drop(scan);
    assert_eq!(merge.blocks_loaded(), 2 * blocks + 1);
    assert_eq!(merge.values_loaded(), blocks + 1);
}
