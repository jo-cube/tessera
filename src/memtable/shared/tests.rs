use super::*;
use std::collections::BTreeMap;
use std::sync::Barrier;
use std::thread;

#[test]
fn a_group_past_the_end_leaves_the_clock_exhausted() {
    let clock = Clock::default();
    clock.restore(Clock::MAX - 1);
    assert_eq!(clock.draw(2), None);
    assert_eq!(clock.current(), Clock::MAX);
    // Observe a concurrent draw between its addition and its reset.
    clock.issued.fetch_add(1, AcqRel);
    assert_eq!(clock.current(), Clock::MAX);
    assert_eq!(clock.draw(1), None);
}

#[test]
fn concurrent_draws_cannot_reuse_an_exhausted_number() {
    for len in [1, u32::MAX] {
        let clock = Clock::default();
        clock.restore(Clock::MAX - u64::from(len));
        let ready = Barrier::new(4);
        thread::scope(|s| {
            let draws = [(); 4].map(|_| {
                s.spawn(|| {
                    ready.wait();
                    let stamp = clock.draw(len);
                    assert_eq!(clock.current(), Clock::MAX);
                    stamp
                })
            });
            let stamps = draws.map(|t| t.join().unwrap());
            assert_eq!(
                stamps.into_iter().flatten().collect::<Vec<_>>(),
                [Clock::MAX]
            );
        });
        assert_eq!(clock.draw(1), None);
    }
}

fn put<'a>(space: u32, key: &'a [u8], val: &'a [u8]) -> Op<'a> {
    Op {
        space,
        key,
        value: Some(val),
    }
}
use hooks::pause;

fn stopped(at: fn(Stage) -> bool, during: impl FnOnce(&Table), ops: &[Op<'_>]) -> Work {
    let t = &Table::new(2048, u32::MAX).unwrap();
    let (install, paused, go) = pause(at);
    thread::scope(|s| {
        let worker = s.spawn(move || {
            install();
            let mut work = Work::default();
            t.write(ops, &mut work).unwrap();
            work
        });
        paused.recv().unwrap();
        during(t);
        go.send(()).unwrap();
        worker.join().unwrap()
    })
}

#[test]
fn a_late_winner_remains_reachable_past_completed_updates() {
    for stage in [Stage::Linked(2), Stage::Published] {
        let t = &Table::new(20_000, u32::MAX).unwrap();
        let w = &mut Work::default();
        t.write(&[put(1, b"k", b"old")], w).unwrap();
        let old = t.snapshot().unwrap();
        let before = matches!(stage, Stage::Linked(_));
        let (install, paused, go) = pause(move |s| {
            s == if before {
                Stage::Linked(2)
            } else {
                Stage::Published
            }
        });
        thread::scope(|s| {
            let worker = s.spawn(move || {
                install();
                t.write(&[put(1, b"k", b"slow")], &mut Work::default())
                    .unwrap()
            });
            paused.recv().unwrap();
            let op = Op {
                space: 1,
                key: b"k",
                value: None,
            };
            for _ in 0..100 {
                t.write(&[op; 100], w).unwrap();
            }
            let middle = t.snapshot().unwrap();
            assert_eq!(middle.get(1, b"k").unwrap().value(), None);
            go.send(()).unwrap();
            let seq = worker.join().unwrap();
            assert_eq!(seq, if before { 10_002 } else { 2 });
            assert_eq!(old.get(1, b"k").unwrap().value().unwrap(), b"old");
            assert_eq!(middle.get(1, b"k").unwrap().value(), None);
            let visits = std::rc::Rc::new(std::cell::Cell::new(0));
            let count = visits.clone();
            hooks::HOOK.set(Some(Box::new(move |step| {
                if matches!(step, Stage::Visit) {
                    count.set(count.get() + 1);
                }
            })));
            let frozen = t.freeze().unwrap();
            let row = frozen.get(1, b"k").unwrap();
            assert_eq!(row.value(), before.then_some(&b"slow"[..]));
            assert_eq!(frozen.scan(0, b"").next().unwrap().seq, row.seq);
            assert!(visits.get() <= 4);
            hooks::HOOK.set(None);
        });
    }
}

#[test]
fn reseeking_discards_the_old_path_and_bound() {
    let t = Table::new(20_000, u32::MAX).unwrap();
    let w = &mut Work::default();
    let empty = t.snapshot().unwrap();
    let mut c = empty.scan(0, b"");
    for i in 0..256u32 {
        t.write(&[put(i % 2, &i.to_be_bytes(), b"")], w).unwrap();
    }
    let old = t.snapshot().unwrap();
    c.seek(old, 0, &128u32.to_be_bytes());
    assert_eq!(c.next().unwrap().seq, 129);
    t.write(&[put(0, b"", b"")], w).unwrap();
    let new = t.freeze().unwrap();
    for view in [new, empty, old, new] {
        for (space, start) in [
            (0, &b""[..]),
            (1, b""),
            (2, b""),
            (0, b"\x00\x00\x00\x7f"),
            (0, b"\x00"),
        ] {
            c.seek(view, space, start);
            let expected = view
                .scan(0, b"")
                .filter(|r| (r.space(), r.key()) >= (space, start));
            assert!(
                c.by_ref()
                    .map(|row| row.seq)
                    .eq(expected.map(|row| row.seq))
            );
        }
    }
}

#[test]
fn every_byte_sorts_between_its_prefix_and_the_next_byte() {
    let t = Table::new(600, u32::MAX).unwrap();
    let w = &mut Work::default();
    for i in (0..=255).rev() {
        t.write(&[put(1, &[i, 0], b""), put(1, &[i], b"")], w)
            .unwrap();
    }
    t.write(
        &[put(1, b"", b""), put(0, b"z", b""), put(u32::MAX, b"", b"")],
        w,
    )
    .unwrap();
    let v = t.freeze().unwrap();
    let mut c = v.scan(1, b"");
    assert_eq!(c.next().unwrap().key(), b"");
    for i in 0..=255 {
        for k in [&[i][..], &[i, 0][..]] {
            assert_eq!(c.next().unwrap().seq, v.get(1, k).unwrap().seq);
            assert_eq!(v.scan(1, k).next().unwrap().key(), k);
        }
    }
    assert_eq!(c.next().unwrap().space(), u32::MAX);
    assert!(c.next().is_none());
    assert!(t.charged() as u64 >= w.payload);
}

#[test]
fn a_partial_batch_can_lose_install_order_and_win_sequence_order() {
    let t = &Table::new(2048, u32::MAX).unwrap();
    let (install, paused, go) = pause(|s| matches!(s, Stage::Linked(1)));
    thread::scope(|s| {
        let worker = s.spawn(move || {
            install();
            let mut ops = vec![put(8, b"x", b"early"); PAGE + 1];
            ops[0] = put(1, b"x", b"first");
            ops[PAGE] = put(8, b"x", b"last");
            t.write(&ops, &mut Work::default()).unwrap()
        });
        paused.recv().unwrap();
        let empty = t.snapshot().unwrap();
        assert!(empty.scan(0, b"").next().is_none());
        assert_eq!(
            t.write(&[put(1, b"x", b"second")], &mut Work::default()),
            Ok(1)
        );
        let cut = t.snapshot().unwrap();
        go.send(()).unwrap();
        assert_eq!(worker.join().unwrap(), 2);
        assert!(empty.get(1, b"x").is_none());
        assert_eq!(cut.get(1, b"x").unwrap().value().unwrap(), b"second");
        assert!(cut.get(8, b"x").is_none());
        let frozen = t.freeze().unwrap();
        assert_eq!(frozen.get(1, b"x").unwrap().value().unwrap(), b"first");
        assert_eq!(frozen.get(8, b"x").unwrap().value().unwrap(), b"last");
        assert_eq!(frozen.scan(0, b"").count(), 2);
    });
}

#[test]
fn an_interrupted_publication_never_delays_the_next_writer() {
    for after in [false, true] {
        let ops = [put(1, b"a", b"v"), put(2, b"b", b"w")];
        stopped(
            if after {
                |s| matches!(s, Stage::Published)
            } else {
                |s| matches!(s, Stage::Publishing)
            },
            |t| {
                let saved = t.snapshot().unwrap();
                let count = if after { 2 } else { 0 };
                assert_eq!(saved.bound(), count);
                assert_eq!(
                    t.write(&[put(3, b"c", b"z")], &mut Work::default()),
                    Ok(count + 1)
                );
                assert_eq!(saved.scan(0, b"").count(), count as usize);
                assert_eq!(
                    t.snapshot().unwrap().scan(0, b"").count(),
                    count as usize + 1
                );
            },
            &ops,
        );
    }
}

#[test]
fn two_bounds_settle_whole_batches_and_ignore_partial_ones() {
    for partial in [false, true] {
        let t = &Table::new(16, u32::MAX).unwrap();
        let (install, paused, go) = pause(move |s| {
            s == if partial {
                Stage::Linked(1)
            } else {
                Stage::Numbered
            }
        });
        thread::scope(|s| {
            let writer = s.spawn(move || {
                install();
                let mut work = Work::default();
                let first = t
                    .write(&[put(1, b"a", b"a"), put(2, b"b", b"b")], &mut work)
                    .unwrap();
                (first, work.published_again)
            });
            paused.recv().unwrap();
            let low = t.snapshot().unwrap();
            let seq = t
                .write(&[put(3, b"c", b"c")], &mut Work::default())
                .unwrap();
            let high = t.snapshot().unwrap();
            assert_eq!(low.bound() + 1, seq);
            assert_eq!(high.bound(), seq);
            let gate = &std::sync::Arc::new(Barrier::new(2));
            let readers: Vec<_> = [low, high]
                .into_iter()
                .enumerate()
                .map(|(i, v)| {
                    let gate = gate.clone();
                    s.spawn(move || {
                        gate.wait();
                        assert!(
                            v.get(i as u32 + 1, if i == 0 { b"a" } else { b"b" })
                                .is_none()
                        );
                        assert_eq!(v.scan(0, b"").count(), i);
                    })
                })
                .collect();
            for r in readers {
                r.join().unwrap();
            }
            let later = t.snapshot().unwrap();
            assert_eq!(later.scan(0, b"").count(), if partial { 1 } else { 3 });
            go.send(()).unwrap();
            let (first, lost) = writer.join().unwrap();
            assert!(first > seq);
            assert_eq!(lost, u64::from(!partial));
            assert_eq!(low.scan(0, b"").count(), 0);
            assert_eq!(high.scan(0, b"").count(), 1);
            assert_eq!(later.scan(0, b"").count(), if partial { 1 } else { 3 });
            assert_eq!(t.freeze().unwrap().get(2, b"b").unwrap().seq, first + 1);
        });
    }
}

#[test]
fn a_cursor_keeps_its_remaining_keys_across_splits_and_replacements() {
    let t = &Table::new(2048, u32::MAX).unwrap();
    let w = &mut Work::default();
    t.write(
        &[put(1, b"a", b"a"), put(1, b"ax", b"x"), put(1, b"z", b"z")],
        w,
    )
    .unwrap();
    let mut cursor = t.snapshot().unwrap().scan(1, b"");
    assert_eq!(cursor.next().unwrap().key(), b"a");
    let (install, paused, go) = pause(|s| matches!(s, Stage::Linking));
    thread::scope(|s| {
        let worker = s.spawn(move || {
            install();
            let mut work = Work::default();
            t.write(&[put(1, b"ay", b"1")], &mut work).unwrap();
            assert!(work.routed_again > 0);
        });
        paused.recv().unwrap();
        t.write(
            &[put(1, b"az", b"2"), put(1, b"z", b"3"), put(0, b"", b"4")],
            w,
        )
        .unwrap();
        go.send(()).unwrap();
        worker.join().unwrap();
    });
    assert_eq!(cursor.next().unwrap().key(), b"ax");
    assert_eq!(cursor.next().unwrap().value().unwrap(), b"z");
    assert!(cursor.next().is_none());
    let keys: Vec<_> = t
        .freeze()
        .unwrap()
        .scan(1, b"ax")
        .map(|r| r.key().to_vec())
        .collect();
    assert_eq!(keys, [&b"ax"[..], b"ay", b"az", b"z"]);
}

#[test]
fn refusal_preserves_charge_contents_and_next_number() {
    let t = Table::new(2, 100_000).unwrap();
    let w = &mut Work::default();
    let op = put(1, b"a", b"");
    t.write(&[op], w).unwrap();
    let charge = t.charged();
    assert_eq!(t.write(&[op, op], w), Err(Error::Full));
    assert_eq!(
        t.write(&[put(0, b"b", &vec![0; 100_000])], w),
        Err(Error::Memory)
    );
    assert_eq!(t.charged(), charge);
    assert_eq!(t.snapshot().unwrap().scan(0, b"").count(), 1);
    assert_eq!(t.write(&[op], w), Ok(2));
}

#[test]
fn unwind_reports_failure_without_changing_existing_views() {
    for stage in [
        Stage::Reserved,
        Stage::Linked(2),
        Stage::Publishing,
        Stage::Numbered,
        Stage::Published,
    ] {
        let t = &Table::new(4, u32::MAX).unwrap();
        let op = put(5, b"k", b"v");
        t.write(&[op], &mut Work::default()).unwrap();
        let old = t.snapshot().unwrap();
        thread::scope(|s| {
            let worker = s.spawn(move || {
                hooks::HOOK.set(Some(Box::new(move |step| {
                    assert_ne!(
                        std::mem::discriminant(&step),
                        std::mem::discriminant(&stage)
                    );
                })));
                t.write(&[op, op], &mut Work::default()).unwrap();
            });
            assert!(worker.join().is_err());
        });
        assert_eq!(old.get(5, b"k").unwrap().seq, 1);
        assert_eq!(t.write(&[op], &mut Work::default()), Err(Error::Failed));
        assert!(matches!(t.snapshot(), Err(Error::Failed)));
        assert!(matches!(t.freeze(), Err(Error::Failed)));
    }
}

#[test]
fn concurrent_cuts_match_replay_by_sequence() {
    for seed in [19u64, 0x7301, 0xbac0] {
        let t = &Table::new(20000, u32::MAX).unwrap();
        let barrier = &Barrier::new(4);
        let mut log = Vec::new();
        let mut views = vec![t.snapshot().unwrap()];
        let mut bytes = 0;
        thread::scope(|s| {
            let threads: Vec<_> = (0..4)
                .map(|w| {
                    s.spawn(move || {
                        let mut state = seed + w;
                        let mut history = vec![];
                        let mut views = vec![];
                        let mut work = Work::default();
                        barrier.wait();
                        for step in 0..300 {
                            let mut rows = vec![];
                            for i in 0..1 + step % 13 {
                                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                                let n = (state >> 32) as usize;
                                let k = if i % 3 == 0 { (n % 8) as u64 } else { state };
                                let key = k.to_be_bytes()[..n % 9].to_vec();
                                let v = (!n.is_multiple_of(5)).then_some(state.to_be_bytes());
                                rows.push(((n % 3) as u32, key, v));
                            }
                            let ops: Vec<_> = rows
                                .iter()
                                .map(|(space, k, v)| Op {
                                    space: *space,
                                    key: k,
                                    value: v.as_ref().map(|x| x.as_slice()),
                                })
                                .collect();
                            let seq = t.write(&ops, &mut work).unwrap();
                            let view = t.snapshot().unwrap();
                            assert!(view.bound() >= seq + ops.len() as u64 - 1);
                            for op in &ops {
                                assert!(view.get(op.space, op.key).unwrap().seq >= seq);
                            }
                            if step % 49 == 0 {
                                views.push(view);
                            }
                            history.push((seq, rows));
                        }
                        (history, views, work)
                    })
                })
                .collect();
            for th in threads {
                let (h, v, work) = th.join().unwrap();
                log.extend(h);
                views.extend(v);
                bytes += work.payload;
            }
        });
        views.push(t.freeze().unwrap());
        assert!(t.charged() as u64 >= bytes);
        views.sort_by_key(|v| v.bound());
        log.sort_by_key(|(first, _)| *first);
        let mut model = BTreeMap::new();
        let mut next = 1;
        let mut batches = log.into_iter().peekable();
        for view in views {
            while batches
                .peek()
                .is_some_and(|(first, _)| *first <= view.bound())
            {
                let (first, rows) = batches.next().unwrap();
                assert!(first >= next);
                next = first;
                for (space, key, value) in rows {
                    model.insert((space, key), (next, value));
                    next += 1;
                }
            }
            assert!(view.bound() + 1 >= next);
            let mut scan = view.scan(0, b"");
            for ((space, key), (seq, value)) in &model {
                let check = |row: Row<'_>| {
                    assert_eq!(
                        (row.space(), row.key(), row.value(), row.seq),
                        (
                            *space,
                            key.as_slice(),
                            value.as_ref().map(|v| v.as_slice()),
                            *seq
                        )
                    );
                };
                check(scan.next().unwrap());
                check(view.get(*space, key).unwrap());
            }
            assert!(scan.next().is_none());
            for start in [vec![], vec![0], vec![0, 1, 2], vec![0xff; 9]] {
                let expected = model.range((1, start.clone())..).next().map(|(_, v)| v.0);
                assert_eq!(view.scan(1, &start).next().map(|r| r.seq), expected);
            }
        }
        assert!(batches.next().is_none());
    }
}

#[test]
fn a_reader_can_settle_a_ready_group_before_the_writer_draws() {
    let ops = [put(1, b"k", b"a"), put(2, b"k", b"b")];
    let work = stopped(
        |s| matches!(s, Stage::Ready),
        |t| {
            let old = t.snapshot().unwrap();
            assert_eq!(old.bound(), 0);
            assert!(old.get(2, b"k").is_none());
            let next = t.snapshot().unwrap();
            assert_eq!(next.bound(), 2);
            assert_eq!(next.scan(0, b"").count(), 2);
            assert!(old.get(1, b"k").is_none());
        },
        &ops,
    );
    assert_eq!(work.published_again, 1);
}

#[test]
fn an_old_snapshot_skips_whole_subtrees_of_newer_versions() {
    let t = Table::new(20_000, u32::MAX).unwrap();
    let mut work = Work::default();
    let mut views = Vec::new();
    for i in 0..10001u32 {
        t.write(&[put(1, b"k", &i.to_be_bytes())], &mut work)
            .unwrap();
        if i == 0 || i.is_power_of_two() {
            views.push((i, t.snapshot().unwrap()));
        }
    }
    let visits = std::rc::Rc::new(std::cell::Cell::new(0));
    let count = visits.clone();
    hooks::HOOK.set(Some(Box::new(move |step| {
        if matches!(step, Stage::Visit) {
            count.set(count.get() + 1)
        }
    })));
    for (i, v) in views {
        let row = v.get(1, b"k").unwrap();
        assert_eq!(row.value().unwrap(), i.to_be_bytes());
        assert!(visits.replace(0) <= 3 * 10001u32.ilog2());
    }
    hooks::HOOK.set(None);
}

#[test]
fn rows_survive_sealing_and_an_exact_chunk_between_pooled_appends() {
    let t = Table::new(64, 1 << 24).unwrap();
    let mut w = Work::default();
    let large = vec![42; crate::chunk::CHUNK_BYTES + 1];
    let key = vec![3; crate::block::MAX_KEY_LEN];
    t.write(&[put(1, b"", b"a"), put(2, &key, &large)], &mut w)
        .unwrap();
    let old = t.snapshot().unwrap();
    let small = vec![1; 1 << 14];
    for i in 0..32 {
        t.write(&[put(3, &[i], &small)], &mut w).unwrap();
    }
    let frozen = t.freeze().unwrap();
    assert_eq!(old.get(1, b"").unwrap().value().unwrap(), b"a");
    assert_eq!(old.get(2, &key).unwrap().value().unwrap(), large);
    assert_eq!(old.scan(0, b"").count(), 2);
    assert_eq!(frozen.scan(0, b"").count(), 34);
    assert!(t.charged() > w.payload as usize);
}

#[derive(Clone, Copy)]
struct Op<'a> {
    space: u32,
    key: &'a [u8],
    value: Option<&'a [u8]>,
}

#[derive(Debug, PartialEq)]
enum Error {
    Full,
    Memory,
    Failed,
}

impl Table {
    fn new(capacity: u32, limit: u32) -> Result<Self, Error> {
        let pool = ChunkPool::with_slots(0, arena::STRIPES + 1);
        pool.limit_arena(limit as usize, arena::STRIPES);
        let mut t = Self::create(&pool, Arc::new(Clock::default()));
        t.capacity = capacity;
        t.limit = limit;
        Ok(t)
    }
    fn write(&self, ops: &[Op<'_>], work: &mut Work) -> Result<u64, Error> {
        if self.clock.failed.load(Acquire) {
            return Err(Error::Failed);
        }
        if self.count() + ops.len() > self.capacity as usize {
            return Err(Error::Full);
        }
        let payload = ops
            .iter()
            .map(|op| op.key.len() + 4 + op.value.map_or(0, <[u8]>::len))
            .sum::<usize>();
        let charge = payload + ops.len() * ENTRY_OVERHEAD;
        if charge > self.limit as usize {
            return Err(Error::Memory);
        }
        let id = self
            .reserve(ops.len(), charge, self.limit as usize)
            .ok_or(Error::Memory)?;
        work.payload += payload as u64;
        Ok(self.install(
            id,
            ops.iter()
                .map(|op| (op.space.to_be_bytes(), op.key, op.value)),
            work,
        ) - (ops.len() as u64 - 1))
    }
    fn snapshot(&self) -> Result<View<'_>, Error> {
        if self.clock.failed.load(Acquire) {
            return Err(Error::Failed);
        }
        Ok(self.view(self.clock.current()))
    }
    fn freeze(&self) -> Result<View<'_>, Error> {
        self.arena.seal();
        self.snapshot()
    }
    fn charged(&self) -> usize {
        self.memory(0).charged
    }
}

impl<'a> View<'a> {
    fn get(self, space: u32, key: &[u8]) -> Option<Row<'a>> {
        self.find(Key {
            prefix: &space.to_be_bytes(),
            key,
        })
    }
    fn scan(self, space: u32, key: &[u8]) -> Cursor<'a> {
        let mut c = Cursor {
            view: self,
            path: Path::default(),
        };
        c.seek(self, space, key);
        c
    }
}
struct Cursor<'a> {
    view: View<'a>,
    path: Path,
}
impl<'a> Cursor<'a> {
    fn seek(&mut self, view: View<'a>, space: u32, key: &[u8]) {
        self.view = view;
        self.path.seek(
            view,
            Key {
                prefix: &space.to_be_bytes(),
                key,
            },
        )
    }
}
impl<'a> Iterator for Cursor<'a> {
    type Item = Row<'a>;
    fn next(&mut self) -> Option<Row<'a>> {
        self.path.next(self.view)
    }
}
