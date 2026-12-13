use super::*;
use crate::test_support::HANG_GUARD;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;

fn setup() -> (Engine, Keyspace, Vec<Vec<u8>>) {
    let engine = Engine::in_memory(Options {
        partitions: Some(4),
        memory_limit: Some(64 << 20),
        background_compaction: None,
        ..Options::default()
    })
    .unwrap();
    let ks = engine.ks();
    let mut keys = BTreeMap::new();
    for i in 0..1000u32 {
        let key = i.to_le_bytes().to_vec();
        keys.entry(ks.partition_of(&key)).or_insert(key);
        if keys.len() == 4 {
            break;
        }
    }
    assert_eq!(keys.len(), 4);
    (engine, ks, keys.into_values().collect())
}

fn batch(ks: &Keyspace, keys: &[Vec<u8>], value: u8) -> WriteBatch {
    let mut batch = WriteBatch::new();
    for round in 0..16 {
        for key in keys {
            batch.put(ks, key, &[value, round]);
        }
    }
    batch
}

// Keep the first writer outside the locks until the chosen followers
// are queued. The first group of followers is therefore deterministic.
fn pause(
    engine: &Engine,
    f: impl Fn(Event) + Send + Sync + 'static,
) -> (Receiver<Event>, Sender<()>) {
    let (events, rx) = mpsc::channel();
    let (release, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    let once = AtomicBool::new(true);
    *engine.core.wide.hook.lock().unwrap() = Some(Arc::new(move |e| match e {
        Event::Leading if once.swap(false, Ordering::Relaxed) => {
            events.send(e).unwrap();
            wait.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }
        Event::Queued => events.send(e).unwrap(),
        _ => f(e),
    }));
    (rx, release)
}

fn expect(rx: &Receiver<Event>, event: Event) {
    assert_eq!(rx.recv_timeout(HANG_GUARD).unwrap(), event);
}

#[test]
fn wide_snapshot_cannot_cut_a_helper_group() {
    let (engine, ks, keys) = setup();
    let (leader, follower) = (batch(&ks, &keys, 1), batch(&ks, &keys, 2));
    engine.write(&leader).unwrap();
    let before = engine.snapshot();
    let (inserted, arrived) = mpsc::channel();
    let (resume, go) = mpsc::channel();
    let go = Mutex::new(go);
    let once = AtomicBool::new(true);
    let (rx, release) = pause(&engine, move |e| {
        if e == Event::Published || (e == Event::Inserted && once.swap(false, Ordering::Relaxed)) {
            inserted.send(e).unwrap();
            go.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
        }
    });
    thread::scope(|scope| {
        let a = scope.spawn(|| engine.write(&leader).unwrap());
        expect(&rx, Event::Leading);
        let b = scope.spawn(|| engine.write(&follower).unwrap());
        expect(&rx, Event::Queued);
        release.send(()).unwrap();
        let x = arrived.recv_timeout(HANG_GUARD).unwrap();
        let y = arrived.recv_timeout(HANG_GUARD).unwrap();
        assert_ne!(x, y);
        let (started, ready) = mpsc::channel();
        let shared = &engine;
        let snap = scope.spawn(move || {
            started.send(()).unwrap();
            shared.snapshot()
        });
        ready.recv_timeout(HANG_GUARD).unwrap();
        for part in &engine.core.partitions {
            assert!(matches!(
                part.state.try_read(),
                Err(std::sync::TryLockError::WouldBlock)
            ));
        }
        resume.send(()).unwrap();
        resume.send(()).unwrap();
        a.join().unwrap();
        b.join().unwrap();
        let after = snap.join().unwrap();
        for key in &keys {
            assert_eq!(
                before.reader().get(&ks, key).unwrap(),
                Some([1, 15].as_slice())
            );
            assert_eq!(
                after.reader().get(&ks, key).unwrap(),
                Some([2, 15].as_slice())
            );
        }
    });
}

#[test]
fn wide_overlapping_updates_follow_returned_ranges() {
    let (engine, ks, keys) = setup();
    let batches = [1, 2, 3].map(|v| batch(&ks, &keys, v));
    let (rx, release) = pause(&engine, |_| {});
    let first = engine.core.current_seq();
    thread::scope(|s| {
        let mut handles = Vec::new();
        for (i, b) in batches.iter().enumerate() {
            handles.push(s.spawn(|| engine.write_seq(b).unwrap()));
            expect(
                &rx,
                if i == 0 {
                    Event::Leading
                } else {
                    Event::Queued
                },
            );
        }
        release.send(()).unwrap();
        for (i, h) in handles.into_iter().enumerate() {
            assert_eq!(h.join().unwrap(), first + (i as u64 + 1) * 64);
        }
    });
    for (i, key) in keys.iter().enumerate() {
        assert_eq!(
            engine.get_seq(key),
            Some((first + 189 + i as u64, vec![3, 15]))
        );
    }
}

#[test]
fn wide_dropped_member_consumes_no_range_or_live_update() {
    let (engine, ks, keys) = setup();
    let doomed = engine.keyspace("doomed").unwrap();
    let mut rejected = batch(&ks, &keys, 9);
    rejected.put(&doomed, b"drop", b"v");
    rejected.put(&ks, b"only-in-rejected", b"v");
    let good = batch(&ks, &keys, 1);
    let (rx, release) = pause(&engine, |_| {});
    thread::scope(|s| {
        let leader = s.spawn(|| engine.write_seq(&good));
        expect(&rx, Event::Leading);
        let bad = s.spawn(|| engine.write_seq(&rejected));
        expect(&rx, Event::Queued);
        let sibling = s.spawn(|| engine.write_seq(&good));
        expect(&rx, Event::Queued);
        engine.drop_keyspace("doomed").unwrap();
        let start = engine.core.current_seq();
        release.send(()).unwrap();
        assert_eq!(leader.join().unwrap().unwrap(), start + 64);
        assert!(matches!(
            bad.join().unwrap(),
            Err(UpdateError::KeyspaceDropped)
        ));
        assert_eq!(sibling.join().unwrap().unwrap(), start + 128);
        assert_eq!(engine.core.current_seq(), start + 128);
        assert_eq!(ks.get(b"only-in-rejected").unwrap(), None);
        assert_eq!(ks.get(&keys[0]).unwrap(), Some(vec![1, 15]));
    });
}

#[test]
fn wide_participant_panic_returns_all_claims_and_releases_queue() {
    for fault in [Event::Claimed, Event::Published] {
        let (engine, ks, keys) = setup();
        let (first, second) = (batch(&ks, &keys, 1), batch(&ks, &keys, 2));
        let (tx, claimed) = mpsc::channel();
        let claimed = Mutex::new(claimed);
        let (rx, release) = pause(&engine, move |e| {
            if e == Event::Claimed {
                tx.send(()).unwrap();
            }
            if e == Event::Published {
                claimed.lock().unwrap().recv_timeout(HANG_GUARD).unwrap();
            }
            if e == fault {
                panic!("injected participant panic");
            }
        });
        thread::scope(|s| {
            let leader = s.spawn(|| engine.write(&first));
            expect(&rx, Event::Leading);
            let helper = s.spawn(|| engine.write(&second));
            expect(&rx, Event::Queued);
            release.send(()).unwrap();
            for (result, event) in [
                (leader.join(), Event::Published),
                (helper.join(), Event::Claimed),
            ] {
                if event == fault {
                    assert!(result.is_err());
                } else {
                    result.unwrap().unwrap();
                }
            }
        });
        for key in &keys {
            assert_eq!(ks.get(key).unwrap(), Some(vec![2, 15]));
        }
        engine.write(&first).unwrap();
        assert!(!engine.core.wide.lock().busy);
    }
}
