use super::*;
use std::sync::mpsc;

fn engine() -> Engine {
    Engine::in_memory(Options {
        background_compaction: None,
        ..Options::default()
    })
    .unwrap()
}

fn slot() -> Weak<BufferSlot> {
    LOCAL_BUFFERS.with(|local| Arc::downgrade(&local.borrow().last().unwrap().slot))
}

#[test]
fn thread_buffers_distinguish_engines_and_recreated_keyspaces() {
    let engines = [engine(), engine(), engine()];
    let spaces = engines
        .each_ref()
        .map(|engine| engine.keyspace("rows").unwrap());
    for (i, (engine, ks)) in engines.iter().zip(&spaces).enumerate() {
        ks.put(b"key", &[i as u8; 1024]).unwrap();
        engine.flush().unwrap();
    }
    for _ in 0..3 {
        for (i, ks) in spaces.iter().enumerate() {
            assert_eq!(
                ks.get(b"key").unwrap().as_deref(),
                Some(&[i as u8; 1024][..])
            );
        }
    }
    let old = engines[0].snapshot();
    engines[0].drop_keyspace("rows").unwrap();
    let fresh = engines[0].keyspace("rows").unwrap();
    fresh.put(b"key", b"new").unwrap();
    engines[0].flush().unwrap();
    assert_eq!(fresh.get(b"key").unwrap().as_deref(), Some(&b"new"[..]));
    assert_eq!(
        spaces[0].get(b"key").unwrap_err().kind(),
        ErrorKind::KeyspaceDropped
    );
    assert_eq!(
        old.reader().get(&spaces[0], b"key").unwrap(),
        Some(&[0; 1024][..])
    );
}

#[test]
fn engine_drop_frees_idle_buffers_on_a_living_thread() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    ks.put(b"key", &[7; 1024]).unwrap();
    engine.flush().unwrap();
    let core = Arc::downgrade(&engine.core);
    let (ready_tx, ready_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        assert!(ks.get(b"key").unwrap().is_some());
        drop(ks);
        let idle = slot();
        ready_tx.send(idle.clone()).unwrap();
        done_rx.recv().unwrap();
        assert!(idle.upgrade().unwrap().lock().unwrap().is_none());
    });
    let idle = ready_rx.recv().unwrap();
    assert!(idle.upgrade().unwrap().lock().unwrap().is_some());
    drop(engine);
    assert!(core.upgrade().is_none());
    assert!(idle.upgrade().unwrap().lock().unwrap().is_none());
    done_tx.send(()).unwrap();
    worker.join().unwrap();
    assert!(idle.upgrade().is_none());
}

#[test]
fn thread_exit_releases_buffers_while_engine_lives() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    ks.put(b"key", &[3; 1024]).unwrap();
    engine.flush().unwrap();
    let idle = std::thread::spawn(move || {
        ks.get(b"key").unwrap();
        slot()
    })
    .join()
    .unwrap();
    assert!(idle.upgrade().is_none());
    assert_eq!(engine.shared.pool.len(), 0);
}

#[test]
fn moving_a_reader_returns_buffers_to_its_destination_thread() {
    let engine = engine();
    let ks = engine.keyspace("rows").unwrap();
    ks.put(b"key", b"value").unwrap();
    let engine = &engine;
    let mut reader = engine.reader();
    reader.get(&ks, b"key").unwrap();
    let buffer = reader.value_buffer();
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                drop(reader);
                assert_eq!(engine.reader().value_buffer(), buffer);
            })
            .join()
            .unwrap();
    });
}
