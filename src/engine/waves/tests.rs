use super::*;

fn engine(threads: usize) -> Engine {
    let options = Options {
        memtable_size: 8 << 10,
        background_threads: threads,
        ..Options::default()
    };
    let mut core = Core::new(&options);
    core.enable_waves();
    Engine::start(core, &options, None, None).unwrap()
}

#[test]
fn ordered_and_overlapping_tables_publish_in_every_space() {
    for workers in [1, 5] {
        let engine = engine(workers);
        let a = engine.keyspace("a").unwrap();
        let b = engine.keyspace("b").unwrap();
        for i in 0..48u32 {
            let k = i.to_be_bytes();
            let mut batch = WriteBatch::new();
            batch.put(&a, &k, &[i as u8; 500]);
            batch.put(&b, b"k", &k);
            if i % 3 == 0 {
                batch.delete(&b, b"k");
            }
            if i % 2 == 0 {
                engine.write(&batch).unwrap()
            } else {
                engine.write_each(&batch).unwrap()
            }
            engine.flush().unwrap();
            assert_eq!(a.get(&k).unwrap(), Some(vec![i as u8; 500]));
            assert_eq!(b.get(b"k").unwrap(), (i % 3 != 0).then(|| k.to_vec()));
        }
        engine.wait_for_compaction().unwrap();
        for i in 0..48u32 {
            assert_eq!(a.get(&i.to_be_bytes()).unwrap(), Some(vec![i as u8; 500]));
        }
        assert_eq!(b.get(b"k").unwrap(), Some(47u32.to_be_bytes().to_vec()));
        engine.close().unwrap();
    }
}
