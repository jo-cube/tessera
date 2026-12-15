//! Multi-level prefix filter work counts: blocks decoded per absent and present
//! scan at each level, prefix filter bits per record per level and DB-wide, and
//! prefix hashes per record built.
use tessera::diagnostics::{self, EngineDiagnostics, MergeWorkspace, ReaderDiagnostics};
use tessera::{Engine, Keyspace, KeyspaceOptions, Options, PrefixFilter, WriteBatch};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() as usize) % n
    }
    fn shuffle<T>(&mut self, values: &mut [T]) {
        for i in (1..values.len()).rev() {
            values.swap(i, self.below(i + 1));
        }
    }
}

fn settle(engine: &Engine) {
    let mut ws = MergeWorkspace::new();
    while diagnostics::compact_step(engine, &mut ws).unwrap() {}
    engine.wait_for_compaction().unwrap();
}

fn level_label(idx: usize, len: usize) -> String {
    if idx + 1 == len {
        format!("L{idx}-bottom")
    } else {
        format!("L{idx}")
    }
}

fn emit_memory(fixture: &str, rule_name: &str, phase: &str, engine: &Engine) {
    let levels = diagnostics::levels(engine);
    let mut total_records = 0usize;
    let mut total_pf_bytes = 0usize;
    let mut total_stored_ex_filters = 0usize;
    for (idx, m) in levels.iter().enumerate() {
        total_records += m.records;
        total_pf_bytes += m.prefix_filters;
        total_stored_ex_filters += m.frames + m.dictionaries + m.segment_table + m.index + m.footer;
        let bits = if m.records == 0 {
            0.0
        } else {
            (m.prefix_filters * 8) as f64 / m.records as f64
        };
        println!(
            "seg_level,{fixture},{rule_name},{phase},{},{},{},{},{:.4}",
            level_label(idx, levels.len()),
            m.runs,
            m.records,
            m.prefix_filters,
            bits,
        );
    }
    let db_bits = if total_records == 0 {
        0.0
    } else {
        (total_pf_bytes * 8) as f64 / total_records as f64
    };
    println!(
        "seg_db,{fixture},{rule_name},{phase},{total_records},{total_pf_bytes},{:.4},{total_stored_ex_filters}",
        db_bits,
    );
}

fn measure_two_level(
    fixture: &str,
    items: u32,
    locs: u32,
    dates: u32,
    rule_name: &str,
    rule: PrefixFilter,
) {
    let _ = diagnostics::take_prefix_hashes_built();
    let mut options = Options::default();
    options.memtable_size = 2 << 20;
    options.background_threads = 1;
    let engine = Engine::in_memory(options).unwrap();
    let ks = engine
        .keyspace_with("items", KeyspaceOptions::default().prefix_filter(rule))
        .unwrap();

    // Load items in shuffled order; even item IDs and even location IDs are present.
    let mut order: Vec<u32> = (0..items).collect();
    Rng(0x5345_4732 ^ u64::from(items)).shuffle(&mut order);
    let mut batch = WriteBatch::new();
    let mut in_batch = 0usize;
    for &item in &order {
        let item_id = item * 2;
        for loc in 0..locs {
            let loc_id = loc * 2;
            for date in 0..dates {
                let key = format!("{item_id:08x}/{loc_id:04x}/{date:04x}");
                let val = format!(
                    "q={:04};t={:010};v=0",
                    (item + loc + date) % 10_000,
                    1_700_000_000 + date
                );
                batch.put(&ks, key.as_bytes(), val.as_bytes());
                in_batch += 1;
                if in_batch == 256 {
                    engine.write(&batch).unwrap();
                    batch.clear();
                    in_batch = 0;
                }
            }
        }
    }
    if in_batch > 0 {
        engine.write(&batch).unwrap();
        batch.clear();
    }
    engine.flush().unwrap();
    settle(&engine);
    let (hashes_settled, recs_settled) = diagnostics::take_prefix_hashes_built();
    let hpr_settled = if recs_settled == 0 {
        0.0
    } else {
        hashes_settled as f64 / recs_settled as f64
    };
    println!(
        "seg_hashes,{fixture},{rule_name},settled,{hashes_settled},{recs_settled},{:.4}",
        hpr_settled
    );
    emit_memory(fixture, rule_name, "settled", &engine);
    probe_two_level(
        fixture, rule_name, "settled", &engine, &ks, items, locs, dates,
    );

    // Add 4 scattered level-0 flushes while compaction is held (1 date per
    // item-location across 256 random items x 2 locations each).
    let _hold = diagnostics::hold_compaction(&engine);
    let mut rng = Rng(0x5343_4154);
    for round in 1..=4u32 {
        let mut b = WriteBatch::new();
        for _ in 0..256 {
            let item_id = (rng.below(items as usize) as u32) * 2;
            for l in 0..2u32 {
                let loc_id = ((rng.below(locs as usize) as u32 + l) % locs) * 2;
                let date = round % dates;
                let key = format!("{item_id:08x}/{loc_id:04x}/{date:04x}");
                let val = format!("q={:04};t={:010};v={round}", round, 1_700_000_000 + date);
                b.put(&ks, key.as_bytes(), val.as_bytes());
            }
        }
        engine.write(&b).unwrap();
        engine.flush().unwrap();
    }
    let (hashes_l0, recs_l0) = diagnostics::take_prefix_hashes_built();
    let hpr_l0 = if recs_l0 == 0 {
        0.0
    } else {
        hashes_l0 as f64 / recs_l0 as f64
    };
    println!(
        "seg_hashes,{fixture},{rule_name},scattered_l0,{hashes_l0},{recs_l0},{:.4}",
        hpr_l0
    );
    emit_memory(fixture, rule_name, "scattered_l0", &engine);
    probe_two_level(
        fixture,
        rule_name,
        "scattered_l0",
        &engine,
        &ks,
        items,
        locs,
        dates,
    );
}

#[allow(clippy::too_many_arguments)]
fn probe_two_level(
    fixture: &str,
    rule_name: &str,
    phase: &str,
    engine: &Engine,
    ks: &Keyspace,
    items: u32,
    locs: u32,
    dates: u32,
) {
    let mut reader = engine.reader();

    let run_scan = |reader: &mut tessera::Reader<'_>, prefix: &[u8]| -> (usize, u64) {
        let before = reader.counters().blocks_loaded;
        let mut scan = reader.prefix(ks, prefix);
        let mut count = 0usize;
        while scan.next().unwrap().is_some() {
            count += 1;
        }
        drop(scan);
        (count, reader.counters().blocks_loaded - before)
    };

    // 1. Level-1 absent: all odd item IDs inside the key range.
    let l1_absent_n = (items - 1) as usize;
    let mut blocks = 0u64;
    for item in 0..(items - 1) {
        let item_id = item * 2 + 1;
        let prefix = format!("{item_id:08x}/");
        let (got, b) = run_scan(&mut reader, prefix.as_bytes());
        assert_eq!(got, 0);
        blocks += b;
    }
    println!(
        "seg_scan,{fixture},{rule_name},{phase},l1_absent,{l1_absent_n},{:.4}",
        blocks as f64 / l1_absent_n as f64
    );

    // 2. Level-2 absent item: all (odd item inside range, even location) pairs.
    let l2_item_n = ((items - 1) * locs) as usize;
    let mut blocks = 0u64;
    for item in 0..(items - 1) {
        let item_id = item * 2 + 1;
        for loc in 0..locs {
            let loc_id = loc * 2;
            let prefix = format!("{item_id:08x}/{loc_id:04x}/");
            let (got, b) = run_scan(&mut reader, prefix.as_bytes());
            assert_eq!(got, 0);
            blocks += b;
        }
    }
    println!(
        "seg_scan,{fixture},{rule_name},{phase},l2_absent_item,{l2_item_n},{:.4}",
        blocks as f64 / l2_item_n as f64
    );

    // 3. Level-2 present item, absent location: all (even item, odd location) pairs.
    let l2_loc_n = (items * locs) as usize;
    let mut blocks = 0u64;
    for item in 0..items {
        let item_id = item * 2;
        for loc in 0..locs {
            let loc_id = loc * 2 + 1;
            let prefix = format!("{item_id:08x}/{loc_id:04x}/");
            let (got, b) = run_scan(&mut reader, prefix.as_bytes());
            assert_eq!(got, 0);
            blocks += b;
        }
    }
    println!(
        "seg_scan,{fixture},{rule_name},{phase},l2_absent_loc,{l2_loc_n},{:.4}",
        blocks as f64 / l2_loc_n as f64
    );

    // 4. Level-1 present: all even items (locs * dates records each).
    let l1_pres_n = items as usize;
    let mut blocks = 0u64;
    let expect_l1 = (locs * dates) as usize;
    for item in 0..items {
        let item_id = item * 2;
        let prefix = format!("{item_id:08x}/");
        let (got, b) = run_scan(&mut reader, prefix.as_bytes());
        assert_eq!(got, expect_l1);
        blocks += b;
    }
    println!(
        "seg_scan,{fixture},{rule_name},{phase},l1_present,{l1_pres_n},{:.4}",
        blocks as f64 / l1_pres_n as f64
    );

    // 5. Level-2 present: all (even item, even location) pairs (dates records each).
    let l2_pres_n = (items * locs) as usize;
    let mut blocks = 0u64;
    let expect_l2 = dates as usize;
    for item in 0..items {
        let item_id = item * 2;
        for loc in 0..locs {
            let loc_id = loc * 2;
            let prefix = format!("{item_id:08x}/{loc_id:04x}/");
            let (got, b) = run_scan(&mut reader, prefix.as_bytes());
            assert_eq!(got, expect_l2);
            blocks += b;
        }
    }
    println!(
        "seg_scan,{fixture},{rule_name},{phase},l2_present,{l2_pres_n},{:.4}",
        blocks as f64 / l2_pres_n as f64
    );
}

fn measure_five_level(rule_name: &str, rule: PrefixFilter) {
    // 8 x 4 x 4 x 4 x 4 = 2,048 deepest prefixes x 24 leaves = 49,152 records.
    // Every level passes the 16-record bottom gate (L5 has 24 rec/prefix).
    let _ = diagnostics::take_prefix_hashes_built();
    let mut options = Options::default();
    options.memtable_size = 2 << 20;
    options.background_threads = 1;
    let engine = Engine::in_memory(options).unwrap();
    let ks = engine
        .keyspace_with("five", KeyspaceOptions::default().prefix_filter(rule))
        .unwrap();
    let mut keys: Vec<String> = Vec::with_capacity(49_152);
    for a in 0..8u32 {
        for b in 0..4u32 {
            for c in 0..4u32 {
                for d in 0..4u32 {
                    for e in 0..4u32 {
                        for leaf in 0..24u32 {
                            keys.push(format!(
                                "a{a:02}/b{b:02}/c{c:02}/d{d:02}/e{e:02}/k{leaf:04}"
                            ));
                        }
                    }
                }
            }
        }
    }
    Rng(0x354c_564c).shuffle(&mut keys);
    let mut batch = WriteBatch::new();
    for (idx, k) in keys.iter().enumerate() {
        batch.put(&ks, k.as_bytes(), b"q=0001;t=1700000000;v=0");
        if (idx + 1) % 256 == 0 {
            engine.write(&batch).unwrap();
            batch.clear();
        }
    }
    engine.write(&batch).unwrap();
    engine.flush().unwrap();
    settle(&engine);
    let (hashes, recs) = diagnostics::take_prefix_hashes_built();
    println!(
        "seg_hashes,five_level,{rule_name},settled,{hashes},{recs},{:.4}",
        if recs == 0 {
            0.0
        } else {
            hashes as f64 / recs as f64
        }
    );
    emit_memory("five_level", rule_name, "settled", &engine);

    // Scattered L0 updates (4 rounds of 256 random keys).
    let _hold = diagnostics::hold_compaction(&engine);
    let mut rng = Rng(0x354c_3030);
    for round in 1..=4u32 {
        let mut b = WriteBatch::new();
        for _ in 0..256 {
            let k = &keys[rng.below(keys.len())];
            b.put(
                &ks,
                k.as_bytes(),
                format!("q=0001;t=1700000000;v={round}").as_bytes(),
            );
        }
        engine.write(&b).unwrap();
        engine.flush().unwrap();
    }
    let (hashes, recs) = diagnostics::take_prefix_hashes_built();
    println!(
        "seg_hashes,five_level,{rule_name},scattered_l0,{hashes},{recs},{:.4}",
        if recs == 0 {
            0.0
        } else {
            hashes as f64 / recs as f64
        }
    );
    emit_memory("five_level", rule_name, "scattered_l0", &engine);
}

pub(crate) fn run() {
    println!("seg_level,fixture,rule,phase,level,runs,records,prefix_filter_bytes,bits_per_record");
    println!(
        "seg_db,fixture,rule,phase,records,prefix_filter_bytes,bits_per_record,stored_ex_filters"
    );
    println!("seg_hashes,fixture,rule,phase,hashes,records_built,hashes_per_record");
    println!("seg_scan,fixture,rule,phase,scan,scans,blocks_per_scan");

    let rules = [
        ("none", PrefixFilter::None),
        (
            "segments_1",
            PrefixFilter::Segments {
                delim: b'/',
                count: 1,
            },
        ),
        (
            "segments_2",
            PrefixFilter::Segments {
                delim: b'/',
                count: 2,
            },
        ),
        (
            "segments_up_to_2",
            PrefixFilter::SegmentsUpTo {
                delim: b'/',
                count: 2,
            },
        ),
    ];
    // Dense two-level: 2048 items x 8 locations x 24 dates = 393,216 records.
    for &(name, rule) in &rules {
        measure_two_level("two_level_dense", 2048, 8, 24, name, rule);
    }
    // Sparse L2 two-level: 1024 items x 16 locations x 8 dates = 131,072 records
    // (128 rec/item >= 16 -> L1 kept; 8 rec/loc < 16 -> L2 dropped on bottom).
    for &(name, rule) in &rules[1..] {
        measure_two_level("two_level_sparse_l2", 1024, 16, 8, name, rule);
    }
    // Five-level: 8 x 4 x 4 x 4 x 4 = 2,048 L5 prefixes x 24 leaves = 49,152 records.
    for &(name, rule) in &[
        ("none", PrefixFilter::None),
        (
            "segments_5",
            PrefixFilter::Segments {
                delim: b'/',
                count: 5,
            },
        ),
        (
            "segments_up_to_5",
            PrefixFilter::SegmentsUpTo {
                delim: b'/',
                count: 5,
            },
        ),
    ] {
        measure_five_level(name, rule);
    }
}
