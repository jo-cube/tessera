use super::*;
use crate::engine::{RunDirectory, pages::page_count, published};
use crate::run::{LogicalCursor, LogicalWorkspace, latest_from};

const N: u32 = 8192;

#[test]
#[ignore = "prints catalog work counts"]
fn catalog_work_counts() {
    let pool = ChunkPool::new(0);
    let mut c = Catalog::new(&pool, 1);
    let files: Vec<_> = (0..32)
        .map(|i| packed(&pool, &data(i * 256..i * 256 + 256, 1)))
        .collect();
    let old: Vec<_> = published(files.clone()).collect();
    let dir = RunDirectory::build(&old);
    let batch = Batch::packed(&pool, files);
    let before = page_count();
    c.flush(1, 1, Some(1), batch).unwrap();
    println!("settled flush pages={}", page_count() - before);
    let settled = measure("settled", &c.current);
    let mut blocks = (0, 0);
    for k in probes() {
        let mut pts = LogicalWorkspace::default();
        let key = k.to_be_bytes();
        assert!(
            latest_from(dir.lookup(), &key, &mut pts, None)
                .unwrap()
                .is_some()
        );
        blocks.0 += pts.blocks_loaded();
        let mut ws = LogicalWorkspace::default();
        let mut cursor = LogicalCursor::grouped(&dir, dir.groups(), &mut ws);
        cursor.seek(&key).unwrap();
        for _ in 0..100 {
            assert!(cursor.next_record().unwrap().is_some());
        }
        blocks.1 += ws.blocks_loaded();
    }
    println!("directory blocks={blocks:?}");
    assert_eq!(settled, blocks);
    let mut flush = vec![];
    for id in 2..18 {
        let d = data((0..N).filter(|k| (*k as u64 + id).is_multiple_of(23)), id);
        let batch = Batch::waiting(&pool, vec![waiting(&pool, &d)]);
        let before = page_count();
        c.flush(1, id, None, batch).unwrap();
        flush.push(page_count() - before);
    }
    println!("burst flush pages={flush:?}");
    measure("burst", &c.current);
    let p = piece(18, Kind::Gather, 8);
    start(&mut c, &pool, p, &(2..18).collect::<Vec<_>>(), false);
    for index in 0..8 {
        finish(&mut c, &pool, Piece { index, ..p });
    }
    for id in 19..35 {
        let d = data((0..N).filter(|k| (*k as u64 + id).is_multiple_of(29)), id);
        c.flush(1, id, None, Batch::waiting(&pool, vec![waiting(&pool, &d)]))
            .unwrap();
    }
    let fold = piece(35, Kind::Fold, 8);
    let gather = piece(36, Kind::Gather, 8);
    start(&mut c, &pool, fold, &[1, 18], true);
    start(&mut c, &pool, gather, &(19..35).collect::<Vec<_>>(), false);
    for index in [1, 3, 5, 7] {
        let a = finish(&mut c, &pool, Piece { index, ..fold });
        let b = finish(&mut c, &pool, Piece { index, ..gather });
        println!("piece={index} fold pages={a} gather pages={b}");
    }
    measure("half", &c.current);
    drop((c, old, dir));
    assert_eq!(pool.ledger().used(), 0);
}

fn probes() -> impl Iterator<Item = u32> {
    (0..512).map(|i| (i * 2357) % (N - 100))
}

fn measure(name: &str, pic: &Picture) -> (u64, u64) {
    let mut rows = 0;
    let mut filters = 0;
    let mut blocks = 0;
    let mut pages = 0;
    let mut scans = 0;
    let mut loads = 0;
    let mut unique = 0;
    let mut extra = 0;
    for k in probes() {
        let key = k.to_be_bytes();
        let mut point = Point::default();
        let found = point.get(pic, &key).unwrap().unwrap();
        assert!(matches!(found.value, Value::Bytes(_)));
        rows += point.rows;
        filters += point.filters;
        let (b, p) = point.loads();
        blocks += b;
        pages += p;
        extra += (b + p as u64).saturating_sub(1);
        assert!(p <= 1 && b + p as u64 <= 1 + point.false_positives as u64);
        let mut ws = MergeWorkspace::default();
        let mut touched = BTreeSet::new();
        let mut spare = read::Scratch::default();
        let mut scan = Scan::new(
            pic,
            &key,
            End::Range(std::ops::Bound::Unbounded),
            None,
            &mut ws,
            &mut spare,
        )
        .unwrap();
        for expected in k..k + 100 {
            assert!(scan.advance().unwrap());
            if let Some(id) = scan.page() {
                touched.insert(id);
            }
            assert_eq!(scan.record().unwrap().key, expected.to_be_bytes());
        }
        assert_eq!(scan.pages(), touched.len());
        unique += touched.len();
        loads += scan.pages();
        drop(scan);
        scans += ws.blocks_loaded();
    }
    println!(
        "{name} samples=512 point rows={rows} filters={filters} blocks={blocks} pages={pages} extra={extra} scan rows={} filters=0 blocks={scans} pages={loads} distinct={unique}",
        pic.rows.len() * 512
    );
    (blocks, scans)
}

#[test]
#[ignore = "builds large file indexes"]
fn publication_copies_only_paths_at_both_scales() {
    for n in [1_000u32, 100_000] {
        let pool = ChunkPool::new(0);
        let mut c = Catalog::new(&pool, 1);
        let mut f = Flush::new(Codec::None, None);
        let files = (0..n)
            .map(|i| {
                f.flush(
                    &pool,
                    std::iter::once(Record {
                        key: &i.to_be_bytes(),
                        seq: 0,
                        value: Value::Tombstone,
                    }),
                )
                .unwrap()
            })
            .collect();
        let batch = Batch::waiting(&pool, files);
        let before = page_count();
        c.flush(1, 1, None, batch).unwrap();
        let flush = page_count() - before;
        let p = piece(2, Kind::Merge, n);
        let before = page_count();
        let prep = c.current.prepare(&pool, p, &[1], false).unwrap();
        let prepared = page_count() - before;
        let before = page_count();
        c.begin(prep).unwrap();
        let begin = page_count() - before;
        let mut counts = vec![];
        for index in [0, n / 2, n - 1] {
            let old = c.pin();
            counts.push(finish(&mut c, &pool, Piece { index, ..p }));
            assert_eq!(old.rows[0].files.len(), c.current.rows[0].files.len() + 1);
        }
        println!("files={n} flush={flush} preparation={prepared} begin={begin} edits={counts:?}");
        assert!(counts.iter().all(|n| *n < 16));
        drop(c);
        assert_eq!(pool.ledger().used(), 0);
    }
}
