//! Seed-independent engine trace export and serialized reader-policy checks.
use std::cell::RefCell;
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read};
use std::rc::Rc;
use tessera::diagnostics::{self, EngineDiagnostics, LookupBlock, ReaderDiagnostics};
use tessera::{Compression, Engine, Options};
use zstd_safe::{DCtx, InBuffer, OutBuffer};

struct Stream {
    file: std::fs::File,
    context: DCtx<'static>,
    input: Vec<u8>,
    output: Vec<u8>,
    ip: usize,
    op: usize,
}
impl Read for Stream {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        while self.op == self.output.len() {
            if self.ip == self.input.len() {
                self.input.resize(1 << 20, 0);
                let n = self.file.read(&mut self.input)?;
                self.input.truncate(n);
                self.ip = 0;
                if n == 0 {
                    return Ok(0);
                }
            }
            self.output.clear();
            self.op = 0;
            let mut input = InBuffer::around(&self.input[self.ip..]);
            let mut output = OutBuffer::around(&mut self.output);
            self.context
                .decompress_stream(&mut output, &mut input)
                .unwrap();
            self.ip += input.pos();
        }
        let n = bytes.len().min(self.output.len() - self.op);
        bytes[..n].copy_from_slice(&self.output[self.op..self.op + n]);
        self.op += n;
        Ok(n)
    }
}
impl Stream {
    fn open(path: &str) -> Self {
        Self {
            file: std::fs::File::open(path).unwrap(),
            context: DCtx::create(),
            input: Vec::new(),
            output: Vec::with_capacity(1 << 20),
            ip: 0,
            op: 0,
        }
    }
    fn exact(&mut self, n: usize) -> Vec<u8> {
        let mut bytes = vec![0; n];
        self.read_exact(&mut bytes).unwrap();
        bytes
    }
}
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut text = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        write!(text, "{b:02x}").unwrap();
    }
    text
}
fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}
fn value_hash(op: u8, value: &[u8]) -> u64 {
    if op == 2 {
        return 0;
    }
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in value {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h.max(1)
}
fn oplog(path: &str, mut accept: impl FnMut(u8, usize, &[u8], &[u8])) -> usize {
    let mut stream = Stream::open(path);
    assert_eq!(stream.exact(8), b"TSOPLOG1");
    let n = u32::from_le_bytes(stream.exact(4).try_into().unwrap()) as usize;
    let header = String::from_utf8(stream.exact(n)).unwrap();
    let at = header.find("\"keyspaces\":").expect("keyspaces in header");
    let rest = &header[at..];
    let names = &rest[rest.find('[').unwrap() + 1..rest.find(']').unwrap()];
    let spaces = names.split(',').count();
    let mut count = 0u64;
    loop {
        let fixed = stream.exact(11);
        let (op, ks, flags) = (fixed[0], fixed[1] as usize, fixed[2]);
        let kl = u32::from_le_bytes(fixed[3..7].try_into().unwrap()) as usize;
        let vl = u32::from_le_bytes(fixed[7..11].try_into().unwrap()) as usize;
        assert_eq!(flags & !1, 0);
        assert!(kl <= tessera::MAX_KEY_LEN && vl <= tessera::MAX_VALUE_LEN);
        if flags == 1 {
            stream.exact(8);
        }
        let key = stream.exact(kl);
        let value = stream.exact(vl);
        if op == 0 {
            assert_eq!((ks, flags, kl, vl), (0, 0, 0, 8));
            assert_eq!(u64::from_le_bytes(value.try_into().unwrap()), count);
            assert_eq!(stream.read(&mut [0]).unwrap(), 0);
            return spaces;
        }
        assert!((1..=4).contains(&op) && ks < spaces);
        count += 1;
        accept(op, ks, &key, &value);
    }
}
fn plans(blocks: &[LookupBlock]) -> String {
    blocks
        .iter()
        .map(|b| {
            format!(
                "{}:{}:{}:{}:{}:{}",
                b.cache_id,
                b.block,
                b.decoded_bytes,
                u8::from(b.compressed),
                b.buffer,
                u8::from(b.memo_hit)
            )
        })
        .collect::<Vec<_>>()
        .join(";")
}
/// What to replay after loading and settling an oplog.
pub struct Replay<'a> {
    /// `keyspace,key_hex,reader` rows.
    pub requests: Option<&'a str>,
    /// `case,LABEL,READERS` lines, each followed by `kid,reader` rows; a kid
    /// is a live key's position in keyspace and key order.
    pub kids: Option<&'a str>,
    /// Record cache bytes.
    pub bytes: usize,
    /// Block cache bytes.
    pub block_bytes: usize,
    pub readers: usize,
    pub mixed: bool,
}

/// Export live-key block maps, write order and real publication events. The
/// optional request file contains `keyspace,key_hex,reader` rows; requests run
/// serially in that order, preserving independent reader workspaces. A kid
/// file instead replays each case from a cleared block cache and prints its
/// decompressions and block cache lookups.
pub fn run(path: &str, replay: Replay<'_>, builders: usize, compression: Compression) {
    let Replay {
        requests,
        kids,
        bytes,
        block_bytes,
        readers,
        mixed,
    } = replay;
    assert!(
        kids.is_none() || (requests.is_none() && !mixed),
        "kid replay runs alone"
    );
    assert!(readers > 0 && readers <= 128);
    assert!(
        requests.is_some() || kids.is_some() || (bytes == 0 && block_bytes == 0),
        "cache bytes require requests"
    );
    assert!(
        !mixed || requests.is_none(),
        "mixed export cannot check requests"
    );
    diagnostics::set_publication_observer(|p| {
        println!(
            "publication,{},{},{}",
            p.keyspace,
            p.generation,
            p.removed
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(";")
        );
    });
    let mut options = Options::default();
    options.record_cache_size = bytes;
    options.block_cache_size = block_bytes;
    options.background_threads = builders;
    options.compression = compression;
    let engine = Engine::in_memory(options).unwrap();
    println!("phase,load");
    let mixed_limit: Option<usize> = std::env::var("TESSERA_CACHE_MIXED_MAX")
        .ok()
        .and_then(|s| s.parse().ok());
    let run_mixed = mixed && mixed_limit != Some(0);
    let mut spaces = Vec::new();
    let mut order = Vec::new();
    let initial_seen = Rc::new(RefCell::new(Vec::new()));
    let initial_block_sink = Rc::clone(&initial_seen);
    let mut initial_reader = engine.reader();
    diagnostics::with_lookup_observer(
        Box::new(move |b| initial_block_sink.borrow_mut().push(b)),
        || {
            oplog(path, |op, ks, key, value| {
                while spaces.len() <= ks {
                    spaces.push(engine.keyspace(&format!("space{}", spaces.len())).unwrap());
                }
                if requests.is_none() && mixed && (op == 3 || op == 4) {
                    emit_get(
                        "realget",
                        ks,
                        key,
                        &spaces,
                        &mut initial_reader,
                        &initial_seen,
                    );
                }
                match op {
                    1 | 3 => spaces[ks].put(key, value).unwrap(),
                    2 => spaces[ks].delete(key).unwrap(),
                    4 => (),
                    _ => unreachable!(),
                }
                if requests.is_none() && kids.is_none() && op != 4 {
                    println!("write,{ks},{},{}", hex(key), value_hash(op, value));
                    if run_mixed {
                        order.push((ks, key.to_vec()));
                    }
                }
            });
        },
    );
    engine.flush().unwrap();
    super::settle_bottom(&engine);
    println!("phase,settled");
    let generations: HashMap<_, _> = diagnostics::directory_generations(&engine)
        .into_iter()
        .collect();
    if let Some(kids) = kids {
        replay_kids(&engine, &spaces, kids);
    } else if let Some(requests) = requests {
        let mut workspaces: Vec<_> = (0..readers).map(|_| engine.reader()).collect();
        let mut count = 0u64;
        let snapshot = engine.snapshot();
        let mut probe_reader = snapshot.reader();
        let seen = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&seen);
        let mut mapped = std::collections::HashSet::new();
        diagnostics::with_lookup_observer(Box::new(move |b| sink.borrow_mut().push(b)), || {
            for row in BufReader::new(std::fs::File::open(requests).unwrap()).lines() {
                let row = row.unwrap();
                let fields: Vec<_> = row.split(',').collect();
                assert_eq!(fields.len(), 3, "request: keyspace,key_hex,reader");
                let ks: usize = fields[0].parse().unwrap();
                let key = unhex(fields[1]);
                let thread: usize = fields[2].parse().unwrap();
                seen.borrow_mut().clear();
                if mapped.insert((ks, key.clone())) {
                    let len = probe_reader
                        .get(&spaces[ks], &key)
                        .unwrap()
                        .map_or(-1, |v| v.len() as i64);
                    println!(
                        "map,{ks},{},{},{len},{}",
                        fields[1],
                        generations[&(ks as u32)],
                        plans(&seen.borrow())
                    );
                }
                let hash = diagnostics::record_hash(&engine, ks as u32, &key).unwrap_or(0);
                println!("hash,{ks},{},{hash}", fields[1]);
                workspaces[thread].get(&spaces[ks], &key).unwrap();
                count += 1;
            }
        });
        let (blocks, raw) = workspaces.iter().fold((0, 0), |(b, r), ws| {
            let c = ws.counters();
            (b + c.blocks_loaded, r + c.decoded_bytes)
        });
        let stats = diagnostics::maintenance(&engine);
        println!(
            "check,{count},{blocks},{raw},{},{}",
            stats.record_cache_hits, stats.record_cache_misses
        );
    } else {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&seen);
        let mut reader = engine.reader();
        let mut total = 0usize;
        let mut live = std::collections::HashSet::new();
        diagnostics::with_lookup_observer(Box::new(move |b| sink.borrow_mut().push(b)), || {
            for (ks, space) in spaces.iter().enumerate() {
                let mut scan_reader = engine.reader();
                let mut scan = scan_reader.range(space, ..);
                while let Some((key, value)) = scan.next().unwrap() {
                    let len = value.len();
                    seen.borrow_mut().clear();
                    assert_eq!(reader.get(space, key).unwrap().unwrap().len(), len);
                    println!(
                        "map,{ks},{},{},{len},{}",
                        hex(key),
                        generations[&(ks as u32)],
                        plans(&seen.borrow())
                    );
                    total += key.len() + len;
                    if run_mixed {
                        live.insert((ks, key.to_vec()));
                    }
                }
            }
        });
        println!("raw,{total}");
        if run_mixed {
            order.retain(|key| live.contains(key));
            assert!(!order.is_empty());
            println!("phase,mixed");
            let mut at = 0;
            let seen = Rc::new(RefCell::new(Vec::new()));
            let block_sink = Rc::clone(&seen);
            diagnostics::with_lookup_observer(
                Box::new(move |b| block_sink.borrow_mut().push(b)),
                || {
                    oplog(path, |op, ks, key, value| {
                        if mixed_limit.is_some_and(|max| at >= max) {
                            return;
                        }
                        match op {
                            1 | 3 => spaces[ks].put(key, value).unwrap(),
                            2 => spaces[ks].delete(key).unwrap(),
                            4 => return,
                            _ => unreachable!(),
                        }
                        println!("write,{ks},{},{}", hex(key), value_hash(op, value));
                        for _ in 0..10 {
                            let (ks, key) = &order[at % order.len()];
                            emit_get("get", *ks, key, &spaces, &mut reader, &seen);
                            at += 1;
                        }
                    });
                },
            );
            engine.flush().unwrap();
            super::settle_bottom(&engine);
        }
    }
}

/// One replayed case: its label, readers, gets so far and the block cache's
/// hits and misses when it started.
type Case<'e> = (String, Vec<tessera::Reader<'e>>, u64, (u64, u64));

fn replay_kids(engine: &Engine, spaces: &[tessera::Keyspace], path: &str) {
    let mut keys = Vec::new();
    for (ks, space) in spaces.iter().enumerate() {
        let mut reader = engine.reader();
        let mut scan = reader.range(space, ..);
        while let Some((key, _)) = scan.next().unwrap() {
            keys.push((ks, key.to_vec()));
        }
    }
    println!("kids_keys,{}", keys.len());
    let mut case: Option<Case<'_>> = None;
    let lookups = || {
        let stats = engine.stats();
        (stats.block_cache_hits, stats.block_cache_misses)
    };
    let finish = |case: Option<Case<'_>>| {
        let Some((label, readers, gets, (hits, misses))) = case else {
            return;
        };
        let (blocks, raw) = readers.iter().fold((0, 0), |(b, r), reader| {
            let c = reader.counters();
            (b + c.blocks_loaded, r + c.decoded_bytes)
        });
        let (hits_after, misses_after) = lookups();
        println!(
            "kids,{label},{},{gets},{blocks},{raw},{},{}",
            readers.len(),
            hits_after - hits,
            misses_after - misses
        );
    };
    for row in BufReader::new(std::fs::File::open(path).unwrap()).lines() {
        let row = row.unwrap();
        let fields: Vec<_> = row.split(',').collect();
        if fields[0] == "case" {
            finish(case.take());
            diagnostics::clear_block_cache(engine);
            let count: usize = fields[2].parse().unwrap();
            let readers = (0..count).map(|_| engine.reader()).collect();
            case = Some((
                format!("{},{}", fields[1], fields[2]),
                readers,
                0,
                lookups(),
            ));
            continue;
        }
        let (_, readers, gets, _) = case.as_mut().expect("a case line first");
        let (ks, key) = &keys[fields[0].parse::<usize>().unwrap()];
        readers[fields[1].parse::<usize>().unwrap()]
            .get(&spaces[*ks], key)
            .unwrap();
        *gets += 1;
    }
    finish(case);
}

fn emit_get(
    label: &str,
    ks: usize,
    key: &[u8],
    spaces: &[tessera::Keyspace],
    reader: &mut tessera::Reader<'_>,
    seen: &RefCell<Vec<LookupBlock>>,
) {
    seen.borrow_mut().clear();
    let before = reader.counters();
    let len = reader
        .get(&spaces[ks], key)
        .unwrap()
        .map_or(-1, |v| v.len() as i64);
    let after = reader.counters();
    println!(
        "{label},{ks},{},{len},{},{},{}",
        hex(key),
        plans(&seen.borrow()),
        after.blocks_loaded - before.blocks_loaded,
        after.decoded_bytes - before.decoded_bytes
    );
}
