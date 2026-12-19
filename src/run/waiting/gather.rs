//! Gather in bounded key-order tiles. A stable counting pass by source
//! groups page references without sorting. Within a source they already
//! follow flush order, even after several merges.
use super::*;
use crate::run::{Run, RunBuilder};

const ROWS: usize = 16384;
const TILE_BYTES: usize = 16 << 20;

struct Row {
    key_end: usize,
    input: usize,
    meta: Meta,
    offset: usize,
}

/// One span of the inputs in ordinary packed frames. The caller decides which tombstones
/// can be dropped and which sequences have no competing older version.
/// Split a job at a key boundary on RunFull.
#[cfg(test)]
pub(crate) fn gather(
    pool: &ChunkPool,
    inputs: &[Stream],
    span: Span<'_>,
    dictionary: Option<&Arc<SharedDictionary>>,
    keep_delete: impl FnMut(&[u8]) -> bool,
    sequence: impl FnMut(&[u8], u64) -> u64,
) -> Result<(Run<Vec<u8>>, usize), Error> {
    let mut builder = RunBuilder::in_pool(Codec::Zstd, crate::run::TARGET_BLOCK_COMPRESSED, pool);
    builder.set_dictionary(dictionary);
    build(pool, inputs, span, builder, keep_delete, |_| (), sequence)
}

pub(crate) fn build(
    pool: &ChunkPool,
    inputs: &[Stream],
    span: Span<'_>,
    mut out: RunBuilder<'_>,
    mut keep_delete: impl FnMut(&[u8]) -> bool,
    mut sample: impl FnMut(&[u8]),
    #[cfg(test)] mut sequence: impl FnMut(&[u8], u64) -> u64,
) -> Result<(Run<Vec<u8>>, usize), Error> {
    let mut heads = Heads::new(inputs, span)?;
    out.batch_accounting();
    let mut decoder = Decoder::default();
    let mut rows = Vec::with_capacity(ROWS);
    let mut keys = Vec::new();
    let mut data = Vec::new();
    let mut count = 0;
    let bases: Vec<_> = inputs
        .iter()
        .map(|run| {
            let base = count;
            count += run.sources.len();
            base
        })
        .collect();
    let mut ends = vec![0usize; count + 1];
    let mut positions = vec![0usize; ROWS];
    let mut scratch = pool.ledger().charge(Account::BuildWorkspace, 0);
    loop {
        rows.clear();
        keys.clear();
        ends.fill(0);
        let mut len = 0;
        while rows.len() < ROWS && len + keys.len() < TILE_BYTES {
            let Some((key, input, m)) = heads.next()? else {
                break;
            };
            if m.len == DELETE && !keep_delete(key) {
                continue;
            }
            #[cfg(test)]
            let m = Meta {
                seq: sequence(key, m.seq),
                ..m
            };
            sample(key);
            keys.extend_from_slice(key);
            rows.push(Row {
                key_end: keys.len(),
                input,
                meta: m,
                offset: len,
            });
            if m.bytes() > 0 {
                ends[bases[input] + m.source() + 1] += 1;
                len += m.bytes();
            }
        }
        if rows.is_empty() {
            break;
        }
        for j in 1..ends.len() {
            ends[j] += ends[j - 1];
        }
        for (i, r) in rows.iter().enumerate() {
            if r.meta.bytes() > 0 {
                let cursor = &mut ends[bases[r.input] + r.meta.source()];
                positions[*cursor] = i;
                *cursor += 1;
            }
        }
        data.resize(len, 0u8);
        scratch.resize(
            data.capacity()
                + keys.capacity()
                + rows.capacity() * size_of::<Row>()
                + (positions.len() + ends.len() + bases.len()) * size_of::<usize>(),
        );
        for &i in &positions[..*ends.last().unwrap()] {
            let r = &rows[i];
            if let Value::Bytes(v) = decoder.value(inputs, r.input, r.meta)? {
                data[r.offset..r.offset + v.len()].copy_from_slice(v);
            }
        }
        let mut start = 0;
        for r in &rows {
            let value = if r.meta.len == DELETE {
                Value::Tombstone
            } else {
                Value::Bytes(&data[r.offset..r.offset + r.meta.bytes()])
            };
            out.add(&keys[start..r.key_end], r.meta.sequence(), value)?;
            start = r.key_end;
        }
    }
    Ok((out.finish(), decoder.loads))
}
