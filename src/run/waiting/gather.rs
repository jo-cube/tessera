//! Stream winners straight to the packed builder. Each source advances in
//! flush order, so only its current page can be useful again.
use super::*;
use crate::run::{Run, RunBuilder};

/// One span of the inputs in ordinary packed frames. The caller decides which tombstones
/// can be dropped.
/// Split a job at a key boundary on RunFull.
#[cfg(test)]
pub(crate) fn gather(
    pool: &ChunkPool,
    inputs: &[Stream],
    span: Span<'_>,
    dictionary: Option<&Arc<SharedDictionary>>,
    keep_delete: impl FnMut(&[u8]) -> bool,
) -> Result<(Run<Vec<u8>>, usize), Error> {
    let mut builder = RunBuilder::in_pool(Codec::Zstd, crate::run::TARGET_BLOCK_COMPRESSED, pool);
    builder.set_dictionary(dictionary);
    build(pool, inputs, span, builder, keep_delete, |_| ())
}

pub(crate) fn build(
    pool: &ChunkPool,
    inputs: &[Stream],
    span: Span<'_>,
    mut out: RunBuilder<'_>,
    mut keep_delete: impl FnMut(&[u8]) -> bool,
    mut sample: impl FnMut(&[u8]),
) -> Result<(Run<Vec<u8>>, usize), Error> {
    let mut heads = Heads::new(inputs, span)?;
    out.batch_accounting();
    let (mut decoder, _workspace) = Decoder::gather(pool, inputs);
    while let Some((key, input, m)) = heads.next()? {
        if m.len == DELETE && !keep_delete(key) {
            continue;
        }
        sample(key);
        let value = decoder.value(inputs, input, m)?;
        out.add_catalog(key, m.sequence(), value)?;
    }
    Ok((out.finish(), decoder.loads))
}
