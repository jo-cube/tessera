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
    let mut values = Values::default();
    let mut charge = None;
    build(
        pool,
        inputs,
        span,
        builder,
        &mut values,
        &mut charge,
        keep_delete,
        |_, _| (),
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build(
    pool: &ChunkPool,
    inputs: &[Stream],
    span: Span<'_>,
    mut out: RunBuilder<'_>,
    values: &mut Values,
    charge: &mut Option<Charge>,
    mut keep_delete: impl FnMut(&[u8]) -> bool,
    mut sample: impl FnMut(&[u8], bool),
) -> Result<(Run<Vec<u8>>, usize), Error> {
    let mut heads = Heads::new(inputs, span)?;
    out.batch_accounting();
    let decoder = &mut values.0;
    decoder.prepare_gather(pool, inputs, charge);
    while let Some((key, input, m)) = heads.next()? {
        let delete = m.len == DELETE;
        if delete && !keep_delete(key) {
            continue;
        }
        sample(key, delete);
        let value = decoder.value(inputs, input, m)?;
        out.add_catalog(key, m.sequence(), value)?;
    }
    Ok((out.finish(), decoder.loads))
}
