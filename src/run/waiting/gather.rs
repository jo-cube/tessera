//! Stream winners straight to the packed builder. Each source advances in
//! flush order, so only its current page can be useful again.
use super::*;
use crate::run::{Run, RunBuilder};

/// One span of the inputs in ordinary packed frames. The caller decides which tombstones
/// can be dropped.
/// Split a job at a key boundary on RunFull.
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
) -> Result<(Run, usize), Error> {
    let mut heads = Heads::new(inputs, span)?;
    out.batch_accounting();
    let decoder = &mut values.0;
    decoder.prepare_gather(pool, inputs, charge);
    let mut expanded = None::<Charge>;
    while let Some((key, input, m)) = heads.next()? {
        let delete = m.len == DELETE;
        if delete && !keep_delete(key) {
            continue;
        }
        sample(key, delete);
        let value = decoder.value(inputs, input, m)?;
        if let Value::Bytes(v) = value
            && let Some(d) = m.words(&inputs[input])
        {
            let encoded = out.encoded_value(d, v, &mut values.1);
            if !encoded {
                d.words.as_ref().unwrap().unpack(key, v, &mut values.1);
            }
            if !values.1.is_empty() {
                expanded
                    .get_or_insert_with(|| pool.ledger().charge(Account::BuildWorkspace, 0))
                    .resize(values.1.capacity());
            }
            if encoded {
                out.add_encoded(
                    key,
                    if values.1.is_empty() {
                        value
                    } else {
                        Value::Bytes(&values.1)
                    },
                )?;
            } else {
                out.add(key, Value::Bytes(&values.1))?;
            }
        } else {
            out.add(key, value)?;
        }
    }
    values.1 = Vec::new();
    Ok((out.finish(), decoder.loads))
}
