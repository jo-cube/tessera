use super::codec::CDICT_ALLOWANCE;
/// Conservative allowance for a Zstandard compression or decompression context.
pub const CONTEXT_ALLOWANCE: usize = 2 << 20;
#[cfg(test)]
pub fn workspace_estimate(largest_blocks: impl IntoIterator<Item = usize>) -> usize {
    workspace_estimate_for(largest_blocks, super::TARGET_BLOCK_COMPRESSED)
}

pub fn workspace_estimate_for(
    largest_blocks: impl IntoIterator<Item = usize>,
    block_size: usize,
) -> usize {
    let raw_cap = super::raw_block_cap(block_size);
    let total = largest_blocks
        .into_iter()
        .fold(CONTEXT_ALLOWANCE + CDICT_ALLOWANCE, |total, block| {
            total.saturating_add(block.saturating_add(1 << 20))
        });
    // Streaming single-block builder: open block, sealed/re-cut scratch and
    // frame buffer sized from the configured raw cap, plus open-block
    // metadata entries. A block holding one record longer than the raw cap
    // is charged by its builder while it holds it.
    total
        .saturating_add(raw_cap.saturating_mul(6))
        .saturating_add(crate::block::BlockBuilder::metadata_allowance(raw_cap))
}
