//! Which blocks of a run are settled: every record has sequence 0 and a
//! value. A settled block can be copied forward by a merge into the bottom
//! level, and its record and payload counts let the copy keep the output's
//! counts exact without decoding it. Held beside the run's bytes, not part
//! of the format.

/// Records and uncompressed key-plus-value bytes per block, 0 records for a
/// block that is not settled. Each column uses the narrower width that fits
/// every settled block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SettledCounts {
    records: RecordCounts,
    payload: PayloadBytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum RecordCounts {
    Narrow(Box<[u8]>),
    Wide(Box<[u16]>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PayloadBytes {
    Narrow(Box<[u16]>),
    Wide(Box<[u32]>),
}

impl SettledCounts {
    /// Counts from one `(records, payload_bytes)` entry per block, or `None`
    /// if no block is settled. A block whose record count or payload length
    /// does not fit its column limit is marked as not settled.
    pub(super) fn from_blocks(blocks: &[(u32, usize)]) -> Option<Self> {
        let mut max_records = 0u32;
        let mut max_payload = 0usize;
        for &(records, payload) in blocks {
            if records > 0 && records <= u32::from(u16::MAX) && payload <= u32::MAX as usize {
                max_records = max_records.max(records);
                max_payload = max_payload.max(payload);
            }
        }
        if max_records == 0 {
            return None;
        }
        let fits = |records: u32, payload: usize| {
            records > 0 && records <= u32::from(u16::MAX) && payload <= u32::MAX as usize
        };
        let records = if max_records <= u32::from(u8::MAX) {
            RecordCounts::Narrow(
                blocks
                    .iter()
                    .map(|&(n, p)| if fits(n, p) { n as u8 } else { 0 })
                    .collect(),
            )
        } else {
            RecordCounts::Wide(
                blocks
                    .iter()
                    .map(|&(n, p)| if fits(n, p) { n as u16 } else { 0 })
                    .collect(),
            )
        };
        let payload = if max_payload <= usize::from(u16::MAX) {
            PayloadBytes::Narrow(
                blocks
                    .iter()
                    .map(|&(n, p)| if fits(n, p) { p as u16 } else { 0 })
                    .collect(),
            )
        } else {
            PayloadBytes::Wide(
                blocks
                    .iter()
                    .map(|&(n, p)| if fits(n, p) { p as u32 } else { 0 })
                    .collect(),
            )
        };
        Some(Self { records, payload })
    }

    /// The `(records, payload_bytes)` of `block` if it is settled, or `None`.
    pub(super) fn block(&self, block: usize) -> Option<(usize, usize)> {
        let records = match &self.records {
            RecordCounts::Narrow(counts) => counts.get(block).map_or(0, |&n| usize::from(n)),
            RecordCounts::Wide(counts) => counts.get(block).map_or(0, |&n| usize::from(n)),
        };
        if records == 0 {
            return None;
        }
        let payload = match &self.payload {
            PayloadBytes::Narrow(bytes) => bytes.get(block).map_or(0, |&n| usize::from(n)),
            PayloadBytes::Wide(bytes) => bytes.get(block).map_or(0, |&n| n as usize),
        };
        Some((records, payload))
    }

    pub(super) fn held_bytes(&self) -> usize {
        let records = match &self.records {
            RecordCounts::Narrow(counts) => size_of_val(&**counts),
            RecordCounts::Wide(counts) => size_of_val(&**counts),
        };
        let payload = match &self.payload {
            PayloadBytes::Narrow(bytes) => size_of_val(&**bytes),
            PayloadBytes::Wide(bytes) => size_of_val(&**bytes),
        };
        records + payload
    }
}
