//! A block is settled when every record has a value.
//! A fold can copy it into the bottom stripe without decoding. Counts
//! beside the run keep the output totals exact and are saved at checkpoint.

/// Each entry holds a record count (one or two bytes) and uncompressed
/// key-plus-value bytes (two or four bytes), both little-endian. Each field
/// uses the narrowest width that fits every settled block in the run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct SettledCounts {
    pub width: u8,
    pub bytes: Box<[u8]>,
}

impl SettledCounts {
    /// Zero records marks an unsettled block, including an entry too large
    /// for either field. Omit the counts if no block is settled.
    pub(super) fn from_blocks(blocks: &[(u32, usize)]) -> Option<Self> {
        let entries = blocks.iter().map(|&(n, p)| {
            if n == 0 || n > u32::from(u16::MAX) || p > u32::MAX as usize {
                (0, 0)
            } else {
                (n as u16, p as u32)
            }
        });
        let (records, payload) = entries
            .clone()
            .fold((0u16, 0u32), |(r, b), (n, p)| (r.max(n), b.max(p)));
        if records == 0 {
            return None;
        }
        let record_bytes = if u8::try_from(records).is_ok() { 1 } else { 2 };
        let payload_bytes = if u16::try_from(payload).is_ok() { 2 } else { 4 };
        let width = record_bytes + payload_bytes;
        let mut bytes = Vec::with_capacity(blocks.len() * width);
        for (n, p) in entries {
            bytes.extend_from_slice(&n.to_le_bytes()[..record_bytes]);
            bytes.extend_from_slice(&p.to_le_bytes()[..payload_bytes]);
        }
        Some(Self {
            width: width as u8,
            bytes: bytes.into_boxed_slice(),
        })
    }

    pub(super) fn block(&self, block: usize) -> Option<(usize, usize)> {
        let width = usize::from(self.width);
        let start = block.checked_mul(width)?;
        let entry = self.bytes.get(start..)?.get(..width)?;
        let (records, payload) = match *entry {
            [n, a, b] => (u16::from(n), u32::from(u16::from_le_bytes([a, b]))),
            [n, m, a, b] => (
                u16::from_le_bytes([n, m]),
                u32::from(u16::from_le_bytes([a, b])),
            ),
            [n, a, b, c, d] => (u16::from(n), u32::from_le_bytes([a, b, c, d])),
            [n, m, a, b, c, d] => (u16::from_le_bytes([n, m]), u32::from_le_bytes([a, b, c, d])),
            _ => return None,
        };
        (records != 0).then_some((usize::from(records), payload as usize))
    }
}

#[test]
fn each_field_widens_only_when_a_settled_block_needs_it() {
    for (n, p, width) in [
        (255, 65535, 3),
        (256, 65535, 4),
        (255, 65536, 5),
        (256, 65536, 6),
    ] {
        let counts = SettledCounts::from_blocks(&[(1, 0), (n, p), (65536, 65536), (0, 0)]).unwrap();
        assert_eq!(counts.width, width);
        assert_eq!(counts.block(0), Some((1, 0)));
        assert_eq!(counts.block(1), Some((n as usize, p)));
        assert_eq!(counts.block(2), None);
        assert_eq!(counts.block(3), None);
    }
}
