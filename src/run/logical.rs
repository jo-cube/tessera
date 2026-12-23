//! What a read of the latest state returns, and the buffers a scan keeps.

use std::fmt;

use super::CorruptRun;
use super::merge::MergeWorkspace;

/// Scan buffers and the last key decided by the merge.
#[derive(Debug, Default)]
pub struct LogicalWorkspace {
    pub(crate) merge: MergeWorkspace,
    pub(crate) key: Vec<u8>,
}

/// The latest live value of a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LiveValue<'a> {
    /// The deciding version's sequence, or 0 for settled data.
    /// This is not a stable update identifier.
    pub seq: u64,
    /// The value, borrowed from a decoded block or the run itself.
    pub value: &'a [u8],
}

/// A live key and its latest value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct LiveRecord<'a> {
    /// The user key.
    pub key: &'a [u8],
    /// The deciding version's sequence, or 0 for settled data.
    /// This is not a stable update identifier.
    pub seq: u64,
    /// The value, borrowed from a decoded block or the run itself.
    pub value: &'a [u8],
}

/// Why a logical read could not produce a correct result.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum ReadError {
    /// An input run is damaged.
    Corrupt(CorruptRun),
    /// Two runs disagree about one logical update.
    #[cfg(test)]
    ConflictingCopies(ConflictingCopies),
}

/// Two copies of one internal key that differ in value or kind.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
#[cfg(test)]
pub(crate) struct ConflictingCopies {
    /// The user key.
    pub key: Vec<u8>,
    /// The sequence number both copies carry.
    pub seq: u64,
    /// Positions of two disagreeing runs in the run set, lower first.
    pub inputs: (usize, usize),
}

/// Lookup order can differ from directory rank; reports always name the
/// lower position first.
#[cfg(test)]
pub(super) fn conflict(key: &[u8], seq: u64, lower: usize, higher: usize) -> ReadError {
    ReadError::ConflictingCopies(ConflictingCopies {
        key: key.to_vec(),
        seq,
        inputs: (lower.min(higher), lower.max(higher)),
    })
}

impl From<CorruptRun> for ReadError {
    fn from(error: CorruptRun) -> Self {
        Self::Corrupt(error)
    }
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Corrupt(error) => error.fmt(f),
            #[cfg(test)]
            Self::ConflictingCopies(conflict) => write!(
                f,
                "runs {} and {} hold different records for sequence {} of a key",
                conflict.inputs.0, conflict.inputs.1, conflict.seq
            ),
        }
    }
}

impl std::error::Error for ReadError {}

impl LogicalWorkspace {
    pub(crate) fn retained_bytes(&self) -> usize {
        self.merge.retained_bytes() + self.key.capacity()
    }

    pub(crate) fn trim(&mut self, bytes: usize) {
        self.merge.trim(bytes);
    }
}
