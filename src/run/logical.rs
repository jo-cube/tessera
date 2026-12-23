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
