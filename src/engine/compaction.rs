use super::*;
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum CompactionError {
    /// An input run is damaged. The current interval is unchanged. Earlier
    /// intervals stay published. Retrying meets the same corruption.
    Read(CorruptRun),
    /// The catalog no longer has the expected inputs at publication.
    Stale,
}

impl From<CorruptRun> for CompactionError {
    fn from(error: CorruptRun) -> Self {
        Self::Read(error)
    }
}

impl fmt::Display for CompactionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(error) => error.fmt(f),
            Self::Stale => f.write_str("compaction piece found its inputs moved"),
        }
    }
}

impl std::error::Error for CompactionError {}
