use super::*;
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub(crate) enum CompactionError {
    /// An input run is damaged, or two runs disagree about one update. The
    /// current piece is unchanged; earlier pieces stay published. Retrying
    /// damaged inputs meets the same corruption.
    Read(ReadError),
    /// The selected runs do not occupy their expected positions at
    /// publication. This piece was not published; compactions are serialized,
    /// so this is a defect, reported rather than published.
    Stale,
    /// A single indivisible range exceeds the job's bounded output allowance.
    /// Earlier pieces remain published and this piece changes nothing.
    #[non_exhaustive]
    #[cfg(test)]
    OutputLimit {
        /// Conservative output bytes needed before the next allocation.
        bytes: usize,
        /// The whole job's unpublished-output allowance.
        limit: usize,
    },
}

impl From<ReadError> for CompactionError {
    fn from(error: ReadError) -> Self {
        Self::Read(error)
    }
}

impl fmt::Display for CompactionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read(error) => error.fmt(f),
            #[cfg(test)]
            Self::OutputLimit { bytes, limit } => write!(
                f,
                "compaction output needs {bytes} bytes, allowance is {limit}"
            ),
            Self::Stale => f.write_str("compaction piece found its inputs moved"),
        }
    }
}

impl std::error::Error for CompactionError {}
