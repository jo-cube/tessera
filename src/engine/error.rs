//! The one public error type and its kinds.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

use super::checkpoint::CheckpointReport;
use super::{BackgroundError, CompactionError, ReadError, UpdateError};

/// `Result` with Tessera's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// What kind of failure an [`Error`] is. Match on it; new kinds may be added.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// An option outside its range, or an operation this engine was not
    /// configured for, such as a checkpoint of an in-memory engine.
    Config,
    /// A key, value, record, metadata blob or keyspace name outside its
    /// limits, invalid [`KeyspaceOptions`](crate::KeyspaceOptions), or a
    /// keyspace this engine cannot create.
    InvalidInput,
    /// Writer admission found no memory it can reclaim for this write, or a
    /// checkpoint being opened does not fit the memory limit.
    MemoryLimit,
    /// The keyspace was dropped.
    KeyspaceDropped,
    /// The keyspace belongs to another engine.
    UnknownKeyspace,
    /// Another engine or process holds the directory's `LOCK`.
    Locked,
    /// A filesystem or thread startup failure.
    Io,
    /// Stored data failed a check, or two copies of one update disagree.
    Corruption,
    /// The engine was closed.
    Stopped,
    /// A worker failed, a write-queue applier panicked, or a write or
    /// checkpoint was refused because an earlier panic stopped background
    /// work.
    Background,
}

/// Tessera's one error type: a kind, a message and, for filesystem
/// failures, the path and the underlying [`io::Error`] as its
/// [`source`](std::error::Error::source).
///
/// It is one pointer wide, so `Result<()>` is too. `Send + Sync + 'static`.
pub struct Error {
    inner: Box<Inner>,
}

struct Inner {
    kind: ErrorKind,
    message: String,
    path: Option<PathBuf>,
    source: Option<io::Error>,
    /// What a failed checkpoint committed, if it did.
    committed: Option<CheckpointReport>,
    /// The positions of a batch that a failed `write_each` did not apply.
    unapplied: Vec<usize>,
}

impl Error {
    pub(crate) fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            inner: Box::new(Inner {
                kind,
                message: message.into(),
                path: None,
                source: None,
                committed: None,
                unapplied: Vec::new(),
            }),
        }
    }

    pub(crate) fn at(mut self, path: impl Into<PathBuf>) -> Self {
        self.inner.path = Some(path.into());
        self
    }

    pub(crate) fn io(action: &str, source: io::Error) -> Self {
        let mut error = Self::new(ErrorKind::Io, action);
        error.inner.source = Some(source);
        error
    }

    pub(crate) fn stopped() -> Self {
        Self::new(ErrorKind::Stopped, "the engine was closed")
    }

    pub(crate) fn keyspace_dropped(name: &str) -> Self {
        Self::new(
            ErrorKind::KeyspaceDropped,
            format!("keyspace {name:?} was dropped"),
        )
    }

    /// Records that a checkpoint is committed although it failed.
    pub(super) fn with_committed(mut self, report: CheckpointReport) -> Self {
        self.inner.committed = Some(report);
        self
    }

    /// Adds `note` to the end of the message.
    pub(super) fn with_note(mut self, note: &str) -> Self {
        self.inner.message += note;
        self
    }

    /// Records which positions of a `write_each` batch were not applied.
    pub(super) fn with_unapplied(mut self, unapplied: Vec<usize>) -> Self {
        self.inner.unapplied = unapplied;
        self
    }

    pub(crate) fn unknown_keyspace(name: &str) -> Self {
        Self::new(
            ErrorKind::UnknownKeyspace,
            format!("keyspace {name:?} belongs to another engine"),
        )
    }

    /// The kind of failure.
    pub fn kind(&self) -> ErrorKind {
        self.inner.kind
    }

    /// The file or directory involved, if any.
    pub fn path(&self) -> Option<&Path> {
        self.inner.path.as_deref()
    }

    /// Whether the engine confirmed that a failed checkpoint replaced
    /// `CURRENT`. A later directory sync can still fail, leaving durability
    /// uncertain. If the rename reports an error and `CURRENT` cannot be read
    /// back, this returns `false` even though the rename may have succeeded.
    pub fn checkpoint_committed(&self) -> bool {
        self.inner.committed.is_some()
    }

    pub(super) fn committed_report(&self) -> Option<CheckpointReport> {
        self.inner.committed
    }

    /// For an error from [`Engine::write_each`], the positions in its batch
    /// whose operations were not applied, ascending: every position if the
    /// call failed before applying any. Empty for errors from other calls.
    ///
    /// [`Engine::write_each`]: crate::Engine::write_each
    pub fn unapplied_indices(&self) -> impl Iterator<Item = usize> + use<> {
        self.inner.unapplied.clone().into_iter()
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Error")
            .field("kind", &self.inner.kind)
            .field("message", &self.inner.message)
            .field("path", &self.inner.path)
            .field("source", &self.inner.source)
            .field("checkpoint_committed", &self.checkpoint_committed())
            .finish_non_exhaustive()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.inner.message)?;
        if let Some(source) = &self.inner.source {
            if let Some(path) = self.path() {
                write!(f, " {}", path.display())?;
            }
            write!(f, ": {source}")?;
        }
        if self.checkpoint_committed() {
            f.write_str(", after CURRENT was replaced")?;
        }
        Ok(())
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.inner
            .source
            .as_ref()
            .map(|source| source as &(dyn std::error::Error + 'static))
    }
}

impl From<Error> for io::Error {
    /// Keeps the kind of an underlying [`io::Error`]; maps the other kinds to
    /// the closest [`io::ErrorKind`]. Retrieve the [`Error`] with [`io::Error::get_ref`].
    fn from(error: Error) -> Self {
        let kind = match error.kind() {
            ErrorKind::Io => error
                .inner
                .source
                .as_ref()
                .map_or(io::ErrorKind::Other, io::Error::kind),
            ErrorKind::Config | ErrorKind::InvalidInput | ErrorKind::UnknownKeyspace => {
                io::ErrorKind::InvalidInput
            }
            ErrorKind::MemoryLimit => io::ErrorKind::OutOfMemory,
            ErrorKind::KeyspaceDropped => io::ErrorKind::NotFound,
            ErrorKind::Locked => io::ErrorKind::ResourceBusy,
            ErrorKind::Corruption => io::ErrorKind::InvalidData,
            ErrorKind::Stopped | ErrorKind::Background => io::ErrorKind::Other,
        };
        io::Error::new(kind, error)
    }
}

impl From<UpdateError> for Error {
    fn from(error: UpdateError) -> Self {
        let kind = match &error {
            #[cfg(test)]
            UpdateError::Compaction(CompactionError::OutputLimit { .. }) => ErrorKind::MemoryLimit,
            UpdateError::Compaction(_) => ErrorKind::Corruption,
            UpdateError::Rejected(_) => ErrorKind::InvalidInput,
            UpdateError::MemoryLimit { .. } => ErrorKind::MemoryLimit,
            UpdateError::KeyspaceDropped => ErrorKind::KeyspaceDropped,
            UpdateError::Stopped => ErrorKind::Stopped,
            UpdateError::Worker | UpdateError::ApplierPanicked => ErrorKind::Background,
        };
        Self::new(kind, error.to_string())
    }
}

impl From<ReadError> for Error {
    fn from(error: ReadError) -> Self {
        Self::new(ErrorKind::Corruption, error.to_string())
    }
}

impl From<CompactionError> for Error {
    fn from(error: CompactionError) -> Self {
        let kind = match error {
            CompactionError::Read(_) | CompactionError::Stale => ErrorKind::Corruption,
            #[cfg(test)]
            CompactionError::OutputLimit { .. } => ErrorKind::MemoryLimit,
        };
        Self::new(kind, error.to_string())
    }
}

impl From<BackgroundError> for Error {
    fn from(error: BackgroundError) -> Self {
        match error {
            BackgroundError::Panicked(_) => Self::new(ErrorKind::Background, error.to_string()),
            BackgroundError::Failed(failure) => Self::from(failure),
        }
    }
}

const _: () = {
    const fn bounds<T: Send + Sync + 'static>() {}
    bounds::<Error>();
    assert!(size_of::<Result<()>>() == size_of::<usize>());
};
