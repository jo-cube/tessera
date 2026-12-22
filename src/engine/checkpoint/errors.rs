//! How a stored checkpoint can fail its checks, and the errors that say so.

use super::*;

/// How a checkpoint file failed its checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Damage {
    /// The file does not exist.
    Missing,
    /// The file is shorter or longer than its format or the manifest says.
    Length { expected: u64, found: u64 },
    /// The checksum does not match the bytes.
    Checksum,
    /// A manifest version or flags this build does not read.
    Unsupported { version: u32, flags: u32 },
    /// A packed run breaks a rule of its format.
    Run(CorruptRun),
    /// The file breaks another rule of its format, or contradicts the
    /// manifest or the files beside it. The text says what is wrong.
    Inconsistent(&'static str),
}

impl Damage {
    pub(super) const MAGIC: Self =
        Self::Inconsistent("the file does not start with its magic number");
    pub(super) const KEYSPACES: Self = Self::Inconsistent("malformed keyspace table");
    pub(super) const DUPLICATE_KEYSPACE: Self =
        Self::Inconsistent("two keyspaces share a name or an ID");
    pub(super) const ORDER: Self =
        Self::Inconsistent("inconsistent file IDs, row order or catalog contents");
    pub(super) const TABLE: Self = Self::Inconsistent("invalid table file");
}

impl fmt::Display for Damage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("the file is missing"),
            Self::Length { expected, found } => {
                write!(f, "length {found} bytes where {expected} are expected")
            }
            Self::Checksum => f.write_str("checksum mismatch"),
            Self::Unsupported { version, .. } if *version != MANIFEST_VERSION => {
                write!(f, "unsupported manifest version {version}")
            }
            Self::Unsupported { flags, .. } => {
                write!(f, "unsupported manifest flags {flags:#x}")
            }
            Self::Run(error) => write!(f, "invalid run: {error}"),
            Self::Inconsistent(rule) => f.write_str(rule),
        }
    }
}

pub(super) fn corrupt(path: &Path, damage: Damage) -> Error {
    let message = format!("checkpoint file {} is damaged: {damage}", path.display());
    Error::new(ErrorKind::Corruption, message).at(path)
}

/// A file that opening needs could not be read. A missing one is damage.
pub(super) fn read_error(path: &Path) -> impl FnOnce(io::Error) -> Error + '_ {
    move |error| match error.kind() {
        io::ErrorKind::NotFound => corrupt(path, Damage::Missing),
        _ => {
            let message = format!("cannot read {}: {error}", path.display());
            Error::io(path, error, message)
        }
    }
}

/// A file or folder of a commit could not be read or written.
pub(super) fn write_error(path: &Path) -> impl FnOnce(io::Error) -> Error + '_ {
    move |error| {
        let message = format!("checkpoint failed at {}: {error}", path.display());
        Error::io(path, error, message)
    }
}

pub(super) fn over_limit(limit: usize) -> Error {
    let message = format!("recovery needs more than the memory limit of {limit} bytes");
    Error::new(ErrorKind::MemoryLimit, message)
}
