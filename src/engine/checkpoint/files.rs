//! The data files of a checkpoint directory: what they are called, what they
//! hold, and how one is written, reused, read and removed.
//!
//! All generations share them. A data file is named by its ID, and no ID is
//! given twice, so a file never changes: a new one is written under a
//! temporary name, synced and renamed. Under its final name it is whole.
//!
//! | Folder | Name | Holds |
//! | --- | --- | --- |
//! | `dicts` | 16 hex digits | a trained dictionary ([`dictionary_file`]) |
//! | `runs` | 32 hex digits | a packed run and its filters ([`encode_run`]), the value pages of a flush, or a key file that refers to them |
//! | `tables` | 32 hex digits | records of one cohort that are not flushed yet ([`encode_table`]) |
//!
//! A manifest lists the files its generation needs, each with its length and
//! checksum. A commit writes only those the directory does not have. It takes
//! a file of the recorded length for whole and does not read it: opening
//! checks every byte of every file.

use super::*;

pub(super) const DICTS: &str = "dicts";
pub(super) const RUNS: &str = "runs";
pub(super) const TABLES: &str = "tables";

/// The folders of data files, in the order a commit writes and syncs them:
/// files refer only to files of their own folder or of one before it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Folder {
    Dictionaries,
    Runs,
    Tables,
}

/// A file's length and the CRC-32 of its bytes.
pub(super) type Stamp = (u64, u32);

impl Folder {
    pub(super) const ALL: [Self; 3] = [Self::Dictionaries, Self::Runs, Self::Tables];

    pub(super) fn at(self, dir: &Path) -> PathBuf {
        dir.join(match self {
            Self::Dictionaries => DICTS,
            Self::Runs => RUNS,
            Self::Tables => TABLES,
        })
    }

    fn digits(self) -> usize {
        match self {
            Self::Dictionaries => 16,
            Self::Runs | Self::Tables => 32,
        }
    }

    pub(super) fn path(self, dir: &Path, id: u128) -> PathBuf {
        let digits = self.digits();
        self.at(dir).join(format!("{id:0digits$x}"))
    }

    /// The ID in a file name and whether it is the temporary name, or `None`
    /// if this folder has no such names.
    fn parse(self, name: &str) -> Option<(u128, bool)> {
        let temporary = name.strip_suffix(".tmp");
        let digits = temporary.unwrap_or(name);
        if digits.len() != self.digits() || !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        Some((u128::from_str_radix(digits, 16).ok()?, temporary.is_some()))
    }
}

/// Writes the new file `path`, or writes it again from its start, and syncs
/// it.
pub(super) fn write_synced<T>(
    path: &Path,
    fill: impl FnOnce(&File) -> io::Result<T>,
) -> io::Result<T> {
    let file = File::create(path)?;
    let filled = fill(&file)?;
    file.sync_all()?;
    Ok(filled)
}

/// Writes a data file. A temporary file that a failed commit left is
/// overwritten.
pub(super) fn write_file<T>(
    path: &Path,
    fill: impl FnOnce(&File) -> io::Result<T>,
) -> io::Result<T> {
    let tmp = path.with_extension("tmp");
    let filled = write_synced(&tmp, fill)?;
    reached(Step::FileWritten)?;
    fs::rename(&tmp, path)?;
    reached(Step::FileNamed)?;
    Ok(filled)
}

/// Whether the directory has the data file `path` with this length.
pub(super) fn is_stored(path: &Path, len: u64) -> io::Result<bool> {
    match fs::metadata(path) {
        Ok(found) => Ok(found.len() == len),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// Reads a file that must have exactly `len` bytes. Another length is damage,
/// found before anything is allocated for it.
pub(super) fn read_exactly(path: &Path, len: u64) -> Result<Vec<u8>, OpenError> {
    let check = |found| {
        let expected = len;
        (found == len)
            .then_some(())
            .ok_or_else(|| corrupt(path, Damage::Length { expected, found }))
    };
    let file = File::open(path).map_err(read_error(path))?;
    check(file.metadata().map_err(read_error(path))?.len())?;
    let mut bytes = Vec::with_capacity(len as usize);
    file.take(len)
        .read_to_end(&mut bytes)
        .map_err(read_error(path))?;
    check(bytes.len() as u64)?;
    Ok(bytes)
}

/// Reads a file that must have the length and checksum of its manifest entry.
pub(super) fn read_file(path: &Path, (len, sum): Stamp) -> Result<Vec<u8>, OpenError> {
    let bytes = read_exactly(path, len)?;
    if crc(&[&bytes]) != sum {
        return Err(corrupt(path, Damage::Checksum));
    }
    Ok(bytes)
}

/// Removes every data file and temporary file outside `keep` and returns how
/// many it removed and how many removals failed. Files with other names than
/// a commit gives are not touched.
pub(super) fn remove_others(dir: &Path, keep: &HashSet<(Folder, u128)>) -> (usize, usize) {
    let (mut removed, mut failed) = (0, 0);
    for folder in Folder::ALL {
        let Ok(entries) = fs::read_dir(folder.at(dir)) else {
            failed += 1;
            continue;
        };
        for entry in entries {
            let Ok(entry) = entry else {
                failed += 1;
                continue;
            };
            let name = entry.file_name();
            match name.to_str().and_then(|name| folder.parse(name)) {
                Some((id, temporary)) if temporary || !keep.contains(&(folder, id)) => {
                    match fs::remove_file(entry.path()) {
                        Ok(()) => removed += 1,
                        Err(_) => failed += 1,
                    }
                }
                _ => {}
            }
        }
    }
    (removed, failed)
}

/// Passes bytes on, counting and summing them.
pub(super) struct Summed<W> {
    out: W,
    sum: Hasher,
    len: u64,
}

impl<W: Write> Summed<W> {
    /// Sums whole buffers rather than the small pieces written to them.
    pub(super) fn buffered(out: W) -> BufWriter<Self> {
        BufWriter::new(Self {
            out,
            sum: Hasher::new(),
            len: 0,
        })
    }

    /// The length and checksum of what has been written.
    pub(super) fn stamp(out: &mut BufWriter<Self>) -> io::Result<Stamp> {
        out.flush()?;
        Ok((out.get_ref().len, out.get_ref().sum.clone().finalize()))
    }
}

impl<W: Write> Write for Summed<W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.out.write(bytes)?;
        self.sum.update(&bytes[..written]);
        self.len += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }
}

/// The length of a run file beyond the run and its filters' words.
pub(super) const RUN_TRAILER_LEN: usize = 16;

/// The length of `run`'s file.
pub(super) fn run_file_len(run: &Run<Vec<u8>>) -> u64 {
    (run.stored_len() + run.filter_bytes() + run.prefix_filter_encoded_bytes() + RUN_TRAILER_LEN)
        as u64
}

/// Writes `run`'s file: the run, the words of its key filter and of its
/// prefix filter, then the prefix rule's tag `u64`, the length of the key
/// filter `u32` and a CRC-32 of everything after the run.
pub(super) fn encode_run(run: &Run<Vec<u8>>, out: impl Write) -> io::Result<Stamp> {
    let mut out = Summed::buffered(out);
    for bytes in run.chunks() {
        out.write_all(bytes)?;
    }
    let mut filters = Hasher::new();
    let mut put = |bytes: &[u8]| {
        filters.update(bytes);
        out.write_all(bytes)
    };
    for word in run.filter_words().chain(run.prefix_filter_words()) {
        put(&word)?;
    }
    let tag = run.prefix_filter().map_or(0, |filter| filter.tag());
    put(&tag.to_le_bytes())?;
    let key_filter = u32::try_from(run.filter_bytes()).expect("bounded filter");
    put(&key_filter.to_le_bytes())?;
    out.write_all(&filters.finalize().to_le_bytes())?;
    Summed::stamp(&mut out)
}

/// What follows the run of `run_len` bytes in a run file that has passed its
/// checksum: the words of both filters, the prefix rule's tag and the length
/// of the key filter. The manifest checked that the file has room for them.
pub(super) fn split_filters(file: &[u8], run_len: usize) -> (&[u8], u64, usize) {
    let (words, trailer) = file[run_len..].split_at(file.len() - run_len - RUN_TRAILER_LEN);
    let tag = u64::from_le_bytes(trailer[..8].try_into().unwrap());
    let key_filter = u32::from_le_bytes(trailer[8..12].try_into().unwrap());
    (words, tag, key_filter as usize)
}

/// The length of a dictionary's file beyond the dictionary.
pub(super) const DICTIONARY_OVERHEAD: usize = 24;

/// A file that ends with the CRC-32 of the bytes before has this CRC-32
/// itself, whatever it holds.
const SEALED: u32 = 0x2144_df1c;

/// The length and checksum of `dictionary`'s file.
pub(super) fn dictionary_stamp(dictionary: &SharedDictionary) -> Stamp {
    (
        (dictionary.bytes.len() + DICTIONARY_OVERHEAD) as u64,
        SEALED,
    )
}

/// `dictionary`'s file: the magic number, its ID `u64`, its length `u32`, the
/// dictionary and a CRC-32 of all that.
pub(super) fn dictionary_file(dictionary: &SharedDictionary) -> Vec<u8> {
    let mut out = Vec::with_capacity(dictionary.bytes.len() + DICTIONARY_OVERHEAD);
    out.extend_from_slice(b"TSRDICT1");
    out.extend_from_slice(&dictionary.id.to_le_bytes());
    out.extend_from_slice(&(dictionary.bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&dictionary.bytes);
    let sum = crc(&[&out]);
    out.extend_from_slice(&sum.to_le_bytes());
    out
}

/// The dictionary in a file that has passed its checksum.
pub(super) fn recover_dictionary(
    bytes: &[u8],
    id: u64,
    ledger: Arc<crate::ledger::Ledger>,
) -> Option<Arc<SharedDictionary>> {
    let mut input = Decoder(bytes.strip_prefix(b"TSRDICT1")?);
    let same_id = input.word()? == id;
    let len = u32::from_le_bytes(input.0.split_off(..4)?.try_into().ok()?) as usize;
    let dictionary = input.0.split_off(..len)?;
    if !same_id || input.0.len() != 4 {
        return None;
    }
    SharedDictionary::new(id, dictionary.to_vec(), ledger)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::Scratch;

    #[test]
    fn a_dictionary_file_has_the_stamp_known_before_it_is_built() {
        let samples: Vec<Vec<u8>> = (0..2000u32)
            .map(|i| format!("{{\"name\":\"item {i}\",\"price\":{}}}", i % 97).into_bytes())
            .collect();
        let sizes: Vec<_> = samples.iter().map(Vec::len).collect();
        let mut trained = Vec::with_capacity(4096);
        zstd_safe::train_from_buffer(&mut trained, &samples.concat(), &sizes).unwrap();
        let ledger = crate::ledger::Ledger::new();
        for id in [1, u64::MAX] {
            let dictionary =
                SharedDictionary::new(id, trained.clone(), Arc::clone(&ledger)).unwrap();
            let bytes = dictionary_file(&dictionary);
            assert_eq!(
                dictionary_stamp(&dictionary),
                (bytes.len() as u64, crc(&[&bytes]))
            );
            let read = recover_dictionary(&bytes, id, Arc::clone(&ledger)).unwrap();
            assert_eq!(read.bytes, dictionary.bytes);
            assert!(recover_dictionary(&bytes, 2, Arc::clone(&ledger)).is_none());
            for cut in 0..bytes.len() {
                assert!(recover_dictionary(&bytes[..cut], id, Arc::clone(&ledger)).is_none());
            }
        }
    }

    #[test]
    fn only_files_a_commit_can_have_written_are_removed() {
        let dir = Scratch::new("remove-others");
        let keep = HashSet::from([
            (Folder::Dictionaries, 0xa),
            (Folder::Runs, 0xb),
            (Folder::Tables, 0xc),
        ]);
        let mut left = Vec::new();
        let mut gone = Vec::new();
        for folder in Folder::ALL {
            fs::create_dir_all(folder.at(&dir.0)).unwrap();
            for id in 0xa..=0xc {
                let path = folder.path(&dir.0, id);
                gone.push(path.with_extension("tmp"));
                let kept = keep.contains(&(folder, id));
                if kept { &mut left } else { &mut gone }.push(path);
            }
            let at = folder.at(&dir.0);
            let digits = folder.digits();
            left.push(at.join("notes.txt"));
            left.push(at.join("f".repeat(digits - 1)));
            left.push(at.join("f".repeat(digits + 1)));
            left.push(at.join(format!("+{}", "f".repeat(digits - 1))));
        }
        for path in left.iter().chain(&gone) {
            fs::write(path, b"x").unwrap();
        }
        assert_eq!(remove_others(&dir.0, &keep), (gone.len(), 0));
        assert!(left.iter().all(|path| path.exists()));
        assert!(gone.iter().all(|path| !path.exists()));
    }
}
