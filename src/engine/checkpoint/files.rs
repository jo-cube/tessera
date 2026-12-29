//! Generations share immutable files in `data/`. A dictionary name has 16
//! hex digits. Packed runs with filters, waiting objects and table files
//! use 32. Write new files under temporary names, sync and rename them.
//! Reuse tests the recorded length. Opening checks the file against the
//! length and checksum in the manifest.

use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

/// The results for the items, in their order, up to and including the first that
/// fails. Up to `threads` threads take one item at a time, this one included:
/// if the system starts fewer, the others do the work.
pub(super) fn files_in_order<I: Sync, T: Send, F: Fn(&I) -> Result<T> + Sync>(
    items: &[I],
    threads: usize,
    process: F,
) -> impl Iterator<Item = Result<T>> + use<I, T, F> {
    let next = AtomicUsize::new(0);
    let failed = AtomicBool::new(false);
    let work = || {
        let mut done = Vec::new();
        while !failed.load(Ordering::Acquire) {
            let at = next.fetch_add(1, Ordering::AcqRel);
            let Some(item) = items.get(at) else { break };
            let result = process(item);
            if result.is_err() {
                failed.store(true, Ordering::Release);
            }
            done.push((at, result));
        }
        done
    };
    let mut done = std::thread::scope(|scope| {
        let others: Vec<_> = (1..threads.min(items.len()))
            .map_while(|_| {
                let thread = std::thread::Builder::new();
                thread.spawn_scoped(scope, work).ok()
            })
            .collect();
        let mut done = work();
        for thread in others {
            done.extend(thread.join().unwrap());
        }
        done
    });
    // Items are taken in order and every taken item is finished, so nothing
    // is missing before the first failure.
    done.sort_unstable_by_key(|(at, _)| *at);
    let mut going = true;
    done.into_iter().map_while(move |(_, result)| {
        let item = going.then_some(result);
        going = item.as_ref().is_some_and(Result::is_ok);
        item
    })
}

pub(super) const DATA: &str = "data";
pub(super) type Stamp = (u64, u64);

/// Dictionaries have their own ID space. All other files share a counter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum FileId {
    Dictionary(u64),
    Data(u128),
}

impl FileId {
    pub(super) fn path(self, dir: &Path) -> PathBuf {
        dir.join(DATA).join(match self {
            Self::Dictionary(id) => format!("{id:016x}"),
            Self::Data(id) => format!("{id:032x}"),
        })
    }

    fn parse(name: &str) -> Option<(Self, bool)> {
        let temporary = name.strip_suffix(".tmp");
        let digits = temporary.unwrap_or(name);
        if !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let id = match digits.len() {
            16 => Self::Dictionary(u64::from_str_radix(digits, 16).ok()?),
            32 => Self::Data(u128::from_str_radix(digits, 16).ok()?),
            _ => return None,
        };
        Some((id, temporary.is_some()))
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
pub(super) fn read_exactly(path: &Path, len: u64) -> Result<Vec<u8>> {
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
pub(super) fn read_file(path: &Path, (len, sum): Stamp) -> Result<Vec<u8>> {
    let bytes = read_exactly(path, len)?;
    if checksum(&[&bytes]) != sum {
        return Err(corrupt(path, Damage::Checksum));
    }
    Ok(bytes)
}

/// Removes every data file and temporary file outside `keep` and returns how
/// many it removed and how many removals failed. Files with other names than
/// a commit gives are not touched.
pub(super) fn remove_others(dir: &Path, keep: &HashSet<FileId>) -> (usize, usize) {
    let (mut removed, mut failed) = (0, 0);
    let Ok(entries) = fs::read_dir(dir.join(DATA)) else {
        return (0, 1);
    };
    for entry in entries {
        let Ok(entry) = entry else {
            failed += 1;
            continue;
        };
        let name = entry.file_name();
        match name.to_str().and_then(FileId::parse) {
            Some((id, temporary)) if temporary || !keep.contains(&id) => {
                match fs::remove_file(entry.path()) {
                    Ok(()) => removed += 1,
                    Err(_) => failed += 1,
                }
            }
            _ => {}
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
    /// Place below the buffer so each update can sum whole stripes.
    pub(super) fn new(out: W) -> Self {
        Self {
            out,
            sum: Hasher::new(),
            len: 0,
        }
    }

    /// The length and checksum of what has been written.
    pub(super) fn stamp(out: &mut BufWriter<Self>) -> io::Result<Stamp> {
        out.flush()?;
        Ok((out.get_ref().len, out.get_ref().sum.finalize()))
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
pub(super) const RUN_TRAILER_LEN: usize = 12;

/// The bytes after the run and its counts and before the end of the file.
pub(super) fn filter_len(run: &Run) -> u64 {
    (run.filter_bytes() + run.prefix_filter_encoded_bytes() + RUN_TRAILER_LEN) as u64
}

/// Writes the run, whole-key and prefix filters, then the prefix rule tag
/// (`u64`) and whole-key filter length (`u32`). Returns the length and
/// XXH64 of the entire file for the manifest.
pub(super) fn encode_run(run: &Run, out: impl Write) -> io::Result<Stamp> {
    let mut out = BufWriter::new(Summed::new(out));
    run.write_checkpoint(&mut out)?;
    for word in run.filter_words().chain(run.prefix_filter_words()) {
        out.write_all(&word)?;
    }
    let tag = run.prefix_filter().map_or(0, |filter| filter.tag());
    out.write_all(&tag.to_le_bytes())?;
    let key_filter = u32::try_from(run.filter_bytes()).expect("bounded filter");
    out.write_all(&key_filter.to_le_bytes())?;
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

const DICTIONARY_MAGIC: &[u8; 8] = b"TSRDICT3";

fn dictionary_header(dictionary: &SharedDictionary) -> Vec<u8> {
    let mut out = Encoder(Vec::with_capacity(DICTIONARY_OVERHEAD));
    out.0.extend_from_slice(DICTIONARY_MAGIC);
    out.word(dictionary.id);
    out.int(dictionary.bytes.len() as u32);
    out.int(dictionary.stored_len() as u32);
    out.0
}

/// The header, training bytes and optional spellings share one manifest sum.
pub(super) fn dictionary_stamp(dictionary: &SharedDictionary) -> Stamp {
    let words = dictionary.words.as_ref().map_or(&[][..], |w| &w.bytes);
    (
        (dictionary.stored_len() + DICTIONARY_OVERHEAD) as u64,
        checksum(&[&dictionary_header(dictionary), &dictionary.bytes, words]),
    )
}

pub(super) fn dictionary_file(dictionary: &SharedDictionary) -> Vec<u8> {
    let mut out = dictionary_header(dictionary);
    out.reserve_exact(dictionary.stored_len());
    out.extend_from_slice(&dictionary.bytes);
    if let Some(words) = &dictionary.words {
        out.extend_from_slice(&words.bytes);
    }
    out
}

/// The dictionary in a file that has passed its checksum.
pub(super) fn recover_dictionary(
    bytes: &[u8],
    id: u64,
    ledger: Arc<crate::ledger::Ledger>,
) -> Option<Arc<SharedDictionary>> {
    let mut input = Decoder(bytes.strip_prefix(DICTIONARY_MAGIC)?);
    let same_id = input.word()? == id;
    let len = input.int()? as usize;
    let stored = input.int()? as usize;
    if !same_id || stored != input.0.len() {
        return None;
    }
    let (dictionary, spellings) = input.0.split_at_checked(len)?;
    let dict = SharedDictionary::new(id, dictionary.to_vec(), ledger)?;
    if spellings.is_empty() {
        Some(dict)
    } else {
        Some(dict.with_words(crate::run::words::Words::open(spellings)?))
    }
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
            let dictionary = if id == 1 {
                dictionary
            } else {
                let words = crate::run::words::Words::learn(
                    samples.iter().map(|v| (&[][..], v.as_slice())),
                )
                .unwrap();
                dictionary.with_words(words)
            };
            let bytes = dictionary_file(&dictionary);
            assert_eq!(
                dictionary_stamp(&dictionary),
                (bytes.len() as u64, checksum(&[&bytes]))
            );
            let read = recover_dictionary(&bytes, id, Arc::clone(&ledger)).unwrap();
            assert_eq!(read.bytes, dictionary.bytes);
            assert_eq!(read.memory(), dictionary.memory());
            assert_eq!(dictionary_file(&read), bytes);
            assert!(recover_dictionary(&bytes, 2, Arc::clone(&ledger)).is_none());
            for cut in 0..bytes.len() {
                assert!(recover_dictionary(&bytes[..cut], id, Arc::clone(&ledger)).is_none());
            }
        }
    }

    #[test]
    fn only_files_a_commit_can_have_written_are_removed() {
        let dir = Scratch::new("remove-others");
        let keep = HashSet::from([FileId::Dictionary(0xa), FileId::Data(0xb)]);
        let at = dir.0.join(DATA);
        fs::create_dir_all(&at).unwrap();
        let mut left = Vec::new();
        let mut gone = Vec::new();
        for n in 0xa..=0xc {
            for id in [FileId::Dictionary(n), FileId::Data(n.into())] {
                let path = id.path(&dir.0);
                gone.push(path.with_extension("tmp"));
                if keep.contains(&id) {
                    &mut left
                } else {
                    &mut gone
                }
                .push(path);
            }
        }
        left.push(at.join("notes.txt"));
        for digits in [16, 32] {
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
