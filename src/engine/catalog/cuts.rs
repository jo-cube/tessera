//! Choose weighted quantiles of restart heads or packed block separators.
//! Both indexes know the weight before each fence, so a row offers samples
//! one step apart without a visit to what lies between them. Equal cuts are
//! legal: no interval splits a version chain.
use super::*;
use crate::run::{ReadWorkspace, input_len};

fn files(row: &Row) -> impl Iterator<Item = &File> {
    row.batches.iter().flat_map(|b| b.files.iter())
}

/// A key of one row, and the raw bytes of that row halfway back to the
/// sample before it and halfway on to the next.
type Sample = (Vec<u8>, u64, u64);

fn weight(file: &File) -> u64 {
    match file {
        File::Waiting(s) => s.weight,
        File::Packed(view) => view.run.raw_block_bytes(),
    }
}

fn fences(file: &File) -> usize {
    match file {
        File::Waiting(s) => s.fences(),
        File::Packed(view) => view.run.view().block_count(),
    }
}

fn records(file: &File) -> usize {
    match file {
        File::Waiting(s) => s.n,
        File::Packed(view) => view.run.view().len(),
    }
}

/// Raw bytes of the file before a fence.
fn before(file: &File, fence: usize) -> u64 {
    match file {
        File::Waiting(s) => s.fence(fence).1,
        File::Packed(view) => view.run.raw_through(fence),
    }
}

fn key(file: &File, fence: usize) -> Result<Vec<u8>, waiting::Error> {
    Ok(match file {
        File::Waiting(s) => s.fence(fence).0.to_vec(),
        File::Packed(view) => view.run.separator(fence)?,
    })
}

/// Keys of a row at least `step` apart, from its first key on, with the row's
/// weight before each. Then the weight of the whole row.
type Found = (Vec<(Vec<u8>, u64)>, u64);

fn sample(row: &Row, step: u64) -> Result<Found, waiting::Error> {
    let mut found = vec![(files(row).next().unwrap().bounds().0.to_vec(), 0)];
    let mut start = 0;
    let mut next = step;
    for file in files(row) {
        let n = fences(file);
        let mut i = 0;
        while start + weight(file) >= next {
            let mut end = n;
            while i < end {
                let mid = i + (end - i) / 2;
                if start + before(file, mid) < next {
                    i = mid + 1;
                } else {
                    end = mid;
                }
            }
            if i == n {
                break;
            }
            let at = start + before(file, i);
            found.push((key(file, i)?, at));
            next = at + step;
            i += 1;
        }
        start += weight(file);
    }
    Ok((found, start))
}

/// The same from the records themselves, for a row with too few fences.
fn read(row: &Row, step: u64) -> Result<Found, waiting::Error> {
    let mut found = vec![(files(row).next().unwrap().bounds().0.to_vec(), 0)];
    let mut at = 0;
    let mut next = step;
    let mut visit = |key: &[u8], weight: u64| {
        if at >= next {
            found.push((key.to_vec(), at));
            next = at + step;
        }
        at += weight;
    };
    let mut scratch = ReadWorkspace::default();
    for file in files(row) {
        match file {
            File::Waiting(s) => {
                let mut pos = waiting::Position::seek(s, &[])?;
                while let Some(p) = &mut pos {
                    visit(p.head().0, p.weight());
                    if !p.advance()? {
                        break;
                    }
                }
            }
            File::Packed(view) => {
                let mut cursor = view.run.view().cursor(&mut scratch);
                while let Some(r) = cursor.next_record()? {
                    visit(r.key, input_len(r.key, r.value) as u64);
                }
            }
        }
    }
    Ok((found, at))
}

/// Cuts for `count` pieces of about equal weight.
///
/// With steps of `total / (count * (16 + rows))` every row is placed within
/// half a step at each cut, so a piece differs from the mean by less than the
/// mean, whatever the rows look like. Fences further apart than that will do
/// while all rows together are off by at most half of the mean. A row with
/// fewer fences yet is small, and is read.
pub(super) fn choose(rows: &[Row], count: usize) -> Result<Vec<Vec<u8>>, waiting::Error> {
    let total: u64 = rows.iter().flat_map(files).map(weight).sum();
    if count == 1 {
        return Ok(Vec::new());
    }
    let step = (total / (count * (16 + rows.len())) as u64).max(1);
    let apart = (total / (2 * count * rows.len()) as u64).max(step);
    let mut samples = Vec::<Sample>::new();
    let mut twice = 0;
    for row in rows {
        let sum = |part: fn(&File) -> u64| files(row).map(part).sum::<u64>();
        let few = sum(|f| fences(f) as u64);
        let coarse = sum(weight) / few.max(1) > apart && sum(|f| records(f) as u64) > 2 * few;
        let (found, all) = if coarse {
            read(row, step)?
        } else {
            sample(row, step)?
        };
        twice += 2 * all;
        let mut back = 0;
        let mut found = found.into_iter().peekable();
        while let Some((key, at)) = found.next() {
            let forth = found.peek().map_or(all, |s| s.1).saturating_sub(at);
            samples.push((key, back, forth));
            back = forth;
        }
    }
    // Rows come sorted, which a stable sort merges instead of starting over.
    samples.sort_by(|a, b| a.0.cmp(&b.0));
    // A heavy version chain has one possible boundary, however many
    // samples landed on it. Reserve distinct fences for later pieces.
    samples.dedup_by(|a, b| {
        if a.0 != b.0 {
            return false;
        }
        b.1 += a.1;
        b.2 += a.2;
        true
    });
    // From here on the first weight is twice all that lies before a sample.
    let mut sum = 0;
    for (_, back, forth) in &mut samples {
        let here = sum + *back;
        sum = here + *forth;
        *back = here;
    }
    let mut cuts = Vec::with_capacity(count - 1);
    let pieces = count.min(samples.len());
    let mut at = 0;
    for i in 1..pieces {
        at += 1;
        let target = u128::from(twice) * i as u128;
        let distance = |j: usize| (u128::from(samples[j].1) * pieces as u128).abs_diff(target);
        while at < samples.len() - (pieces - i) && distance(at + 1) < distance(at) {
            at += 1;
        }
        cuts.push(samples[at].0.clone());
    }
    if let Some((last, ..)) = samples.last() {
        cuts.resize(count - 1, last.clone());
    }
    Ok(cuts)
}

pub(super) fn divide(
    pool: &ChunkPool,
    row: &Row,
    cuts: &[Vec<u8>],
) -> Result<Pages<Batch>, waiting::Error> {
    let mut groups: Vec<(usize, Vec<File>)> = vec![];
    let mut push = |index, file| {
        if groups.last().is_none_or(|g| g.0 != index) {
            groups.push((index, vec![]));
        }
        groups.last_mut().unwrap().1.push(file);
    };
    let mut scratch = ReadWorkspace::default();
    for file in files(row) {
        let (lo, hi) = file.bounds();
        let start = cuts.partition_point(|k| k.as_slice() <= lo);
        let end = cuts.partition_point(|k| k.as_slice() <= hi);
        if start == end {
            push(start, file.clone());
            continue;
        }
        let inside = &cuts[start..end];
        match file {
            File::Waiting(s) => {
                for (i, part) in waiting::partition(pool, s, inside)? {
                    push(start + i, File::Waiting(part));
                }
            }
            File::Packed(v) => {
                for i in 0..=inside.len() {
                    let lo = i.checked_sub(1).map(|j| inside[j].as_slice());
                    let hi = inside.get(i).map(Vec::as_slice);
                    if let Some(run) = v.run.bounded(lo, hi, &mut scratch)? {
                        push(start + i, File::packed(run, pool.ledger()));
                    }
                }
            }
        }
    }
    Ok(groups
        .into_iter()
        .map(|(i, files)| Batch::new(pool, i, files))
        .collect())
}
