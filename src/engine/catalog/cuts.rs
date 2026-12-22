//! Choose weighted quantiles of restart heads or packed block separators.
//! Both indexes know the weight before each fence, so a row offers samples
//! one step apart without a visit to what lies between them. A version
//! chain supplies at most one boundary, even if it holds most of the bytes.
use super::*;
use crate::run::{ReadWorkspace, input_len};

/// A key of one row, and the raw bytes of that row halfway back to the
/// sample before it and halfway on to the next.
type Sample = (Vec<u8>, u64, u64);

fn weight(file: &File) -> u64 {
    match &file.data {
        Data::Waiting(s) => s.weight,
        Data::Packed(run) => run.raw_block_bytes(),
    }
}

fn fences(file: &File) -> usize {
    match &file.data {
        Data::Waiting(s) => s.fences(),
        Data::Packed(run) => run.view().block_count(),
    }
}

fn records(file: &File) -> usize {
    match &file.data {
        Data::Waiting(s) => s.n,
        Data::Packed(run) => run.view().len(),
    }
}

/// Raw bytes of the file before a fence.
fn before(file: &File, fence: usize) -> u64 {
    #[cfg(test)]
    waiting::worked(|w| w.probes += 1);
    match &file.data {
        Data::Waiting(s) => s.fence(fence).1,
        Data::Packed(run) => run.raw_through(fence),
    }
}

fn key(file: &File, fence: usize) -> Result<Vec<u8>, waiting::Error> {
    #[cfg(test)]
    waiting::worked(|w| w.samples += 1);
    Ok(match &file.data {
        Data::Waiting(s) => s.fence(fence).0.to_vec(),
        Data::Packed(run) => run.separator(fence)?,
    })
}

/// Keys of a row at least `step` apart, from its first key on, with the row's
/// weight before each. Then the weight of the whole row.
type Found = (Vec<(Vec<u8>, u64)>, u64);

fn sample(row: &Row, step: u64) -> Result<Found, waiting::Error> {
    let mut found = vec![(row.files.first().unwrap().bounds().0.to_vec(), 0)];
    let mut start = 0;
    let mut next = step;
    for file in row.files.iter() {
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
    let mut found = vec![(row.files.first().unwrap().bounds().0.to_vec(), 0)];
    let mut at = 0;
    let mut next = step;
    let mut visit = |key: &[u8], weight: u64| {
        #[cfg(test)]
        waiting::worked(|w| w.samples += 1);
        if at >= next {
            found.push((key.to_vec(), at));
            next = at + step;
        }
        at += weight;
    };
    let mut scratch = ReadWorkspace::default();
    for file in row.files.iter() {
        match &file.data {
            Data::Waiting(s) => {
                let mut pos = waiting::Position::seek(s, &[])?;
                while let Some(p) = &mut pos {
                    visit(p.head().0, p.weight());
                    if !p.advance()? {
                        break;
                    }
                }
            }
            Data::Packed(run) => {
                let mut cursor = run.view().cursor(&mut scratch);
                while let Some(r) = cursor.next_record()? {
                    visit(r.key, input_len(r.key, r.value) as u64);
                }
            }
        }
    }
    Ok((found, at))
}

/// Cuts for up to `count` pieces, and the weight of all rows.
///
/// With steps of `total / (count * (16 + rows))` every row is placed within
/// half a step at each cut, so a piece differs from the mean by less than the
/// mean, whatever the rows look like. Fences further apart than that will do
/// while all rows together are off by at most half of the mean. A row with
/// fewer fences yet is small, and is read. Under a tight budget we
/// sample more sparsely, so the balance is only an estimate.
pub(super) fn choose(
    pool: &ChunkPool,
    rows: &[Row],
    count: usize,
) -> Result<(Vec<Vec<u8>>, u64), waiting::Error> {
    let total: u64 = rows.iter().flat_map(|r| r.files.iter()).map(weight).sum();
    if count == 1 {
        return Ok((Vec::new(), total));
    }
    // Very dense stripes can have thousands of intervals even under a
    // small limit. Trade some balance for a bounded sort, keeping two
    // candidates per cut. Include key storage and sorting scratch.
    let budget = pool.ledger().writer_limits().0 / 48;
    let wanted = count * (16 + rows.len());
    let n = wanted.min((budget / 96).max(2 * count));
    // Small sorts share the worker's scratch allowance.
    let extra = (n * 96).saturating_sub(128 << 10);
    let _scratch = (extra > 0).then(|| pool.ledger().charge(Account::BuildWorkspace, extra));
    let step = (total / n as u64).max(1);
    let apart = (total / (2 * count * rows.len()) as u64).max(step);
    let mut samples = Vec::<Sample>::with_capacity(n + rows.len());
    let mut twice = 0;
    for row in rows {
        let sum = |part: fn(&File) -> u64| row.files.iter().map(part).sum::<u64>();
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
    // Leave the smallest key in the first interval. A heavy key must
    // stay together even when it outweighs several requested pieces.
    let pieces = count.min(samples.len());
    let mut cuts = Vec::with_capacity(pieces - 1);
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
    #[cfg(test)]
    if super::tests::REPEAT_CUT.with(|repeat| repeat.replace(false)) {
        cuts.resize(count - 1, samples.last().unwrap().0.clone());
    }
    Ok((cuts, total))
}
