//! Choose weighted quantiles of restart heads or packed block fences.
//! Thin each row while walking its index to bound scratch on long stripes.
//! A sparse index with too few fences is refined on the actual records.
//! Equal cuts are legal: no interval splits a version chain.
use super::*;
use crate::run::{ReadWorkspace, input_len};

fn files(row: &Row) -> impl Iterator<Item = &File> {
    row.batches.iter().flat_map(|b| b.files.iter())
}

pub(super) fn choose(rows: &[Row], count: usize) -> Result<Vec<Vec<u8>>, waiting::Error> {
    if count == 1 {
        return Ok(Vec::new());
    }
    let mut samples = Vec::new();
    for row in rows {
        let mut total = 0;
        let mut points = 0;
        for file in files(row) {
            match file {
                File::Waiting(s) => {
                    for (_, w) in s.weights() {
                        total += w;
                        points += 1;
                    }
                }
                File::Packed(v) => {
                    total += v.run.raw_block_bytes();
                    points += v.run.view().block_count();
                }
            }
        }
        let refine = points < count * 4;
        let step = if refine {
            1
        } else {
            (total / (count * 32) as u64).max(1)
        };
        let mut accumulated = 0;
        let mut sample = |key: &[u8], weight: u64| {
            accumulated += weight;
            if accumulated >= step {
                samples.push((key.to_vec(), accumulated));
                accumulated = 0;
            }
        };
        let mut scratch = ReadWorkspace::default();
        for file in files(row) {
            match file {
                File::Waiting(s) if refine => {
                    if let Some(mut pos) = waiting::Position::seek(s, &[])? {
                        loop {
                            sample(pos.head().0, pos.weight());
                            if !pos.advance()? {
                                break;
                            }
                        }
                    }
                }
                File::Waiting(s) => {
                    for (k, w) in s.weights() {
                        sample(k, w);
                    }
                }
                File::Packed(v) if refine => {
                    let mut cursor = v.run.view().cursor(&mut scratch);
                    while let Some(r) = cursor.next_record()? {
                        sample(r.key, input_len(r.key, r.value) as u64);
                    }
                }
                File::Packed(v) => v.run.visit_raw_weights(&mut sample)?,
            }
        }
        if accumulated > 0 {
            samples.push((row.batches.last().unwrap().max_key().to_vec(), accumulated));
        }
    }
    samples.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    // A heavy version chain has one possible boundary, however many
    // samples landed on it. Reserve distinct fences for later pieces.
    samples.dedup_by(|a, b| {
        if a.0 != b.0 {
            return false;
        }
        b.1 += a.1;
        true
    });
    let mut total = 0u128;
    for (_, weight) in &mut samples {
        let next = total + u128::from(*weight);
        *weight = total as u64;
        total = next;
    }
    let mut cuts = Vec::with_capacity(count - 1);
    let pieces = count.min(samples.len());
    let mut at = 0;
    for i in 1..pieces {
        at += 1;
        let target = total * i as u128;
        let distance = |j: usize| (u128::from(samples[j].1) * pieces as u128).abs_diff(target);
        while at < samples.len() - (pieces - i) && distance(at + 1) < distance(at) {
            at += 1;
        }
        cuts.push(samples[at].0.clone());
    }
    if let Some((last, _)) = samples.last() {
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
