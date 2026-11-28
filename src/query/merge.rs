use std::collections::BTreeSet;

use crate::{
    blocks::{BlockFiles, Kind, RawCursor},
    ingest::Head,
    manifest::RetentionView,
    Error, Result, Sample, SeriesId, Span,
};

use super::ReadEvidence;

/// Fuses every overlapping raw block and the unsealed head into one winner
/// per `(series, time)` key, streaming the result in canonical key order.
///
/// Every source yields its rows already sorted by key, so the merge only
/// keeps one current candidate per lane plus the winner being assembled:
/// with `n` sources the fusion phase holds at most `n + 1` candidates, no
/// matter how many distinct keys flow through it. Each block cursor decodes
/// a single page at a time and the returned rows are the only unbounded
/// allocation.
pub(crate) fn merge_raw(
    files: &BlockFiles,
    head: &Head,
    view: &RetentionView,
    span: Span,
    series: Option<&BTreeSet<SeriesId>>,
    cap: Option<usize>,
    evidence: &mut ReadEvidence,
) -> Result<Vec<Sample>> {
    let mut winners = Vec::new();
    if series.is_some_and(BTreeSet::is_empty) {
        return Ok(winners);
    }
    let mut lanes = Vec::new();
    for block in view
        .active
        .iter()
        .filter(|block| block.kind == Kind::Raw && block.span.overlaps(span))
    {
        lanes.push(Lane::Block(files.raw_cursor(block, span, series)?));
        evidence.blocks.push(block.id);
        evidence.pages += block.pages;
        evidence.bytes += block.bytes;
        evidence.decoded_raw += block.rows;
    }
    let head_rows: Box<dyn Iterator<Item = Sample> + '_> = match series {
        Some(ids) => Box::new(ids.iter().flat_map(|&id| head.get_series(id, span))),
        None => Box::new(head.all().filter(move |row| span.contains(row.time))),
    };
    lanes.push(Lane::Head(head_rows));

    let mut currents = Vec::with_capacity(lanes.len());
    for lane in &mut lanes {
        currents.push(draw(lane, evidence)?);
    }
    let mut shadowed = 0;
    while let Some(key) = currents
        .iter()
        .flatten()
        .map(|sample| sample.key())
        .min()
    {
        let held = currents.iter().filter(|current| current.is_some()).count() + 1;
        evidence.peak_candidates = evidence.peak_candidates.max(held);
        let mut best: Option<Sample> = None;
        let mut group = 0;
        for (lane, current) in lanes.iter_mut().zip(currents.iter_mut()) {
            let Some(sample) = *current else { continue };
            if sample.key() != key {
                continue;
            }
            group += 1;
            best = Some(match best {
                None => sample,
                Some(winner) if sample.stamp > winner.stamp => sample,
                Some(winner) => {
                    if sample.stamp == winner.stamp && sample.value != winner.value {
                        return Err(Error::corrupt(
                            "raw merge",
                            0,
                            "same write stamp has different values",
                        ));
                    }
                    winner
                }
            });
            *current = draw(lane, evidence)?;
        }
        shadowed += group - 1;
        if cap.is_some_and(|cap| winners.len() >= cap) {
            return Err(Error::Limit("query rows"));
        }
        winners.push(best.expect("every key group has a candidate"));
    }
    evidence.winner_count = winners.len();
    evidence.shadowed_versions = shadowed;
    Ok(winners)
}

enum Lane<'a> {
    Block(RawCursor<'a>),
    Head(Box<dyn Iterator<Item = Sample> + 'a>),
}

impl Lane<'_> {
    fn next(&mut self) -> Result<Option<Sample>> {
        match self {
            Self::Block(cursor) => cursor.next_match(),
            Self::Head(rows) => Ok(rows.next()),
        }
    }
}

fn draw(lane: &mut Lane, evidence: &mut ReadEvidence) -> Result<Option<Sample>> {
    let next = lane.next()?;
    if next.is_some() {
        match lane {
            Lane::Block(_) => evidence.eligible_raw += 1,
            Lane::Head(_) => evidence.eligible_head += 1,
        }
    }
    Ok(next)
}
