use std::collections::{btree_map, BTreeMap, BTreeSet};

use crate::{
    blocks::{BlockFiles, BlockRef, Kind},
    ingest::Head,
    manifest::RetentionView,
    Error, Result, Sample, SeriesId, Span,
};

use super::ReadEvidence;

pub(crate) fn merge_raw(
    files: &BlockFiles,
    head: &Head,
    view: &RetentionView,
    span: Span,
    series: Option<&BTreeSet<SeriesId>>,
    cap: Option<usize>,
    evidence: &mut ReadEvidence,
) -> Result<BTreeMap<(SeriesId, i64), Sample>> {
    let mut winners = Winners::new(cap);
    if series.is_some_and(BTreeSet::is_empty) {
        return Ok(winners.rows);
    }
    let blocks: Vec<&BlockRef> = view
        .active
        .iter()
        .filter(|block| block.kind == Kind::Raw && block.span.overlaps(span))
        .collect();
    collect_blocks(files, &blocks, span, series, &mut winners, evidence)?;

    if let Some(ids) = series {
        for &id in ids {
            for sample in head.get_series(id, span) {
                evidence.eligible_head += 1;
                winners.offer(sample)?;
            }
        }
    } else {
        for sample in head.all().filter(|row| span.contains(row.time)) {
            evidence.eligible_head += 1;
            winners.offer(sample)?;
        }
    }
    evidence.winner_count = winners.rows.len();
    evidence.shadowed_versions = winners.shadowed;
    Ok(winners.rows)
}

/// Merge the canonical winners of a predefined set of raw blocks. Compaction
/// uses this to rewrite overlapping blocks while preserving each series and
/// millisecond's winning value and its original write stamp.
pub(crate) fn merge_blocks(
    files: &BlockFiles,
    blocks: &[&BlockRef],
    span: Span,
    evidence: &mut ReadEvidence,
) -> Result<BTreeMap<(SeriesId, i64), Sample>> {
    let mut winners = Winners::new(None);
    collect_blocks(files, blocks, span, None, &mut winners, evidence)?;
    Ok(winners.rows)
}

fn collect_blocks(
    files: &BlockFiles,
    blocks: &[&BlockRef],
    span: Span,
    series: Option<&BTreeSet<SeriesId>>,
    winners: &mut Winners,
    evidence: &mut ReadEvidence,
) -> Result<()> {
    for block in blocks {
        let read = files.open_cursor(block, span, series)?;
        evidence.blocks.push(block.id);
        evidence.pages += read.pages;
        evidence.bytes += read.bytes;
        evidence.decoded_raw += block.rows;
        evidence.eligible_raw += read.rows.len();
        for sample in read.rows {
            winners.offer(sample)?;
        }
    }
    Ok(())
}

struct Winners {
    rows: BTreeMap<(SeriesId, i64), Sample>,
    shadowed: usize,
    cap: Option<usize>,
}

impl Winners {
    fn new(cap: Option<usize>) -> Self {
        Self {
            rows: BTreeMap::new(),
            shadowed: 0,
            cap,
        }
    }

    fn offer(&mut self, sample: Sample) -> Result<()> {
        let at_limit = self.cap.is_some_and(|cap| self.rows.len() >= cap);
        match self.rows.entry(sample.key()) {
            btree_map::Entry::Vacant(entry) => {
                if at_limit {
                    return Err(Error::Limit("query rows"));
                }
                entry.insert(sample);
            }
            btree_map::Entry::Occupied(mut entry) => {
                let old = entry.get();
                if sample.stamp > old.stamp {
                    entry.insert(sample);
                } else if sample.stamp == old.stamp && sample.value != old.value {
                    return Err(Error::corrupt(
                        "raw merge",
                        0,
                        "same write stamp has different values",
                    ));
                }
                self.shadowed += 1;
            }
        }
        Ok(())
    }
}
