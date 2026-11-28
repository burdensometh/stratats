use std::collections::{btree_map, BTreeMap, BTreeSet};

use crate::{
    blocks::{BlockFiles, Kind},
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
    classes: Option<&BTreeSet<String>>,
    series_floor: Option<&BTreeMap<SeriesId, i64>>,
    cap: Option<usize>,
    evidence: &mut ReadEvidence,
) -> Result<BTreeMap<(SeriesId, i64), Sample>> {
    let mut winners = Winners::new(cap);
    if series.is_some_and(BTreeSet::is_empty) {
        return Ok(winners.rows);
    }
    // A series only yields raw points at or above its own retention class's
    // raw frontier. In a shared block this drops the rows of a class that has
    // already rolled up while another class in the same block stays raw.
    // Maintenance passes `None` because it must read the whole retiring span.
    let live = |sample: &Sample| -> bool {
        series_floor
            .as_ref()
            .and_then(|floors| floors.get(&sample.series))
            .is_none_or(|floor| sample.time >= *floor)
    };
    // Only blocks carrying at least one queried series can hold a relevant
    // row; the class set is not sufficient on its own because a shared block
    // also carries other classes' rows. Blocks for unrelated series are still
    // skipped, keeping cold reads focused on the requested retention classes.
    for block in view
        .active
        .iter()
        .filter(|block| block.kind == Kind::Raw && block.span.overlaps(span))
        .filter(|block| {
            classes.as_ref().is_none_or(|wanted| {
                block
                    .classes
                    .iter()
                    .any(|name| wanted.contains(name))
            })
        })
    {
        let read = files.open_cursor(block, span, series)?;
        evidence.blocks.push(block.id);
        evidence.pages += read.pages;
        evidence.bytes += read.bytes;
        evidence.decoded_raw += block.rows;
        evidence.eligible_raw += read.rows.len();
        for sample in read.rows {
            if live(&sample) {
                winners.offer(sample)?;
            }
        }
    }

    if let Some(ids) = series {
        for &id in ids {
            for sample in head.get_series(id, span) {
                evidence.eligible_head += 1;
                if live(&sample) {
                    winners.offer(sample)?;
                }
            }
        }
    } else {
        for sample in head.all().filter(|row| span.contains(row.time)) {
            evidence.eligible_head += 1;
            if live(&sample) {
                winners.offer(sample)?;
            }
        }
    }
    evidence.winner_count = winners.rows.len();
    evidence.shadowed_versions = winners.shadowed;
    Ok(winners.rows)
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
