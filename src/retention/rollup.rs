use std::collections::BTreeMap;

use crate::{
    blocks::{Bucket, Statistics},
    query::merge_raw,
    time::floor,
    Error, Result, SeriesId, Span, FRAME_MS,
};

use super::{work::PreparedRollup, MaintenancePlan, MaintenanceWork};

pub(crate) fn compute_rollup(
    plan: &MaintenancePlan,
    span: Span,
    work: &MaintenanceWork,
) -> Result<PreparedRollup> {
    let item = &plan.snapshot;
    let mut result = PreparedRollup::empty(plan, work);
    let rows = merge_raw(
        &item.files,
        &item.head,
        &item.view.state,
        span,
        None,
        None,
        &mut result.reads,
    )?;
    if work.candidates != result.reads.blocks {
        return Err(Error::Invalid(
            "rollup did not read all planned block candidates".to_owned(),
        ));
    }

    let mut buckets: BTreeMap<(SeriesId, i64), Statistics> = BTreeMap::new();
    for sample in rows.into_values() {
        let start = floor(sample.time, FRAME_MS);
        buckets
            .entry((sample.series, start))
            .or_default()
            .add(sample.value)?;
        result.sample(span.start, sample.time, sample.stamp)?;
    }
    for ((series, start), stats) in buckets {
        result.produced(span.start, start)?;
        result.rows.push(Bucket {
            series,
            start,
            stats,
        });
    }
    Ok(result)
}
