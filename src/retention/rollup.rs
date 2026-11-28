use std::collections::BTreeMap;

use crate::{
    blocks::{Bucket, Statistics},
    query::merge_raw,
    time::floor,
    Error, Result, SeriesId, FRAME_MS,
};

use super::{
    work::PreparedClassRollup,
    ClassDecision, MaintenancePlan,
};

pub(crate) fn compute_rollup(
    plan: &MaintenancePlan,
    class: &ClassDecision,
) -> Result<PreparedClassRollup> {
    let item = &plan.snapshot;
    let span = class
        .retiring()
        .expect("rollup computation requires a retiring span");
    let work = plan.work();
    let mut result = PreparedClassRollup::empty(plan, class, &work);

    // Only read raw blocks that actually carry this class's data.
    let class_ids = item.catalog.series_in_class(&class.class);
    let class_set = std::collections::BTreeSet::from([class.class.clone()]);
    let rows = merge_raw(
        &item.files,
        &item.head,
        &item.view.state,
        span,
        Some(&class_ids),
        Some(&class_set),
        None,
        None,
        &mut result.reads,
    )?;

    // The planned candidates for this class are the union of the per-tile
    // raw candidates computed by MaintenancePlan::work. These already restrict
    // to blocks that carry the class and overlap its retiring interval, so
    // they match exactly what merge_raw is expected to open.
    let mut planned: Vec<_> = work
        .tiles
        .iter()
        .filter(|tile| tile.class == class.class)
        .flat_map(|tile| tile.raw_candidates.iter().copied())
        .collect();
    planned.sort_unstable();
    planned.dedup();
    let mut read = result.reads.blocks.clone();
    read.sort_unstable();
    read.dedup();
    if planned != read {
        return Err(Error::Invalid(
            "rollup did not read all planned block candidates".to_owned(),
        ));
    }
    result.candidates = planned;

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
