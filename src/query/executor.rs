use std::collections::{BTreeMap, BTreeSet};

use crate::{
    blocks::{Kind, Statistics},
    engine::Snapshot,
    time::floor,
    Error, Result, Series, SeriesId, Span, FRAME_MS,
};

use super::{
    layout::{make_plan, raw_segments},
    merge_raw, Coverage, QueryOptions, QueryPlan, RawResult, ReadEvidence, Window, WindowResult,
};

pub(crate) fn raw(snapshot: &Snapshot, span: Span, options: &QueryOptions) -> Result<RawResult> {
    span.validate()?;
    options.validate()?;
    let (series, ids, mut evidence) = selected(snapshot, options);
    let coverage = raw_segments(
        &snapshot.view.state,
        span,
        &series,
        &snapshot.catalog,
    );
    let mut rows = Vec::new();
    if coverage.iter().any(|item| item.coverage == Coverage::Raw) {
        // Per-series raw floors are the authoritative filter: in a shared
        // block each series follows its own class frontier, so a rolled-up
        // class's rows are dropped while another class's raw rows survive.
        let floors: BTreeMap<SeriesId, i64> = ids
            .iter()
            .map(|&id| {
                let class = snapshot.catalog.class_of(id);
                (id, snapshot.view.state.raw_floor_of(class))
            })
            .collect();
        let classes: BTreeSet<String> = ids
            .iter()
            .map(|id| snapshot.catalog.class_of(*id).to_owned())
            .collect();
        let live_start = *floors.values().min().unwrap_or(&span.end).max(&span.start);
        let area = Span {
            start: live_start,
            end: span.end,
        };
        if live_start < area.end {
            rows = merge_raw(
                &snapshot.files,
                &snapshot.head,
                &snapshot.view.state,
                area,
                Some(&ids),
                Some(&classes),
                Some(&floors),
                Some(snapshot.view.config.max_result),
                &mut evidence,
            )?
            .into_values()
            .collect();
        }
    }
    if rows.len() > snapshot.view.config.max_result
        || series.len() > snapshot.view.config.max_result
    {
        return Err(Error::Limit("query rows or series"));
    }
    Ok(RawResult {
        series,
        rows,
        coverage,
        evidence,
    })
}

pub(crate) fn explain(
    snapshot: &Snapshot,
    span: Span,
    options: &QueryOptions,
) -> Result<QueryPlan> {
    span.validate()?;
    options.validate()?;
    let (series, _, evidence) = selected(snapshot, options);
    make_plan(
        &snapshot.view.state,
        span,
        series,
        &snapshot.catalog,
        snapshot.view.config.max_result,
        evidence,
    )
}

pub(crate) fn windows(
    snapshot: &Snapshot,
    span: Span,
    options: &QueryOptions,
) -> Result<WindowResult> {
    let plan = explain(snapshot, span, options)?;
    let QueryPlan {
        series,
        buckets,
        raw,
        rollup_candidates,
        mut evidence,
        ..
    } = plan;
    if series.is_empty() {
        return Ok(WindowResult {
            series,
            windows: Vec::new(),
            evidence,
        });
    }
    let ids: BTreeSet<SeriesId> = series.iter().map(|item| item.id).collect();
    let mut recent: BTreeMap<(SeriesId, i64), Statistics> = BTreeMap::new();
    if let Some(area) = raw {
        let classes: BTreeSet<String> = ids
            .iter()
            .map(|id| snapshot.catalog.class_of(*id).to_owned())
            .collect();
        let floors: BTreeMap<SeriesId, i64> = ids
            .iter()
            .map(|&id| {
                let class = snapshot.catalog.class_of(id);
                (id, snapshot.view.state.raw_floor_of(class))
            })
            .collect();
        let rows = merge_raw(
            &snapshot.files,
            &snapshot.head,
            &snapshot.view.state,
            area,
            Some(&ids),
            Some(&classes),
            Some(&floors),
            None,
            &mut evidence,
        )?;
        for sample in rows.into_values() {
            let start = floor(sample.time, FRAME_MS);
            recent
                .entry((sample.series, start))
                .or_default()
                .add(sample.value)?;
        }
    }
    let mut archive = load_archive(snapshot, span, &ids, &rollup_candidates, &mut evidence)?;
    let mut windows = Vec::with_capacity(buckets.len());
    // `make_plan` emits one group of grid buckets per series, in `series` order.
    let group = buckets.len() / series.len();
    for (entry, group) in series.iter().zip(buckets.chunks_exact(group)) {
        for bucket in group {
            let key = (entry.id, bucket.bucket_start);
            let stats = match bucket.tier {
                Coverage::Raw => Some(recent.remove(&key).unwrap_or_default()),
                Coverage::Rollup => Some(archive.remove(&key).unwrap_or_default()),
                Coverage::Uncovered => None,
            };
            windows.push(Window {
                series: entry.id,
                bucket_start: bucket.bucket_start,
                span: bucket.span,
                coverage: bucket.tier,
                stats,
                rollup_block: bucket.block,
                gap: bucket.gap,
            });
        }
    }
    Ok(WindowResult {
        series,
        windows,
        evidence,
    })
}

fn selected(
    snapshot: &Snapshot,
    options: &QueryOptions,
) -> (Vec<Series>, BTreeSet<SeriesId>, ReadEvidence) {
    let (series, examined_series) = snapshot
        .catalog
        .match_series(options.metric.as_deref(), &options.labels);
    let ids = series.iter().map(|item| item.id).collect();
    let evidence = ReadEvidence {
        view_gen: snapshot.view.state.generation,
        visible_sequence: snapshot.sequence,
        examined_series,
        ..ReadEvidence::default()
    };
    (series, ids, evidence)
}

fn load_archive(
    snapshot: &Snapshot,
    span: Span,
    series: &BTreeSet<SeriesId>,
    selected: &[crate::blocks::BlockId],
    evidence: &mut ReadEvidence,
) -> Result<BTreeMap<(SeriesId, i64), Statistics>> {
    let view = &snapshot.view.state;
    let mut archive = BTreeMap::new();
    for block in view
        .active
        .iter()
        .filter(|block| block.kind == Kind::Rollup && selected.binary_search(&block.id).is_ok())
    {
        evidence.blocks.push(block.id);
        evidence.pages += block.pages;
        evidence.bytes += block.bytes;
        for bucket in snapshot.files.read_rollup(block)? {
            if span.contains(bucket.start)
                && series.contains(&bucket.series)
                && archive.insert(bucket.key(), bucket.stats).is_some()
            {
                return Err(Error::corrupt(
                    &block.name(),
                    0,
                    "duplicate bucket in retention cover",
                ));
            }
        }
    }
    Ok(archive)
}
