use std::collections::{BTreeMap, BTreeSet};

use crate::{
    blocks::{Kind, Statistics},
    engine::Snapshot,
    time::floor,
    Error, Result, Series, SeriesId, Span, FRAME_MS,
};

use super::{
    layout::{coverage_layout, make_plan, raw_segments, PlannedBucket},
    merge_raw, ActivityResult, Coverage, CoverageSpan, QueryOptions, QueryPlan, RawResult,
    ReadEvidence, ValueActivity, Window, WindowResult,
};

pub(crate) fn raw(snapshot: &Snapshot, span: Span, options: &QueryOptions) -> Result<RawResult> {
    span.validate()?;
    options.validate()?;
    let (series, ids, mut evidence) = selected(snapshot, options);
    let coverage = raw_segments(&snapshot.view.state, span);
    let mut rows = Vec::new();
    if let Some(live) = coverage.iter().find(|item| item.coverage == Coverage::Raw) {
        rows = merge_raw(
            &snapshot.files,
            &snapshot.head,
            &snapshot.view.state,
            live.span,
            Some(&ids),
            Some(snapshot.view.config.max_result),
            &mut evidence,
        )?
        .into_values()
        .collect();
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
    let ids = series.iter().map(|item| item.id).collect();
    let mut recent: BTreeMap<(SeriesId, i64), Statistics> = BTreeMap::new();
    if let Some(area) = raw {
        let rows = merge_raw(
            &snapshot.files,
            &snapshot.head,
            &snapshot.view.state,
            area,
            Some(&ids),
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
    let mut windows = Vec::with_capacity(series.len() * buckets.len());
    for entry in &series {
        for bucket in &buckets {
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

pub(crate) fn activity(
    snapshot: &Snapshot,
    span: Span,
    options: &QueryOptions,
    name: &str,
) -> Result<ActivityResult> {
    span.validate()?;
    options.validate()?;
    let (series, ids, mut evidence) = selected(snapshot, options);
    let layout = coverage_layout(&snapshot.view.state, span, snapshot.view.config.max_result)?;
    let mut active = BTreeSet::new();
    if !ids.is_empty() {
        if let Some(area) = layout.raw {
            let rows = merge_raw(
                &snapshot.files,
                &snapshot.head,
                &snapshot.view.state,
                area,
                Some(&ids),
                None,
                &mut evidence,
            )?;
            active.extend(rows.into_keys().map(|(id, _)| id));
        }
        let archive = load_archive(snapshot, span, &ids, &layout.rollup_candidates, &mut evidence)?;
        // A stored bucket always has a nonzero count; only fully requested
        // buckets prove activity, a clipped archive bucket stays unknown.
        active.extend(
            archive
                .into_keys()
                .filter(|&(_, start)| start + FRAME_MS <= span.end)
                .map(|(id, _)| id),
        );
    }
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for entry in &series {
        if active.contains(&entry.id) {
            if let Some(value) = entry.key.value(name) {
                *counts.entry(value).or_default() += 1;
            }
        }
    }
    let values = counts
        .into_iter()
        .map(|(value, series)| ValueActivity {
            value: value.to_owned(),
            series,
        })
        .collect();
    Ok(ActivityResult {
        series,
        name: name.to_owned(),
        values,
        unknown: unknown_ranges(&layout.buckets),
        evidence,
    })
}

fn unknown_ranges(buckets: &[PlannedBucket]) -> Vec<CoverageSpan> {
    let mut unknown: Vec<CoverageSpan> = Vec::new();
    for bucket in buckets {
        if bucket.tier != Coverage::Uncovered {
            continue;
        }
        match unknown.last_mut() {
            Some(last) if last.gap == bucket.gap && last.span.end == bucket.span.start => {
                last.span.end = bucket.span.end;
            }
            _ => unknown.push(CoverageSpan {
                span: bucket.span,
                coverage: Coverage::Uncovered,
                gap: bucket.gap,
            }),
        }
    }
    unknown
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
