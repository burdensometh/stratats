use crate::{
    blocks::{BlockId, BlockRef, Kind},
    manifest::RetentionView,
    series::Series,
    time::floor,
    Error, Result, FRAME_MS,
};

use super::{Coverage, CoverageSpan, ReadEvidence};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gap {
    BeforeHistory,
    Expired,
    RawExpired,
    PartialRollup,
    MissingProof,
}

impl Gap {
    pub fn name(self) -> &'static str {
        match self {
            Self::BeforeHistory => "before_history",
            Self::Expired => "expired",
            Self::RawExpired => "raw_expired",
            Self::PartialRollup => "partial_rollup",
            Self::MissingProof => "missing_proof",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlannedBucket {
    pub bucket_start: i64,
    pub span: crate::Span,
    pub tier: Coverage,
    pub block: Option<BlockId>,
    pub gap: Option<Gap>,
}

impl PlannedBucket {
    fn uncovered(mut self, reason: Gap) -> Self {
        self.tier = Coverage::Uncovered;
        self.gap = Some(reason);
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryPlan {
    pub request: crate::Span,
    pub series: Vec<Series>,
    pub buckets: Vec<PlannedBucket>,
    pub raw: Option<crate::Span>,
    pub raw_candidates: Vec<BlockId>,
    pub rollup_candidates: Vec<BlockId>,
    pub evidence: ReadEvidence,
}

/// Raw coverage for a set of selected series. Each series's class decides
/// where raw points remain readable, so a single range query can present
/// different retention layers side by side.
pub(crate) fn raw_segments(
    view: &RetentionView,
    span: crate::Span,
    series: &[Series],
    catalog: &crate::series::Catalog,
) -> Vec<CoverageSpan> {
    let mut boundaries: Vec<i64> = vec![span.start, span.end];
    boundaries.push(view.history_start);
    for item in &view.classes {
        boundaries.push(item.raw_floor);
        boundaries.push(item.rollup_floor);
    }
    boundaries.retain(|point| span.start < *point && *point < span.end);
    boundaries.sort_unstable();
    boundaries.dedup();

    let mut cuts = vec![span.start];
    cuts.extend(boundaries);
    cuts.push(span.end);

    let mut segments = Vec::new();
    for window in cuts.windows(2) {
        let (start, end) = (window[0], window[1]);
        if start >= end {
            continue;
        }
        let probe = start;
        // A segment is raw-readable when a selected series's raw tier reaches
        // into it. The tier boundary is half-open, so coverage is judged by
        // the segment's end against each class floor: a frame straddling a
        // floor still exposes the raw points on its live side.
        let mut any_raw = false;
        let mut any_rollup = false;
        let mut before_history = true;
        for item in series {
            let class = catalog.class_of(item.id);
            let raw_floor = view.raw_floor_of(class);
            let rollup_floor = view.rollup_floor_of(class);
            if end > raw_floor {
                any_raw = true;
            } else if end > rollup_floor {
                any_rollup = true;
            }
            if probe >= view.history_start {
                before_history = false;
            }
        }
        let coverage = if any_raw {
            Coverage::Raw
        } else {
            Coverage::Uncovered
        };
        let gap = if any_raw {
            None
        } else if before_history {
            Some(Gap::BeforeHistory)
        } else if any_rollup {
            Some(Gap::RawExpired)
        } else {
            Some(Gap::Expired)
        };
        segments.push(CoverageSpan {
            span: crate::Span { start, end },
            coverage,
            gap,
        });
    }
    segments
}

pub(crate) fn make_plan(
    view: &RetentionView,
    span: crate::Span,
    series: Vec<Series>,
    catalog: &crate::series::Catalog,
    limit: usize,
    evidence: ReadEvidence,
) -> Result<QueryPlan> {
    let grid = Grid::new(span)?;
    if grid.len > limit || series.len().saturating_mul(grid.len) > limit {
        return Err(Error::Limit("query windows"));
    }

    // Raw area covers any class whose selected series can still read raw.
    let raw_floor = series
        .iter()
        .map(|item| view.raw_floor_of(catalog.class_of(item.id)))
        .min();
    let raw = raw_floor
        .filter(|floor| span.end > *floor)
        .map(|floor| crate::Span {
            start: span.start.max(floor),
            end: span.end,
        });
    if series.is_empty() {
        return Ok(QueryPlan {
            request: span,
            series,
            buckets: Vec::new(),
            raw,
            raw_candidates: Vec::new(),
            rollup_candidates: Vec::new(),
            evidence,
        });
    }
    // Rollup blocks from different classes interleave on the time axis, so
    // sort by span before the binary-search classification below.
    let mut archived: Vec<_> = view
        .active
        .iter()
        .filter(|block| block.kind == Kind::Rollup)
        .collect();
    archived.sort_unstable_by_key(|block| (block.span.start, block.id));

    // One bucket plan per (series, frame), so each series follows its own
    // class's retention layer inside the same range query.
    let mut buckets = Vec::with_capacity(series.len() * grid.len);
    for item in &series {
        let class = catalog.class_of(item.id);
        for (full, clipped) in grid.iter() {
            buckets.push(classify(
                view,
                &archived,
                class,
                full,
                clipped,
            ));
        }
    }
    let raw_candidates: Vec<_> = view
        .active
        .iter()
        .filter_map(|block| {
            (block.kind == Kind::Raw && raw.is_some_and(|area| block.span.overlaps(area)))
                .then_some(block.id)
        })
        .collect();
    let mut rollup_candidates: Vec<_> = buckets.iter().filter_map(|bucket| bucket.block).collect();
    rollup_candidates.sort_unstable();
    rollup_candidates.dedup();

    Ok(QueryPlan {
        request: span,
        series,
        buckets,
        raw,
        raw_candidates,
        rollup_candidates,
        evidence,
    })
}

#[derive(Clone, Copy)]
struct Grid {
    span: crate::Span,
    first: i64,
    len: usize,
}

impl Grid {
    fn new(span: crate::Span) -> Result<Self> {
        let first = floor(span.start, FRAME_MS);
        let last = floor(span.end - 1, FRAME_MS);
        let len = ((last - first) / FRAME_MS + 1)
            .try_into()
            .map_err(|_| Error::Limit("query windows"))?;
        Ok(Self { span, first, len })
    }

    fn iter(self) -> impl Iterator<Item = (crate::Span, crate::Span)> {
        (0..self.len).map(move |slot| {
            let start = self.first + slot as i64 * FRAME_MS;
            let full = crate::Span {
                start,
                end: start + FRAME_MS,
            };
            let clipped = self
                .span
                .intersect(full)
                .expect("grid covers every requested bucket");
            (full, clipped)
        })
    }
}

fn classify(
    view: &RetentionView,
    archive: &[&BlockRef],
    class: &str,
    full: crate::Span,
    clipped: crate::Span,
) -> PlannedBucket {
    let raw_floor = view.raw_floor_of(class);
    let rollup_floor = view.rollup_floor_of(class);
    let mut bucket = PlannedBucket {
        bucket_start: full.start,
        span: clipped,
        tier: Coverage::Raw,
        block: None,
        gap: None,
    };
    if clipped.start >= raw_floor {
        return bucket;
    }
    if clipped.start < view.history_start {
        return bucket.uncovered(Gap::BeforeHistory);
    }
    if clipped.start < rollup_floor {
        return bucket.uncovered(Gap::Expired);
    }
    if clipped != full {
        return bucket.uncovered(Gap::PartialRollup);
    }

    // Prefer a rollup block that carries this class and covers the frame.
    let insertion = archive.partition_point(|block| block.span.start <= full.start);
    let proof = insertion
        .checked_sub(1)
        .and_then(|index| archive.get(index))
        .filter(|block| block.span.covers(full))
        .filter(|block| block.classes.iter().any(|name| name == class));
    if let Some(block) = proof {
        bucket.tier = Coverage::Rollup;
        bucket.block = Some(block.id);
        bucket
    } else {
        bucket.uncovered(Gap::MissingProof)
    }
}
