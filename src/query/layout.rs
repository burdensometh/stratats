use crate::{
    blocks::{BlockId, BlockRef, Kind},
    manifest::RetentionView,
    time::floor,
    Error, Result, Series, Span, FRAME_MS,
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
    pub span: Span,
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
    pub request: Span,
    pub series: Vec<Series>,
    pub buckets: Vec<PlannedBucket>,
    pub raw: Option<Span>,
    pub raw_candidates: Vec<BlockId>,
    pub rollup_candidates: Vec<BlockId>,
    pub evidence: ReadEvidence,
}

pub(crate) fn raw_segments(view: &RetentionView, span: Span) -> Vec<CoverageSpan> {
    let segments = [
        (
            span.start,
            span.end.min(view.history_start),
            Some(Gap::BeforeHistory),
        ),
        (
            span.start.max(view.history_start),
            span.end.min(view.rollup_floor),
            Some(Gap::Expired),
        ),
        (
            span.start.max(view.rollup_floor),
            span.end.min(view.raw_floor),
            Some(Gap::RawExpired),
        ),
        (span.start.max(view.raw_floor), span.end, None),
    ];
    segments
        .into_iter()
        .filter_map(|(start, end, gap)| {
            (start < end).then_some(CoverageSpan {
                span: Span { start, end },
                coverage: if gap.is_some() {
                    Coverage::Uncovered
                } else {
                    Coverage::Raw
                },
                gap,
            })
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CoverageLayout {
    pub raw: Option<Span>,
    pub buckets: Vec<PlannedBucket>,
    pub raw_candidates: Vec<BlockId>,
    pub rollup_candidates: Vec<BlockId>,
}

pub(crate) fn coverage_layout(
    view: &RetentionView,
    span: Span,
    limit: usize,
) -> Result<CoverageLayout> {
    let grid = Grid::new(span)?;
    if grid.len > limit {
        return Err(Error::Limit("query windows"));
    }
    let raw = (span.end > view.raw_floor).then_some(Span {
        start: span.start.max(view.raw_floor),
        end: span.end,
    });
    let mut archived: Vec<_> = view
        .active
        .iter()
        .filter(|block| block.kind == Kind::Rollup)
        .collect();
    archived.sort_unstable_by_key(|block| block.span.start);

    let buckets = grid
        .iter()
        .map(|bucket| classify(view, &archived, bucket))
        .collect::<Vec<_>>();
    let raw_candidates = view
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

    Ok(CoverageLayout {
        raw,
        buckets,
        raw_candidates,
        rollup_candidates,
    })
}

pub(crate) fn make_plan(
    view: &RetentionView,
    span: Span,
    series: Vec<Series>,
    limit: usize,
    evidence: ReadEvidence,
) -> Result<QueryPlan> {
    let layout = coverage_layout(view, span, limit)?;
    if series.len().saturating_mul(layout.buckets.len()) > limit {
        return Err(Error::Limit("query windows"));
    }
    if series.is_empty() {
        return Ok(QueryPlan {
            request: span,
            series,
            buckets: Vec::new(),
            raw: layout.raw,
            raw_candidates: Vec::new(),
            rollup_candidates: Vec::new(),
            evidence,
        });
    }

    Ok(QueryPlan {
        request: span,
        series,
        buckets: layout.buckets,
        raw: layout.raw,
        raw_candidates: layout.raw_candidates,
        rollup_candidates: layout.rollup_candidates,
        evidence,
    })
}

#[derive(Clone, Copy)]
struct Grid {
    span: Span,
    first: i64,
    len: usize,
}

impl Grid {
    fn new(span: Span) -> Result<Self> {
        let first = floor(span.start, FRAME_MS);
        let last = floor(span.end - 1, FRAME_MS);
        let len = ((last - first) / FRAME_MS + 1)
            .try_into()
            .map_err(|_| Error::Limit("query windows"))?;
        Ok(Self { span, first, len })
    }

    fn iter(self) -> impl Iterator<Item = (Span, Span)> {
        (0..self.len).map(move |slot| {
            let start = self.first + slot as i64 * FRAME_MS;
            let full = Span {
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
    (full, clipped): (Span, Span),
) -> PlannedBucket {
    let mut bucket = PlannedBucket {
        bucket_start: full.start,
        span: clipped,
        tier: Coverage::Raw,
        block: None,
        gap: None,
    };
    if clipped.start >= view.raw_floor {
        return bucket;
    }
    if clipped.start < view.history_start {
        return bucket.uncovered(Gap::BeforeHistory);
    }
    if clipped.start < view.rollup_floor {
        return bucket.uncovered(Gap::Expired);
    }
    if clipped != full {
        return bucket.uncovered(Gap::PartialRollup);
    }

    let insertion = archive.partition_point(|block| block.span.start <= full.start);
    let proof = insertion
        .checked_sub(1)
        .and_then(|index| archive.get(index))
        .filter(|block| block.span.covers(full));
    if let Some(block) = proof {
        bucket.tier = Coverage::Rollup;
        bucket.block = Some(block.id);
        bucket
    } else {
        bucket.uncovered(Gap::MissingProof)
    }
}
