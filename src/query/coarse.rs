use std::collections::{BTreeMap, BTreeSet};

use crate::{
    blocks::{BlockId, BlockRef, Kind, Statistics},
    engine::Snapshot,
    time::floor,
    Error, Result, Series, SeriesId, Span, FRAME_MS,
};

use super::{
    executor::{load_archive, selected},
    merge_raw, Coverage, Gap, QueryOptions, ReadEvidence,
};

/// Retained 10-second statistics may be merged into a 120-second window.
pub const COARSE_120S: i64 = 120_000;
/// Retained 10-second statistics may be merged into a 300-second window.
pub const COARSE_300S: i64 = 300_000;
/// The coarse window widths accepted by [`validate_width`].
pub const COARSE_WIDTHS: [i64; 2] = [COARSE_120S, COARSE_300S];

/// The UTC-aligned coarse windows may only be 120 or 300 seconds wide.
///
/// Widths may be given in milliseconds (`120_000`, `300_000`) or in whole
/// seconds (`120`, `300`); [`normalize_width`] canonicalizes them to
/// milliseconds.
pub fn validate_width(width: i64) -> Result<()> {
    normalize_width(width).map(|_| ())
}

/// Canonicalize an accepted coarse width to milliseconds.
pub fn normalize_width(width: i64) -> Result<i64> {
    match width {
        COARSE_120S | COARSE_300S => Ok(width),
        120 => Ok(COARSE_120S),
        300 => Ok(COARSE_300S),
        _ => Err(Error::Invalid(
            "coarse window width must be 120 or 300 seconds (120000 or 300000 milliseconds)"
                .to_owned(),
        )),
    }
}

/// One 10-second contribution to a coarse window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoarsePart {
    /// The requested portion of the underlying 10-second bucket.
    pub span: Span,
    /// Whether this contribution comes from raw rows or retained statistics.
    pub coverage: Coverage,
    /// Set when the contribution cannot be established.
    pub gap: Option<Gap>,
    /// Retained rollup block proving a [`Coverage::Rollup`] contribution.
    pub block: Option<BlockId>,
}

/// Exact statistics for one series over one UTC-aligned coarse window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoarseWindow {
    pub series: SeriesId,
    /// UTC-aligned start of the coarse grid cell.
    pub bucket_start: i64,
    /// Width of the coarse grid cell in milliseconds.
    pub width: i64,
    /// The requested portion of the coarse grid cell.
    pub span: Span,
    /// Raw, rollup, mixed, or uncovered when any required part is missing.
    pub coverage: Coverage,
    /// True only when every requested part has a proven contribution.
    pub complete: bool,
    /// Exact count, sum and extrema, or `None` when the window is incomplete.
    pub stats: Option<Statistics>,
    /// Per 10-second composition in time order.
    pub parts: Vec<CoarsePart>,
    /// Retained rollup blocks that contributed statistics.
    pub blocks: Vec<BlockId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoarseResult {
    pub series: Vec<Series>,
    pub windows: Vec<CoarseWindow>,
    pub evidence: ReadEvidence,
}

/// Metadata-only description of a coarse window query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedCoarseWindow {
    pub series: SeriesId,
    pub bucket_start: i64,
    pub width: i64,
    pub span: Span,
    pub parts: Vec<CoarsePart>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoarsePlan {
    pub request: Span,
    pub width: i64,
    pub series: Vec<Series>,
    pub windows: Vec<PlannedCoarseWindow>,
    pub raw: Option<Span>,
    pub raw_candidates: Vec<BlockId>,
    pub rollup_candidates: Vec<BlockId>,
    pub evidence: ReadEvidence,
}

pub(crate) fn explain(
    snapshot: &Snapshot,
    span: Span,
    width: i64,
    options: &QueryOptions,
) -> Result<CoarsePlan> {
    span.validate()?;
    options.validate()?;
    let width = normalize_width(width)?;
    let limit = snapshot.view.config.max_result;
    let grid = CoarseGrid::new(span, width, limit)?;
    let (series, _, evidence) = selected(snapshot, options);
    if grid.len > limit || series.len().saturating_mul(grid.len) > limit {
        return Err(Error::Limit("query windows"));
    }
    let view = &snapshot.view.state;
    let raw = (span.end > view.raw_floor).then_some(Span {
        start: span.start.max(view.raw_floor),
        end: span.end,
    });
    let raw_candidates = view
        .active
        .iter()
        .filter_map(|block| {
            (block.kind == Kind::Raw && raw.is_some_and(|area| block.span.overlaps(area)))
                .then_some(block.id)
        })
        .collect();
    if series.is_empty() {
        return Ok(CoarsePlan {
            request: span,
            width,
            series,
            windows: Vec::new(),
            raw,
            raw_candidates,
            rollup_candidates: Vec::new(),
            evidence,
        });
    }

    let mut archived: Vec<&BlockRef> = view
        .active
        .iter()
        .filter(|block| block.kind == Kind::Rollup)
        .collect();
    archived.sort_unstable_by_key(|block| block.span.start);

    let mut windows = Vec::with_capacity(series.len() * grid.len);
    let mut rollup_candidates = Vec::new();
    for entry in &series {
        for (full, clipped) in grid.iter() {
            let parts = compose(view, &archived, full, clipped);
            rollup_candidates.extend(parts.iter().filter_map(|part| part.block));
            windows.push(PlannedCoarseWindow {
                series: entry.id,
                bucket_start: full.start,
                width,
                span: clipped,
                parts,
            });
        }
    }
    rollup_candidates.sort_unstable();
    rollup_candidates.dedup();

    Ok(CoarsePlan {
        request: span,
        width,
        series,
        windows,
        raw,
        raw_candidates,
        rollup_candidates,
        evidence,
    })
}

pub(crate) fn coarse(
    snapshot: &Snapshot,
    span: Span,
    width: i64,
    options: &QueryOptions,
) -> Result<CoarseResult> {
    let plan = explain(snapshot, span, width, options)?;
    let CoarsePlan {
        request,
        series,
        windows: planned,
        raw,
        rollup_candidates,
        mut evidence,
        ..
    } = plan;
    if series.is_empty() {
        return Ok(CoarseResult {
            series,
            windows: Vec::new(),
            evidence,
        });
    }
    let ids: BTreeSet<_> = series.iter().map(|item| item.id).collect();

    // Raw rows are only ever read at or above the raw frontier, so a residual
    // raw block can never contribute below the publication frontier.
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
    let mut archive = load_archive(snapshot, request, &ids, &rollup_candidates, &mut evidence)?;

    let mut windows = Vec::with_capacity(planned.len());
    for item in planned {
        let mut stats = Statistics::default();
        let mut complete = true;
        let mut saw_raw = false;
        let mut saw_rollup = false;
        for part in &item.parts {
            let key = (item.series, floor(part.span.start, FRAME_MS));
            match part.coverage {
                Coverage::Raw => {
                    saw_raw = true;
                    let sub = recent.remove(&key).unwrap_or_default();
                    stats.merge(sub)?;
                }
                Coverage::Rollup => {
                    saw_rollup = true;
                    // A covered bucket with no retained row is a proven empty
                    // bucket and contributes a zero count, not a gap.
                    let sub = archive.remove(&key).unwrap_or_default();
                    stats.merge(sub)?;
                }
                Coverage::Uncovered => complete = false,
                Coverage::Mixed => {
                    return Err(Error::corrupt(
                        "coarse query",
                        0,
                        "single 10-second part cannot mix tiers",
                    ))
                }
            }
        }
        let mut blocks: Vec<BlockId> = item.parts.iter().filter_map(|part| part.block).collect();
        blocks.sort_unstable();
        blocks.dedup();
        let coverage = if !complete {
            Coverage::Uncovered
        } else if saw_raw && saw_rollup {
            Coverage::Mixed
        } else if saw_rollup {
            Coverage::Rollup
        } else {
            Coverage::Raw
        };
        windows.push(CoarseWindow {
            series: item.series,
            bucket_start: item.bucket_start,
            width: item.width,
            span: item.span,
            coverage,
            complete,
            stats: complete.then_some(stats),
            parts: item.parts,
            blocks,
        });
    }

    Ok(CoarseResult {
        series,
        windows,
        evidence,
    })
}

#[derive(Clone, Copy)]
struct CoarseGrid {
    request: Span,
    width: i64,
    first: i64,
    len: usize,
}

impl CoarseGrid {
    fn new(request: Span, width: i64, limit: usize) -> Result<Self> {
        let first = floor(request.start, width);
        let last = floor(request.end - 1, width);
        let len: usize = ((last - first) / width + 1)
            .try_into()
            .map_err(|_| Error::Limit("query windows"))?;
        if len > limit {
            return Err(Error::Limit("query windows"));
        }
        Ok(Self {
            request,
            width,
            first,
            len,
        })
    }

    fn iter(self) -> impl Iterator<Item = (Span, Span)> {
        (0..self.len).map(move |slot| {
            let start = self.first + slot as i64 * self.width;
            let full = Span {
                start,
                end: start + self.width,
            };
            let clipped = self
                .request
                .intersect(full)
                .expect("coarse grid covers every requested window");
            (full, clipped)
        })
    }
}

/// Split one coarse grid cell into its 10-second contributions.
fn compose(
    view: &crate::manifest::RetentionView,
    archive: &[&BlockRef],
    full: Span,
    clipped: Span,
) -> Vec<CoarsePart> {
    let mut parts = Vec::with_capacity((full.end - full.start).div_euclid(FRAME_MS) as usize);
    let mut start = full.start;
    while start < full.end {
        let sub = Span {
            start,
            end: start + FRAME_MS,
        };
        if let Some(visible) = sub.intersect(clipped) {
            parts.push(classify(view, archive, sub, visible));
        }
        start = sub.end;
    }
    parts
}

fn classify(
    view: &crate::manifest::RetentionView,
    archive: &[&BlockRef],
    full: Span,
    clipped: Span,
) -> CoarsePart {
    let part = |coverage, gap, block| CoarsePart {
        span: clipped,
        coverage,
        gap,
        block,
    };
    if full.start >= view.raw_floor {
        return part(Coverage::Raw, None, None);
    }
    if full.start < view.history_start {
        return part(Coverage::Uncovered, Some(Gap::BeforeHistory), None);
    }
    if full.start < view.rollup_floor {
        return part(Coverage::Uncovered, Some(Gap::Expired), None);
    }
    // Retained statistics describe a whole 10-second bucket. A request that
    // clips the bucket cannot use them without inventing contributions.
    if clipped != full {
        return part(Coverage::Uncovered, Some(Gap::PartialRollup), None);
    }
    let insertion = archive.partition_point(|block| block.span.start <= full.start);
    match insertion
        .checked_sub(1)
        .and_then(|index| archive.get(index))
        .filter(|block| block.span.covers(full))
    {
        Some(block) => part(Coverage::Rollup, None, Some(block.id)),
        None => part(Coverage::Uncovered, Some(Gap::MissingProof), None),
    }
}
