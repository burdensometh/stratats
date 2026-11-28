use std::collections::{BTreeMap, BTreeSet};

use crate::{
    blocks::{Kind, Statistics},
    engine::Snapshot,
    time::floor,
    Error, Result, Series, SeriesId, Span, FRAME_MS,
};

use super::{merge_raw, Coverage, QueryPlan, ReadEvidence, Window};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Paging {
    pub page_size: usize,
    pub ttl_ms: i64,
}

impl Paging {
    pub fn new(page_size: usize, ttl_ms: i64) -> Self {
        Self { page_size, ttl_ms }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.page_size == 0 {
            return Err(Error::Invalid("page size must be positive".to_owned()));
        }
        if self.ttl_ms <= 0 {
            return Err(Error::Invalid("page token TTL must be positive".to_owned()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageToken {
    pub session: u64,
    pub page: u64,
    pub view_gen: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WindowPage {
    pub token: PageToken,
    pub next: Option<PageToken>,
    pub series: Vec<Series>,
    pub windows: Vec<Window>,
    pub evidence: ReadEvidence,
}

pub(crate) struct PageSession {
    id: u64,
    pub(crate) snapshot: Snapshot,
    plan: QueryPlan,
    page_size: usize,
    pub(crate) pages: u64,
    pub(crate) expires_at: i64,
}

impl PageSession {
    pub(crate) fn new(
        id: u64,
        snapshot: Snapshot,
        plan: QueryPlan,
        page_size: usize,
        expires_at: i64,
    ) -> Self {
        let total = plan.series.len().saturating_mul(plan.buckets.len());
        let pages = total.max(1).div_ceil(page_size) as u64;
        Self {
            id,
            snapshot,
            plan,
            page_size,
            pages,
            expires_at,
        }
    }

    // A page recomputes only its own slice of the pinned plan, so replaying a
    // token and concatenating every page both agree with the one fixed
    // whole-query result the session was opened against.
    pub(crate) fn page(&self, index: u64) -> Result<WindowPage> {
        debug_assert!(index < self.pages);
        let plan = &self.plan;
        let token = PageToken {
            session: self.id,
            page: index,
            view_gen: plan.evidence.view_gen,
        };
        let mut evidence = plan.evidence.clone();
        let grid = plan.buckets.len();
        let total = plan.series.len() * grid;
        if total == 0 {
            return Ok(WindowPage {
                token,
                next: None,
                series: Vec::new(),
                windows: Vec::new(),
                evidence,
            });
        }
        let start = index as usize * self.page_size;
        let end = (start + self.page_size).min(total);
        let first_series = start / grid;
        let last_series = (end - 1) / grid;
        let page_series = &plan.series[first_series..=last_series];
        let ids: BTreeSet<SeriesId> = page_series.iter().map(|item| item.id).collect();
        let slots: Vec<usize> = if first_series == last_series {
            (start % grid..=(end - 1) % grid).collect()
        } else {
            (0..grid).collect()
        };

        let mut recent: BTreeMap<(SeriesId, i64), Statistics> = BTreeMap::new();
        let raw: Vec<usize> = slots
            .iter()
            .copied()
            .filter(|&slot| plan.buckets[slot].tier == Coverage::Raw)
            .collect();
        if let (Some(&lo), Some(&hi)) = (raw.first(), raw.last()) {
            let area = Span {
                start: plan.buckets[lo].span.start,
                end: plan.buckets[hi].span.end,
            };
            let rows = merge_raw(
                &self.snapshot.files,
                &self.snapshot.head,
                &self.snapshot.view.state,
                area,
                Some(&ids),
                None,
                &mut evidence,
            )?;
            for sample in rows.into_values() {
                let bucket = floor(sample.time, FRAME_MS);
                recent
                    .entry((sample.series, bucket))
                    .or_default()
                    .add(sample.value)?;
            }
        }

        let view = &self.snapshot.view.state;
        let mut archive: BTreeMap<(SeriesId, i64), Statistics> = BTreeMap::new();
        let mut candidates = BTreeSet::new();
        let mut starts = BTreeSet::new();
        for &slot in &slots {
            starts.insert(plan.buckets[slot].bucket_start);
            if let Some(block) = plan.buckets[slot].block {
                candidates.insert(block);
            }
        }
        for block in view
            .active
            .iter()
            .filter(|block| block.kind == Kind::Rollup && candidates.contains(&block.id))
        {
            evidence.blocks.push(block.id);
            evidence.pages += block.pages;
            evidence.bytes += block.bytes;
            for bucket in self.snapshot.files.read_rollup(block)? {
                if starts.contains(&bucket.start)
                    && ids.contains(&bucket.series)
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

        let mut windows = Vec::with_capacity(end - start);
        for slot in start..end {
            let series = plan.series[slot / grid].id;
            let planned = &plan.buckets[slot % grid];
            let key = (series, planned.bucket_start);
            let stats = match planned.tier {
                Coverage::Raw => Some(recent.remove(&key).unwrap_or_default()),
                Coverage::Rollup => Some(archive.remove(&key).unwrap_or_default()),
                Coverage::Uncovered => None,
            };
            windows.push(Window {
                series,
                bucket_start: planned.bucket_start,
                span: planned.span,
                coverage: planned.tier,
                stats,
                rollup_block: planned.block,
                gap: planned.gap,
            });
        }
        let next = (end < total).then_some(PageToken {
            page: index + 1,
            ..token
        });
        Ok(WindowPage {
            token,
            next,
            series: page_series.to_vec(),
            windows,
            evidence,
        })
    }
}
