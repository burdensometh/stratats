use crate::{
    blocks::{BlockId, Bucket, Kind},
    query::ReadEvidence,
    Error, Result, Span, Stamp, TILE_MS,
};

use super::{compute_rollup, Decision, MaintenancePlan};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TilePlan {
    pub time: Span,
    pub keep_rollup: bool,
    pub raw_candidates: Vec<BlockId>,
    pub last_head_write: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceWork {
    pub retiring: Option<Span>,
    pub retained_cover: Option<Span>,
    pub candidates: Vec<BlockId>,
    pub tiles: Vec<TilePlan>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TileProof {
    pub time: Span,
    pub keep_rollup: bool,
    pub raw_winners: usize,
    pub bucket_rows: usize,
    pub latest: Option<Stamp>,
}

impl TileProof {
    pub(crate) fn empty(plan: &TilePlan) -> Self {
        Self {
            time: plan.time,
            keep_rollup: plan.keep_rollup,
            raw_winners: 0,
            bucket_rows: 0,
            latest: None,
        }
    }
}

pub struct PreparedMaintenance {
    pub(crate) plan: MaintenancePlan,
    pub(crate) result: Option<PreparedRollup>,
}

pub(crate) struct PreparedRollup {
    pub rows: Vec<Bucket>,
    pub tiles: Vec<TileProof>,
    pub reads: ReadEvidence,
}

impl PreparedMaintenance {
    pub fn decision(&self) -> &Decision {
        self.plan.decision()
    }

    pub fn tiles(&self) -> &[TileProof] {
        self.result.as_ref().map_or(&[], |result| &result.tiles)
    }

    pub fn reads(&self) -> Option<&ReadEvidence> {
        self.result.as_ref().map(|item| &item.reads)
    }
}

impl MaintenancePlan {
    pub fn work(&self) -> MaintenanceWork {
        let mut work = MaintenanceWork {
            retiring: self.retiring(),
            retained_cover: self.keeps_rollup(),
            candidates: Vec::new(),
            tiles: Vec::new(),
        };
        let Some(span) = work.retiring else {
            return work;
        };
        let active: Vec<_> = self
            .snapshot
            .view
            .state
            .active
            .iter()
            .filter(|block| block.kind == Kind::Raw && block.span.overlaps(span))
            .collect();
        work.candidates.extend(active.iter().map(|block| block.id));

        let mut start = span.start;
        while start < span.end {
            let time = Span {
                start,
                end: start + TILE_MS,
            };
            let raw_candidates = active
                .iter()
                .filter(|block| time.overlaps(block.span))
                .map(|block| block.id)
                .collect();
            let last_head_write = self.snapshot.head.last_touch(time);
            work.tiles.push(TilePlan {
                time,
                keep_rollup: work.retained_cover.is_some_and(|keep| keep.covers(time)),
                raw_candidates,
                last_head_write,
            });
            start = time.end;
        }
        work
    }

    pub fn prepare(self) -> Result<PreparedMaintenance> {
        let result = if let Some(span) = self.retiring() {
            let work = self.work();
            let prepared = compute_rollup(&self, span, &work)?;
            Some(prepared)
        } else {
            None
        };
        Ok(PreparedMaintenance { plan: self, result })
    }
}

impl PreparedRollup {
    pub(crate) fn empty(plan: &MaintenancePlan, work: &MaintenanceWork) -> Self {
        Self {
            rows: Vec::new(),
            tiles: work.tiles.iter().map(TileProof::empty).collect(),
            reads: ReadEvidence {
                view_gen: plan.decision.view_gen,
                visible_sequence: plan.decision.source_sequence,
                ..ReadEvidence::default()
            },
        }
    }

    pub(crate) fn sample(&mut self, start: i64, time: i64, stamp: Stamp) -> Result<()> {
        let tile = self.tile(start, time)?;
        tile.raw_winners += 1;
        tile.latest = Some(tile.latest.map_or(stamp, |other| other.max(stamp)));
        Ok(())
    }

    pub(crate) fn produced(&mut self, start: i64, time: i64) -> Result<()> {
        self.tile(start, time)?.bucket_rows += 1;
        Ok(())
    }

    fn tile(&mut self, offset: i64, time: i64) -> Result<&mut TileProof> {
        if time < offset {
            return Err(Error::Invalid(
                "prepared rollup record precedes the retiring range".to_owned(),
            ));
        }
        let index: usize = ((time - offset) / TILE_MS)
            .try_into()
            .map_err(|_| Error::Limit("tile index"))?;
        let tile = self.tiles.get_mut(index).ok_or_else(|| {
            Error::Invalid("prepared rollup record exceeds the retiring range".to_owned())
        })?;
        if !tile.time.contains(time) {
            return Err(Error::Invalid(
                "prepared rollup record spans the wrong tile".to_owned(),
            ));
        }
        Ok(tile)
    }
}
