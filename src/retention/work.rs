use crate::{
    blocks::{BlockId, Bucket, Kind},
    config::DEFAULT_CLASS,
    query::ReadEvidence,
    Error, Result, Span, Stamp, TILE_MS,
};

use super::{compute_rollup, ClassDecision, Decision, MaintenancePlan};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TilePlan {
    /// Retention class this tile work belongs to.
    pub class: String,
    pub time: Span,
    pub keep_rollup: bool,
    pub raw_candidates: Vec<BlockId>,
    pub last_head_write: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceWork {
    /// Union of every class's retiring interval, default class first.
    pub retiring: Option<Span>,
    /// Retained rollup interval for the default class (v1 compatibility).
    pub retained_cover: Option<Span>,
    pub candidates: Vec<BlockId>,
    pub tiles: Vec<TilePlan>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TileProof {
    pub class: String,
    pub time: Span,
    pub keep_rollup: bool,
    pub raw_winners: usize,
    pub bucket_rows: usize,
    pub latest: Option<Stamp>,
}

impl TileProof {
    pub(crate) fn empty(plan: &TilePlan) -> Self {
        Self {
            class: plan.class.clone(),
            time: plan.time,
            keep_rollup: plan.keep_rollup,
            raw_winners: 0,
            bucket_rows: 0,
            latest: None,
        }
    }
}

pub(crate) struct PreparedClassRollup {
    pub class: String,
    #[allow(dead_code)]
    pub retiring: Span,
    #[allow(dead_code)]
    pub rows: Vec<Bucket>,
    pub tiles: Vec<TileProof>,
    pub reads: ReadEvidence,
    /// Raw block candidates that carried this class's retiring data.
    pub candidates: Vec<BlockId>,
    /// Output span covering the full retiring interval, even when empty.
    #[allow(dead_code)]
    pub output_span: Span,
}

pub struct PreparedMaintenance {
    pub(crate) plan: MaintenancePlan,
    pub(crate) result: Option<PreparedRollup>,
    pub(crate) class_results: Vec<PreparedClassRollup>,
}

pub(crate) struct PreparedRollup {
    pub tiles: Vec<TileProof>,
    pub reads: ReadEvidence,
}

impl PreparedMaintenance {
    pub fn decision(&self) -> &Decision {
        self.plan.decision()
    }

    pub fn tiles(&self) -> &[TileProof] {
        if let Some(result) = &self.result {
            &result.tiles
        } else {
            &[]
        }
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
        let mut candidates = Vec::new();
        for class in &self.class_decisions {
            let Some(span) = class.retiring() else {
                continue;
            };
            let active: Vec<_> = self
                .snapshot
                .view
                .state
                .active
                .iter()
                .filter(|block| {
                    block.kind == Kind::Raw
                        && block.classes.iter().any(|name| name == &class.class)
                        && block.span.overlaps(span)
                })
                .collect();
            candidates.extend(active.iter().map(|block| block.id));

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
                    class: class.class.clone(),
                    time,
                    keep_rollup: class.keeps_rollup().is_some_and(|keep| keep.covers(time)),
                    raw_candidates,
                    last_head_write,
                });
                start = time.end;
            }
        }
        candidates.sort_unstable();
        candidates.dedup();
        work.candidates = candidates;
        work
    }

    pub fn prepare(self) -> Result<PreparedMaintenance> {
        let mut class_results = Vec::new();
        for class in self.class_decisions.iter() {
            if class.retiring().is_some() {
                class_results.push(compute_rollup(&self, class)?);
            }
        }
        // The legacy aggregate result mirrors the default class so existing
        // single-class call paths keep their exact behaviour.
        let result = if self.retiring().is_some() {
            let default = class_results
                .iter()
                .find(|item| item.class == DEFAULT_CLASS)
                .expect("default class rollup is prepared whenever raw retires");
            Some(PreparedRollup {
                tiles: default.tiles.clone(),
                reads: default.reads.clone(),
            })
        } else {
            None
        };
        Ok(PreparedMaintenance {
            plan: self,
            result,
            class_results,
        })
    }
}

impl PreparedClassRollup {
    pub(crate) fn empty(
        plan: &MaintenancePlan,
        class: &ClassDecision,
        work: &MaintenanceWork,
    ) -> Self {
        let retiring = class.retiring().expect("empty rollup needs a retiring span");
        let tiles = work
            .tiles
            .iter()
            .filter(|tile| tile.class == class.class)
            .map(TileProof::empty)
            .collect();
        Self {
            class: class.class.clone(),
            retiring,
            rows: Vec::new(),
            tiles,
            reads: ReadEvidence {
                view_gen: plan.decision.view_gen,
                visible_sequence: plan.decision.source_sequence,
                ..ReadEvidence::default()
            },
            candidates: Vec::new(),
            output_span: retiring,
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
