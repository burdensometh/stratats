use crate::{
    blocks::BlockId,
    engine::Snapshot,
    time::{advance_bounded, retention_floor},
    Span, TILE_MS,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    NoEligibleTile,
    ClockBeforeFrontier,
    WorkLimit,
    ReachedTarget,
}

impl Stop {
    pub fn name(self) -> &'static str {
        match self {
            Self::NoEligibleTile => "no_eligible_tile",
            Self::ClockBeforeFrontier => "clock_before_frontier",
            Self::WorkLimit => "work_limit",
            Self::ReachedTarget => "reached_target",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    pub view_gen: u64,
    pub now_ms: i64,
    pub raw_before: i64,
    pub raw_after: i64,
    pub rollup_before: i64,
    pub rollup_after: i64,
    pub target_raw: i64,
    pub source_sequence: u64,
    pub stop: Stop,
}

pub struct MaintenancePlan {
    pub(crate) snapshot: Snapshot,
    pub(crate) decision: Decision,
}

impl MaintenancePlan {
    pub fn decision(&self) -> &Decision {
        &self.decision
    }

    pub(crate) fn retiring(&self) -> Option<Span> {
        (self.decision.raw_after > self.decision.raw_before).then_some(Span {
            start: self.decision.raw_before,
            end: self.decision.raw_after,
        })
    }

    pub(crate) fn keeps_rollup(&self) -> Option<Span> {
        let retiring = self.retiring()?;
        retiring.intersect(Span {
            start: self.decision.rollup_after,
            end: retiring.end,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceReceipt {
    pub decision: Decision,
    pub final_gen: u64,
    pub covered_tiles: u64,
    pub buckets: usize,
    pub source_blocks: Vec<BlockId>,
    pub output_block: Option<BlockId>,
    pub retired_blocks: Vec<BlockId>,
    pub pages: usize,
    pub bytes: u64,
    pub tiles: Vec<super::TileProof>,
}

pub(crate) fn plan_tick(snapshot: Snapshot, now: i64) -> MaintenancePlan {
    let view = &snapshot.view.state;
    let policy = snapshot.view.config.policy;
    let raw_target = retention_floor(now, policy.raw_ttl_ms);
    let rollup_target = retention_floor(now, policy.rollup_ttl_ms);
    let raw_after = advance_bounded(view.raw_floor, raw_target, snapshot.view.config.max_tiles);
    let rollup_after = rollup_target.min(raw_after).max(view.rollup_floor);
    let stop = if raw_target < view.raw_floor && rollup_after == view.rollup_floor {
        Stop::ClockBeforeFrontier
    } else if raw_after == view.raw_floor && rollup_after == view.rollup_floor {
        Stop::NoEligibleTile
    } else if raw_after < raw_target {
        Stop::WorkLimit
    } else {
        Stop::ReachedTarget
    };
    let decision = Decision {
        view_gen: view.generation,
        now_ms: now,
        raw_before: view.raw_floor,
        raw_after,
        rollup_before: view.rollup_floor,
        rollup_after,
        target_raw: raw_target,
        source_sequence: snapshot.sequence,
        stop,
    };
    MaintenancePlan { snapshot, decision }
}

impl MaintenanceReceipt {
    pub(crate) fn base(decision: Decision) -> Self {
        let covered_tiles = ((decision.raw_after - decision.raw_before) / TILE_MS) as u64;
        Self {
            final_gen: decision.view_gen,
            decision,
            covered_tiles,
            buckets: 0,
            source_blocks: Vec::new(),
            output_block: None,
            retired_blocks: Vec::new(),
            pages: 0,
            bytes: 0,
            tiles: Vec::new(),
        }
    }
}
