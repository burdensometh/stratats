use crate::{
    blocks::BlockId,
    config::DEFAULT_CLASS,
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

/// Retention movement for one named class during a single maintenance tick.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassDecision {
    pub class: String,
    pub raw_before: i64,
    pub raw_after: i64,
    pub rollup_before: i64,
    pub rollup_after: i64,
    pub target_raw: i64,
}

impl ClassDecision {
    pub(crate) fn retiring(&self) -> Option<Span> {
        (self.raw_after > self.raw_before).then_some(Span {
            start: self.raw_before,
            end: self.raw_after,
        })
    }

    pub(crate) fn keeps_rollup(&self) -> Option<Span> {
        let retiring = self.retiring()?;
        retiring.intersect(Span {
            start: self.rollup_after,
            end: retiring.end,
        })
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
    pub(crate) class_decisions: Vec<ClassDecision>,
}

impl MaintenancePlan {
    pub fn decision(&self) -> &Decision {
        &self.decision
    }

    /// Per-class movements planned by this tick, default class first.
    pub fn class_decisions(&self) -> &[ClassDecision] {
        &self.class_decisions
    }

    #[allow(dead_code)]
    pub(crate) fn for_class(&self, class: &str) -> Option<&ClassDecision> {
        self.class_decisions
            .iter()
            .find(|item| item.class == class)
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
    pub class_decisions: Vec<ClassDecision>,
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
    let max_tiles = snapshot.view.config.max_tiles;
    let mut class_decisions = Vec::with_capacity(view.classes.len());
    let mut moved = false;
    let mut any_work_limited = false;
    let mut any_clock_limited = false;

    for frontier in &view.classes {
        let policy = snapshot
            .view
            .config
            .policy_of(&frontier.class)
            .expect("frontier class has a configured policy");
        let raw_target = retention_floor(now, policy.raw_ttl_ms);
        let rollup_target = retention_floor(now, policy.rollup_ttl_ms);
        // Each class is bounded by the same per-invocation tile budget, so a
        // fast class can never starve a slow class's progress.
        let raw_after = advance_bounded(frontier.raw_floor, raw_target, max_tiles);
        let rollup_after = rollup_target.min(raw_after).max(frontier.rollup_floor);
        if raw_after > frontier.raw_floor || rollup_after > frontier.rollup_floor {
            moved = true;
        }
        if raw_after < raw_target {
            any_work_limited = true;
        }
        if raw_target < frontier.raw_floor
            && rollup_after == frontier.rollup_floor
            && raw_after == frontier.raw_floor
        {
            any_clock_limited = true;
        }
        class_decisions.push(ClassDecision {
            class: frontier.class.clone(),
            raw_before: frontier.raw_floor,
            raw_after,
            rollup_before: frontier.rollup_floor,
            rollup_after,
            target_raw: raw_target,
        });
    }

    let default = class_decisions
        .iter()
        .find(|item| item.class == DEFAULT_CLASS)
        .expect("every view carries the default class");
    let stop = if !moved {
        if any_clock_limited {
            Stop::ClockBeforeFrontier
        } else {
            Stop::NoEligibleTile
        }
    } else if any_work_limited {
        Stop::WorkLimit
    } else {
        Stop::ReachedTarget
    };
    let decision = Decision {
        view_gen: view.generation,
        now_ms: now,
        raw_before: default.raw_before,
        raw_after: default.raw_after,
        rollup_before: default.rollup_before,
        rollup_after: default.rollup_after,
        target_raw: default.target_raw,
        source_sequence: snapshot.sequence,
        stop,
    };
    MaintenancePlan {
        snapshot,
        decision,
        class_decisions,
    }
}

impl MaintenanceReceipt {
    pub(crate) fn base(decision: Decision, class_decisions: Vec<ClassDecision>) -> Self {
        let covered_tiles = class_decisions
            .iter()
            .map(|item| ((item.raw_after - item.raw_before) / TILE_MS) as u64)
            .sum();
        Self {
            final_gen: decision.view_gen,
            decision,
            class_decisions,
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
