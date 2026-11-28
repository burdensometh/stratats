use crate::{
    blocks::{BlockId, Kind},
    manifest::View,
    wire::{Decode, Encode},
    Error, Result, TILE_MS,
};

use super::{plan::ClassDecision, Decision, MaintenanceReceipt, Stop};

const MAX_BLOCKS: usize = 1_000_000;
const MAX_CLASSES: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableMaintenance {
    /// Legacy aggregate decision. For v2 receipts it summarizes the default
    /// class and remains populated so v1-facing tooling keeps working.
    pub decision: Decision,
    /// Per-class decisions; present only on v2 receipts.
    pub class_decisions: Vec<ClassDecision>,
    pub generation: u64,
    pub covered_tiles: u64,
    pub bucket_rows: usize,
    pub source_blocks: Vec<BlockId>,
    pub output_block: Option<BlockId>,
    pub retired_blocks: Vec<BlockId>,
}

impl DurableMaintenance {
    pub(crate) fn new(receipt: &MaintenanceReceipt, generation: u64) -> Self {
        Self {
            decision: receipt.decision.clone(),
            class_decisions: receipt.class_decisions.clone(),
            generation,
            covered_tiles: receipt.covered_tiles,
            bucket_rows: receipt.buckets,
            source_blocks: receipt.source_blocks.clone(),
            output_block: receipt.output_block,
            retired_blocks: receipt.retired_blocks.clone(),
        }
    }

    pub(crate) fn encode_v1(&self, out: &mut Encode) -> Result<()> {
        encode_decision(out, &self.decision)?;
        out.u64(self.generation);
        out.u64(self.covered_tiles);
        out.count(self.bucket_rows)?;
        ids(out, &self.source_blocks)?;
        out.u64(self.output_block.unwrap_or(0));
        ids(out, &self.retired_blocks)
    }

    pub(crate) fn encode_v2(&self, out: &mut Encode) -> Result<()> {
        encode_decision(out, &self.decision)?;
        out.count(self.class_decisions.len())?;
        for item in &self.class_decisions {
            out.str(&item.class)?;
            out.i64(item.raw_before);
            out.i64(item.raw_after);
            out.i64(item.rollup_before);
            out.i64(item.rollup_after);
            out.i64(item.target_raw);
        }
        out.u64(self.generation);
        out.u64(self.covered_tiles);
        out.count(self.bucket_rows)?;
        ids(out, &self.source_blocks)?;
        out.u64(self.output_block.unwrap_or(0));
        ids(out, &self.retired_blocks)
    }

    pub(crate) fn decode_v1(input: &mut Decode<'_>) -> Result<Self> {
        let decision = decode_decision(input)?;
        let record = Self::decode_tail(input, decision, Vec::new())?;
        record
            .validate_v1()
            .map_err(|err| input.bad(err.to_string()))?;
        Ok(record)
    }

    pub(crate) fn decode_v2(input: &mut Decode<'_>) -> Result<Self> {
        let decision = decode_decision(input)?;
        let mut class_decisions = Vec::new();
        for _ in 0..input.count(MAX_CLASSES)? {
            let class = input.str(64)?;
            let item = ClassDecision {
                class,
                raw_before: input.i64()?,
                raw_after: input.i64()?,
                rollup_before: input.i64()?,
                rollup_after: input.i64()?,
                target_raw: input.i64()?,
            };
            class_decisions.push(item);
        }
        let record = Self::decode_tail(input, decision, class_decisions)?;
        record
            .validate_v2()
            .map_err(|err| input.bad(err.to_string()))?;
        Ok(record)
    }

    fn decode_tail(
        input: &mut Decode<'_>,
        decision: Decision,
        class_decisions: Vec<ClassDecision>,
    ) -> Result<Self> {
        let generation = input.u64()?;
        let covered_tiles = input.u64()?;
        let bucket_rows = input.count(10_000_000)?;
        let source_blocks = read_ids(input)?;
        let output = input.u64()?;
        let retired_blocks = read_ids(input)?;
        Ok(Self {
            decision,
            class_decisions,
            generation,
            covered_tiles,
            bucket_rows,
            source_blocks,
            output_block: (output > 0).then_some(output),
            retired_blocks,
        })
    }

    pub(crate) fn validate(&self, view: &View) -> Result<()> {
        if self.class_decisions.is_empty() || view.format == 1 {
            self.validate_v1()?;
        }
        if !self.class_decisions.is_empty() {
            self.validate_v2()?;
            self.validate_against_view(view)?;
        }
        Ok(())
    }

    fn validate_v1(&self) -> Result<()> {
        let d = &self.decision;
        let tiles = i128::from(d.raw_after) - i128::from(d.raw_before);
        if tiles < 0
            || tiles % i128::from(TILE_MS) != 0
            || i128::from(self.covered_tiles) != tiles / i128::from(TILE_MS)
            || d.rollup_before > d.raw_before
            || d.rollup_after > d.raw_after
            || d.rollup_after < d.rollup_before
            || d.view_gen.checked_add(1) != Some(self.generation)
            || self.covered_tiles == 0 && self.output_block.is_some()
            || self.output_block.is_none() && self.bucket_rows != 0
            || (d.raw_after == d.raw_before && d.rollup_after == d.rollup_before)
        {
            return Err(Error::Invalid(
                "invalid maintenance receipt boundaries".to_owned(),
            ));
        }
        if [d.raw_before, d.raw_after, d.rollup_before, d.rollup_after]
            .iter()
            .any(|bound| bound.rem_euclid(TILE_MS) != 0)
        {
            return Err(Error::Invalid(
                "maintenance receipt boundaries must align to a tile".to_owned(),
            ));
        }
        Ok(())
    }

    fn validate_v2(&self) -> Result<()> {
        if self
            .class_decisions
            .first()
            .map(|item| item.class.as_str())
            != Some(crate::config::DEFAULT_CLASS)
        {
            return Err(Error::Invalid(
                "v2 receipt must open with the default class decision".to_owned(),
            ));
        }
        let mut previous: Option<&str> = None;
        let mut tiles = 0u64;
        for item in &self.class_decisions {
            if previous.is_some_and(|prior| prior >= item.class.as_str()) {
                return Err(Error::Invalid(
                    "receipt class decisions must be sorted and unique".to_owned(),
                ));
            }
            previous = Some(item.class.as_str());
            let span = i128::from(item.raw_after) - i128::from(item.raw_before);
            if span < 0
                || span % i128::from(TILE_MS) != 0
                || item.rollup_before > item.raw_before
                || item.rollup_after > item.raw_after
                || item.rollup_after < item.rollup_before
                || [
                    item.raw_before,
                    item.raw_after,
                    item.rollup_before,
                    item.rollup_after,
                ]
                .iter()
                .any(|bound| bound.rem_euclid(TILE_MS) != 0)
            {
                return Err(Error::Invalid(
                    "invalid per-class maintenance boundaries".to_owned(),
                ));
            }
            tiles = tiles
                .checked_add((span / i128::from(TILE_MS)) as u64)
                .ok_or(Error::Limit("receipt tile count"))?;
        }
        if self.covered_tiles != tiles {
            return Err(Error::Invalid(
                "receipt tile count does not match its per-class decisions".to_owned(),
            ));
        }
        // The aggregate decision must mirror the default class.
        let default = &self.class_decisions[0];
        let d = &self.decision;
        if d.raw_before != default.raw_before
            || d.raw_after != default.raw_after
            || d.rollup_before != default.rollup_before
            || d.rollup_after != default.rollup_after
            || d.target_raw != default.target_raw
            || d.view_gen.checked_add(1) != Some(self.generation)
        {
            return Err(Error::Invalid(
                "aggregate receipt decision diverges from the default class".to_owned(),
            ));
        }
        Ok(())
    }

    fn validate_against_view(&self, view: &View) -> Result<()> {
        for item in &self.class_decisions {
            let frontier = view
                .state
                .frontier(&item.class)
                .ok_or_else(|| Error::Invalid("receipt names an unknown class".to_owned()))?;
            if item.raw_after != frontier.raw_floor
                || item.rollup_after != frontier.rollup_floor
                || item.raw_before < view.state.history_start
                || item.rollup_before < view.state.history_start
            {
                return Err(Error::Invalid(
                    "maintenance receipt differs from published coverage".to_owned(),
                ));
            }
        }
        if self
            .retired_blocks
            .iter()
            .any(|id| !view.retired.contains_key(id))
            || self
                .source_blocks
                .iter()
                .any(|&id| id > view.highest_block)
        {
            return Err(Error::Invalid(
                "maintenance receipt differs from published coverage".to_owned(),
            ));
        }
        if let Some(id) = self.output_block {
            let exists = view.state.active.iter().any(|block| {
                block.kind == Kind::Rollup
                    && block.id == id
                    && block.source_sequence == self.decision.source_sequence
            });
            // v1 receipts additionally pin exact provenance and row counts;
            // v2 receipts aggregate several per-class blocks, so the detailed
            // per-class invariants are enforced by View::validate instead.
            let v1_exact = self.class_decisions.is_empty() && {
                view.state.active.iter().any(|block| {
                    block.id == id
                        && block.rows == self.bucket_rows
                        && block.source_blocks == self.source_blocks
                })
            };
            if !exists || (self.class_decisions.is_empty() && !v1_exact) {
                return Err(Error::Invalid(
                    "maintenance receipt differs from published coverage".to_owned(),
                ));
            }
        }
        Ok(())
    }
}

fn encode_decision(out: &mut Encode, d: &Decision) -> Result<()> {
    out.u64(d.view_gen);
    out.i64(d.now_ms);
    out.i64(d.raw_before);
    out.i64(d.raw_after);
    out.i64(d.rollup_before);
    out.i64(d.rollup_after);
    out.i64(d.target_raw);
    out.u64(d.source_sequence);
    out.byte(match d.stop {
        Stop::NoEligibleTile => 0,
        Stop::ClockBeforeFrontier => 1,
        Stop::WorkLimit => 2,
        Stop::ReachedTarget => 3,
    });
    Ok(())
}

fn decode_decision(input: &mut Decode<'_>) -> Result<Decision> {
    let view_gen = input.u64()?;
    let now_ms = input.i64()?;
    let raw_before = input.i64()?;
    let raw_after = input.i64()?;
    let rollup_before = input.i64()?;
    let rollup_after = input.i64()?;
    let target_raw = input.i64()?;
    let source_sequence = input.u64()?;
    let stop = match input.byte()? {
        0 => Stop::NoEligibleTile,
        1 => Stop::ClockBeforeFrontier,
        2 => Stop::WorkLimit,
        3 => Stop::ReachedTarget,
        _ => return Err(input.bad("unknown maintenance stop code")),
    };
    Ok(Decision {
        view_gen,
        now_ms,
        raw_before,
        raw_after,
        rollup_before,
        rollup_after,
        target_raw,
        source_sequence,
        stop,
    })
}

fn ids(output: &mut Encode, input: &[BlockId]) -> Result<()> {
    output.count(input.len())?;
    for id in input {
        output.u64(*id);
    }
    Ok(())
}

fn read_ids(input: &mut Decode<'_>) -> Result<Vec<BlockId>> {
    let mut ids = Vec::new();
    for _ in 0..input.count(MAX_BLOCKS)? {
        let id = input.u64()?;
        if id == 0 || ids.last().is_some_and(|prior| *prior >= id) {
            return Err(input.bad("noncanonical maintenance reference list"));
        }
        ids.push(id);
    }
    Ok(ids)
}
