use crate::{
    blocks::BlockId,
    wire::{Decode, Encode},
    Error, Result, TILE_MS,
};

use super::{Decision, MaintenanceReceipt, Stop};

const MAX_BLOCKS: usize = 1_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableMaintenance {
    pub decision: Decision,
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
            generation,
            covered_tiles: receipt.covered_tiles,
            bucket_rows: receipt.buckets,
            source_blocks: receipt.source_blocks.clone(),
            output_block: receipt.output_block,
            retired_blocks: receipt.retired_blocks.clone(),
        }
    }

    pub(crate) fn encode(&self, out: &mut Encode) -> Result<()> {
        let d = &self.decision;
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
        out.u64(self.generation);
        out.u64(self.covered_tiles);
        out.count(self.bucket_rows)?;
        ids(out, &self.source_blocks)?;
        out.u64(self.output_block.unwrap_or(0));
        ids(out, &self.retired_blocks)
    }

    pub(crate) fn decode(input: &mut Decode<'_>) -> Result<Self> {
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
        let decision = Decision {
            view_gen,
            now_ms,
            raw_before,
            raw_after,
            rollup_before,
            rollup_after,
            target_raw,
            source_sequence,
            stop,
        };
        let generation = input.u64()?;
        let covered_tiles = input.u64()?;
        let bucket_rows = input.count(10_000_000)?;
        let source_blocks = read_ids(input)?;
        let output = input.u64()?;
        let retired_blocks = read_ids(input)?;
        let record = Self {
            decision,
            generation,
            covered_tiles,
            bucket_rows,
            source_blocks,
            output_block: (output > 0).then_some(output),
            retired_blocks,
        };
        record
            .validate()
            .map_err(|err| input.bad(err.to_string()))?;
        Ok(record)
    }

    pub(crate) fn validate(&self) -> Result<()> {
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
