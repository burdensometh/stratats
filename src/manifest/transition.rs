use std::collections::BTreeMap;

use crate::{
    blocks::{BlockId, BlockRef, Kind},
    Error, Result,
};

use super::View;

pub(crate) fn validate_publication(old: &View, candidate: &View, visible: u64) -> Result<()> {
    let before = &old.state;
    let after = &candidate.state;
    let reject = |why: &str| Error::Invalid(format!("publication rejected: {why}"));

    if old.store != candidate.store
        || old.config != candidate.config
        || before.generation.checked_add(1) != Some(after.generation)
    {
        return Err(reject(
            "store identity, configuration or generation changed unexpectedly",
        ));
    }
    if after.raw_floor < before.raw_floor
        || after.rollup_floor < before.rollup_floor
        || after.covered_sequence < before.covered_sequence
        || after.covered_sequence > visible
        || candidate.highest_block < old.highest_block
    {
        return Err(reject(
            "durable frontier moved outside the captured publication",
        ));
    }
    if !candidate.catalog.extends(&old.catalog) {
        return Err(reject("a stable series identity was dropped or changed"));
    }
    if !before
        .retractions
        .iter()
        .all(|item| after.retractions.contains(item))
    {
        return Err(reject("a durable retraction was dropped or changed"));
    }
    if after.retractions.iter().any(|item| item.through > visible) {
        return Err(reject("a retraction exceeds the visible write sequence"));
    }

    let next = by_id(&after.active);
    let prior = by_id(&before.active);
    for (&id, &reference) in &prior {
        let next_floor = match reference.kind {
            Kind::Raw => after.raw_floor,
            Kind::Rollup => after.rollup_floor,
        };
        let expired = reference.span.end <= next_floor;
        match (next.get(&id), expired) {
            (Some(&same), false) if same == reference => {}
            (None, true) if candidate.retired.get(&id) == Some(&reference.kind) => {}
            _ => {
                return Err(reject(
                    "a live immutable block changed or disappeared prematurely",
                ))
            }
        }
    }
    for (&id, &reference) in &next {
        if !prior.contains_key(&id)
            && (id <= old.highest_block || reference.source_sequence > visible)
        {
            return Err(reject(
                "new reference reuses an ID or exceeds the visible sequence",
            ));
        }
    }
    for (&id, &kind) in &candidate.retired {
        if let Some(previous) = old.retired.get(&id) {
            if previous != &kind {
                return Err(reject("retired block type changed"));
            }
        } else if !prior.contains_key(&id) {
            return Err(reject(
                "retirement does not name a previously visible block",
            ));
        }
    }
    if !old
        .retired
        .keys()
        .all(|id| candidate.retired.contains_key(id))
    {
        return Err(reject("retired block identity was lost"));
    }
    Ok(())
}

fn by_id(data: &[BlockRef]) -> BTreeMap<BlockId, &BlockRef> {
    data.iter()
        .map(|reference| (reference.id, reference))
        .collect()
}
