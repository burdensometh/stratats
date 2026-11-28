use std::collections::{BTreeMap, BTreeSet};

use crate::{
    blocks::{BlockId, BlockRef, Kind},
    Error, Result,
};

use super::View;

pub(crate) fn validate_publication(old: &View, candidate: &View, visible: u64) -> Result<()> {
    let reject = |why: &str| Error::Invalid(format!("publication rejected: {why}"));

    if old.store != candidate.store
        || old.format != candidate.format
        || old.state.generation.checked_add(1) != Some(candidate.state.generation)
    {
        return Err(reject(
            "store identity, format or generation changed unexpectedly",
        ));
    }
    // TTL policy durations may change (via an explicit policy update), but the
    // class topology, metric assignments and engine limits are immutable.
    if topology(&old.config) != topology(&candidate.config)
        || old.config.history_start != candidate.config.history_start
        || old.config.max_batch != candidate.config.max_batch
        || old.config.max_series != candidate.config.max_series
        || old.config.max_tiles != candidate.config.max_tiles
        || old.config.max_result != candidate.config.max_result
    {
        return Err(reject("retention topology or engine limits changed"));
    }
    if candidate.state.covered_sequence < old.state.covered_sequence
        || candidate.state.covered_sequence > visible
        || candidate.highest_block < old.highest_block
        || !candidate.catalog.extends(&old.catalog)
    {
        return Err(reject(
            "durable frontier moved outside the captured publication",
        ));
    }
    // Every class frontier is monotonic and retains its identity.
    for before in &old.state.classes {
        let after = candidate
            .state
            .frontier(&before.class)
            .ok_or_else(|| reject("a retention class disappeared during publication"))?;
        if after.raw_floor < before.raw_floor || after.rollup_floor < before.rollup_floor {
            return Err(reject("a retention frontier moved backward"));
        }
    }
    if candidate.state.classes.len() != old.state.classes.len() {
        return Err(reject("retention class topology changed during publication"));
    }

    let next = by_id(&candidate.state.active);
    let prior = by_id(&old.state.active);
    for (&id, reference) in &prior {
        // A block retires only once all classes it carries have advanced past
        // its visible extent in the matching tier.
        let expired = match reference.kind {
            Kind::Raw => reference
                .classes
                .iter()
                .all(|class| candidate.state.raw_floor_of(class) >= reference.span.end),
            Kind::Rollup => reference
                .classes
                .iter()
                .all(|class| candidate.state.rollup_floor_of(class) >= reference.span.end),
        };
        match (next.get(&id), expired) {
            (Some(&same), false) if same == *reference => {}
            (None, true) if candidate.retired.get(&id) == Some(&reference.kind) => {}
            _ => {
                return Err(reject(
                    "a live immutable block changed or disappeared prematurely",
                ))
            }
        }
    }
    for (&id, reference) in &next {
        if !prior.contains_key(&id)
            && (id <= old.highest_block || reference.source_sequence > visible)
        {
            return Err(reject(
                "new reference reuses an ID or exceeds the visible sequence",
            ));
        }
        if prior.contains_key(&id) {
            continue;
        }
        // New blocks may only name classes that existed before and must stay
        // within those classes' published coverage.
        let known: BTreeSet<&str> = old
            .state
            .classes
            .iter()
            .map(|item| item.class.as_str())
            .collect();
        if reference.classes.is_empty()
            || reference.classes.iter().any(|class| !known.contains(class.as_str()))
        {
            return Err(reject("new block names an unknown retention class"));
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
    data.iter().map(|reference| (reference.id, reference)).collect()
}

/// The immutable part of a configuration: class names and metric assignments.
/// TTL durations are deliberately excluded so policy updates remain legal.
fn topology(config: &crate::Config) -> (Vec<String>, BTreeMap<String, String>) {
    let mut names: Vec<String> = config.classes.iter().map(|c| c.name.clone()).collect();
    names.sort_unstable();
    (names, config.metric_classes.clone())
}
