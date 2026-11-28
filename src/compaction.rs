use std::collections::BTreeSet;

use crate::{
    blocks::{BlockId, BlockRef, Kind, MAX_RECORDS},
    engine::Snapshot,
    query::{merge_blocks, ReadEvidence},
    Error, Result, Sample, Span,
};

/// One raw block produced by compaction together with the blocks it replaces.
/// The source blocks share a connected chain of overlapping extents; the
/// replacement span is exactly their union.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactGroup {
    pub span: Span,
    pub sources: Vec<BlockRef>,
    pub rows: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replacement {
    pub block: BlockId,
    pub span: Span,
    pub rows: usize,
    pub sources: Vec<BlockId>,
    pub pages: usize,
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactReceipt {
    pub generation: u64,
    pub replacements: Vec<Replacement>,
    pub retired: Vec<BlockId>,
    pub pages: usize,
    pub bytes: u64,
}

/// A frozen compaction input. Planning reads every source block and merges
/// each series/millisecond to its winning value together with the original
/// write stamp, so publication cannot change the observable rows.
pub struct CompactPlan {
    pub(crate) snapshot: Snapshot,
    pub(crate) groups: Vec<PreparedGroup>,
}

pub(crate) struct PreparedGroup {
    pub header: CompactGroup,
    pub winners: Vec<Sample>,
}

impl CompactPlan {
    pub fn groups(&self) -> impl Iterator<Item = &CompactGroup> {
        self.groups.iter().map(|group| &group.header)
    }

    pub fn is_empty(&self) -> bool {
        self.groups.is_empty()
    }
}

pub(crate) fn plan(snapshot: Snapshot, filter: Option<Span>) -> Result<CompactPlan> {
    let active: Vec<&BlockRef> = snapshot
        .view
        .state
        .active
        .iter()
        .filter(|block| block.kind == Kind::Raw)
        .filter(|block| filter.is_none_or(|span| block.span.overlaps(span)))
        .collect();
    let mut groups = Vec::new();
    for members in connected(&active) {
        if members.len() < 2 {
            continue;
        }
        let span = union(&members);
        let mut evidence = ReadEvidence {
            view_gen: snapshot.view.state.generation,
            visible_sequence: snapshot.sequence,
            ..ReadEvidence::default()
        };
        let merged = merge_blocks(&snapshot.files, &members, span, &mut evidence)?;
        if merged.len() > MAX_RECORDS {
            return Err(Error::Limit("compacted block rows"));
        }
        let winners: Vec<Sample> = merged.into_values().collect();
        let sources = members.into_iter().cloned().collect::<Vec<_>>();
        groups.push(PreparedGroup {
            header: CompactGroup {
                span,
                sources,
                rows: winners.len(),
            },
            winners,
        });
    }
    Ok(CompactPlan { snapshot, groups })
}

/// Partition raw blocks into maximal sets connected by extent overlap. Two
/// blocks that share a series and millisecond necessarily overlap, so every
/// shadowed version is brought into the same compaction group.
fn connected<'a>(blocks: &[&'a BlockRef]) -> Vec<Vec<&'a BlockRef>> {
    let mut sorted = blocks.to_vec();
    sorted.sort_unstable_by_key(|block| (block.span.start, block.span.end, block.id));
    let mut groups: Vec<Vec<&BlockRef>> = Vec::new();
    let mut reach = i64::MIN;
    for block in sorted {
        match groups.last_mut() {
            Some(group) if block.span.start < reach => {
                reach = reach.max(block.span.end);
                group.push(block);
            }
            _ => {
                reach = block.span.end;
                groups.push(vec![block]);
            }
        }
    }
    groups
}

fn union(blocks: &[&BlockRef]) -> Span {
    let mut start = i64::MAX;
    let mut end = i64::MIN;
    for block in blocks {
        start = start.min(block.span.start);
        end = end.max(block.span.end);
    }
    Span { start, end }
}

pub(crate) fn source_ids(sources: &[BlockRef]) -> Vec<BlockId> {
    let ids: BTreeSet<BlockId> = sources.iter().map(|block| block.id).collect();
    ids.into_iter().collect()
}
