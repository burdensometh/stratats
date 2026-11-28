use crate::{
    blocks::{BlockId, Kind},
    Error, Result, Span, FRAME_MS, TILE_MS,
};

use super::{store::Store, view::View, Artifact};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageProof {
    pub block: BlockId,
    pub physical: Span,
    pub retained: Span,
    /// Retention classes whose coverage this proof represents.
    pub classes: Vec<String>,
    pub complete_tiles: u64,
    pub bucket_positions: u64,
    pub materialized_rows: usize,
    pub input_sequence: u64,
    pub input_blocks: Vec<BlockId>,
    pub checksum: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TierAudit {
    pub kind: Kind,
    pub blocks: usize,
    pub pages: usize,
    pub bytes: u64,
    pub records: usize,
}

impl TierAudit {
    fn new(kind: Kind) -> Self {
        Self {
            kind,
            blocks: 0,
            pages: 0,
            bytes: 0,
            records: 0,
        }
    }

    fn add(&mut self, block: &crate::blocks::BlockRef) -> Result<()> {
        self.blocks += 1;
        self.pages = self
            .pages
            .checked_add(block.pages)
            .ok_or(Error::Limit("audit page count"))?;
        self.bytes = self
            .bytes
            .checked_add(block.bytes)
            .ok_or(Error::Limit("audit byte count"))?;
        self.records = self
            .records
            .checked_add(block.rows)
            .ok_or(Error::Limit("audit row count"))?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StorageAudit {
    pub generation: u64,
    pub publication_sequence: u64,
    pub active_sequence: u64,
    pub durable_series: usize,
    pub live_series: usize,
    pub live_catalog: crate::series::CatalogAudit,
    pub raw: TierAudit,
    pub rollup: TierAudit,
    pub cover: Vec<CoverageProof>,
    pub reclaimable_artifacts: Vec<Artifact>,
    pub frontiers: Vec<crate::manifest::ClassFrontier>,
    pub last_maintenance: Option<crate::retention::DurableMaintenance>,
}

pub(crate) fn validate_live(
    store: &Store,
    expected: &View,
    catalog: &crate::series::Catalog,
    visible: u64,
) -> Result<StorageAudit> {
    let view = store.open_store()?;
    verify_pointer(expected, &view)?;
    store.validate_blocks(&view, catalog, visible)?;
    let artifacts = super::artifacts::classify(&store.dir, view.state.generation)?;
    let result = describe(
        &view,
        catalog.audit_indexes()?,
        visible,
        artifacts.reclaimable,
    )?;
    Ok(result)
}

fn verify_pointer(expected: &View, disk: &View) -> Result<()> {
    if disk.store != expected.store
        || disk.state != expected.state
        || disk.config != expected.config
        || disk.highest_block != expected.highest_block
        || disk.retired != expected.retired
        || disk.maintenance != expected.maintenance
        || !disk.catalog.canonical_eq(&expected.catalog)
    {
        return Err(Error::corrupt(
            "CURRENT",
            0,
            "disk state differs from the open view",
        ));
    }
    Ok(())
}

fn describe(
    view: &View,
    live_catalog: crate::series::CatalogAudit,
    active_sequence: u64,
    reclaimable_artifacts: Vec<Artifact>,
) -> Result<StorageAudit> {
    let mut cover = Vec::new();
    let mut raw = TierAudit::new(Kind::Raw);
    let mut rollup = TierAudit::new(Kind::Rollup);
    for block in &view.state.active {
        match block.kind {
            Kind::Raw => raw.add(block)?,
            Kind::Rollup => {
                rollup.add(block)?;
                // Retain only the portion still inside every carried class's
                // rollup TTL; the strictest rollup floor bounds the proof.
                let strictest = block
                    .classes
                    .iter()
                    .map(|class| view.state.rollup_floor_of(class))
                    .min()
                    .unwrap_or(view.state.rollup_floor);
                let retained = Span {
                    start: block.span.start.max(strictest),
                    end: block.span.end,
                };
                let covered_ms = retained.end - retained.start;
                cover.push(CoverageProof {
                    block: block.id,
                    physical: block.span,
                    retained,
                    classes: block.classes.clone(),
                    complete_tiles: (covered_ms / TILE_MS) as u64,
                    bucket_positions: (covered_ms / FRAME_MS) as u64,
                    materialized_rows: block.rows,
                    input_sequence: block.source_sequence,
                    input_blocks: block.source_blocks.clone(),
                    checksum: block.digest,
                });
            }
        }
    }
    cover.sort_unstable_by_key(|proof| proof.retained.start);
    Ok(StorageAudit {
        generation: view.state.generation,
        publication_sequence: view.state.covered_sequence,
        active_sequence,
        durable_series: view.catalog.len(),
        live_series: live_catalog.series,
        live_catalog,
        raw,
        rollup,
        cover,
        reclaimable_artifacts,
        frontiers: view.state.classes.clone(),
        last_maintenance: view.maintenance.clone(),
    })
}
