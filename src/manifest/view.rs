use std::collections::{BTreeMap, BTreeSet};

use crate::{
    blocks::{BlockId, BlockRef, Kind},
    retention::DurableMaintenance,
    series::Catalog,
    wire::{self, Decode, Encode, MAX_FILE},
    Config, Error, Result, TILE_MS,
};

const MAGIC_V1: &[u8; 8] = b"STSMANI1";
const MAGIC_V2: &[u8; 8] = b"STSMANI2";
const RECEIPT: &[u8; 8] = b"STSTICK1";
const MAX_BLOCKS: usize = 1_000_000;

/// Which on-disk catalog encoding a published manifest uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CatalogFormat {
    /// Per-series full strings, interleaved with each series record.
    Plain,
    /// Shared sorted string dictionary with per-series indices.
    Dictionary,
}

impl CatalogFormat {
    pub fn name(self) -> &'static str {
        match self {
            Self::Plain => "plain",
            Self::Dictionary => "dictionary",
        }
    }

    pub fn suffix(self) -> &'static str {
        match self {
            Self::Plain => "v1",
            Self::Dictionary => "v2",
        }
    }

    fn magic(self) -> &'static [u8; 8] {
        match self {
            Self::Plain => MAGIC_V1,
            Self::Dictionary => MAGIC_V2,
        }
    }
}

pub(crate) fn manifest_name(generation: u64, format: CatalogFormat) -> String {
    format!("MANIFEST.{generation:016x}.{}", format.suffix())
}

pub(crate) fn parse_manifest_name(name: &str) -> Option<(u64, CatalogFormat)> {
    let rest = name.strip_prefix("MANIFEST.")?;
    let (digits, suffix) = rest.split_once('.')?;
    if digits.len() != 16 || !digits.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let generation = u64::from_str_radix(digits, 16).ok()?;
    if format!("{generation:016x}") != digits {
        return None;
    }
    let format = match suffix {
        "v1" => CatalogFormat::Plain,
        "v2" => CatalogFormat::Dictionary,
        _ => return None,
    };
    Some((generation, format))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionView {
    pub generation: u64,
    pub history_start: i64,
    pub raw_floor: i64,
    pub rollup_floor: i64,
    pub covered_sequence: u64,
    pub active: Vec<BlockRef>,
}

#[derive(Debug, Clone)]
pub(crate) struct View {
    pub store: u64,
    pub config: Config,
    pub state: RetentionView,
    pub catalog: Catalog,
    pub catalog_format: CatalogFormat,
    pub highest_block: BlockId,
    pub retired: BTreeMap<BlockId, Kind>,
    pub maintenance: Option<DurableMaintenance>,
}

impl View {
    pub fn empty(store: u64, config: Config) -> Self {
        Self {
            store,
            config,
            state: RetentionView {
                generation: 0,
                history_start: config.history_start,
                raw_floor: config.history_start,
                rollup_floor: config.history_start,
                covered_sequence: 0,
                active: Vec::new(),
            },
            catalog: Catalog::default(),
            catalog_format: CatalogFormat::Plain,
            highest_block: 0,
            retired: BTreeMap::new(),
            maintenance: None,
        }
    }

    pub fn next(&self) -> Result<Self> {
        let mut candidate = self.clone();
        candidate.state.generation = self
            .state
            .generation
            .checked_add(1)
            .ok_or(Error::Limit("view generation"))?;
        Ok(candidate)
    }

    pub fn add_block(&mut self, block: BlockRef) {
        self.highest_block = self.highest_block.max(block.id);
        self.state.active.push(block);
    }

    pub fn advance(&mut self, raw_floor: i64, rollup_floor: i64) {
        self.state.raw_floor = raw_floor;
        self.state.rollup_floor = rollup_floor;
        let retired = &mut self.retired;
        self.state.active.retain(|block| {
            let floor = match block.kind {
                Kind::Raw => raw_floor,
                Kind::Rollup => rollup_floor,
            };
            if block.span.end <= floor {
                retired.insert(block.id, block.kind);
                false
            } else {
                true
            }
        });
    }

    pub fn encode_as(&self, format: CatalogFormat) -> Result<Vec<u8>> {
        let mut data = Encode::default();
        data.bytes(format.magic());
        data.u64(self.store);
        data.u64(self.state.generation);
        data.i64(self.config.history_start);
        data.i64(self.config.policy.raw_ttl_ms);
        data.i64(self.config.policy.rollup_ttl_ms);
        data.count(self.config.max_batch)?;
        data.count(self.config.max_series)?;
        data.count(self.config.max_tiles)?;
        data.count(self.config.max_result)?;
        data.i64(self.state.raw_floor);
        data.i64(self.state.rollup_floor);
        data.u64(self.state.covered_sequence);
        data.u64(self.highest_block);
        match format {
            CatalogFormat::Plain => self.catalog.encode(&mut data)?,
            CatalogFormat::Dictionary => data.bytes(&self.catalog.encode_dictionary()?),
        }
        data.count(self.state.active.len())?;
        for block in &self.state.active {
            block.encode(&mut data)?;
        }
        data.count(self.retired.len())?;
        for (&id, &kind) in &self.retired {
            data.u64(id);
            kind.encode(&mut data);
        }
        if let Some(record) = &self.maintenance {
            data.bytes(RECEIPT);
            record.encode(&mut data)?;
        }
        let bytes = data.sealed();
        if bytes.len() > MAX_FILE {
            return Err(Error::Limit("manifest bytes"));
        }
        Ok(bytes)
    }

    pub fn decode(file: &str, bytes: &[u8]) -> Result<Self> {
        let body = wire::checked_body(bytes, file)?;
        let mut data = Decode::new(body, file, 0);
        let format = if body.starts_with(MAGIC_V1) {
            CatalogFormat::Plain
        } else if body.starts_with(MAGIC_V2) {
            CatalogFormat::Dictionary
        } else {
            return Err(data.bad("unsupported manifest magic"));
        };
        data.magic(format.magic())?;
        let store = data.u64()?;
        let generation = data.u64()?;
        let history_start = data.i64()?;
        let raw_ttl_ms = data.i64()?;
        let rollup_ttl_ms = data.i64()?;
        let config = Config {
            history_start,
            policy: crate::Policy {
                raw_ttl_ms,
                rollup_ttl_ms,
            },
            max_batch: data.count(65_536)?,
            max_series: data.count(1_000_000)?,
            max_tiles: data.count(4_096)?,
            max_result: data.count(1_000_000)?,
        };
        config.validate().map_err(|err| data.bad(err.to_string()))?;
        let raw_floor = data.i64()?;
        let rollup_floor = data.i64()?;
        let covered_sequence = data.u64()?;
        let highest_block = data.u64()?;
        let catalog = match format {
            CatalogFormat::Plain => Catalog::decode(&mut data)?,
            CatalogFormat::Dictionary => Catalog::decode_dictionary(&mut data)?,
        };
        let mut active = Vec::new();
        let mut ids = BTreeSet::new();
        let mut prior = 0;
        for _ in 0..data.count(MAX_BLOCKS)? {
            let block = BlockRef::decode(&mut data)?;
            if block.id <= prior || block.id > highest_block {
                return Err(data.bad("noncanonical active block ID"));
            }
            prior = block.id;
            ids.insert(block.id);
            active.push(block);
        }
        let mut retired = BTreeMap::new();
        let mut prior = 0;
        for _ in 0..data.count(MAX_BLOCKS)? {
            let id = data.u64()?;
            let kind = Kind::decode(&mut data)?;
            if id <= prior || id > highest_block || ids.contains(&id) {
                return Err(data.bad("noncanonical retired block ID"));
            }
            prior = id;
            retired.insert(id, kind);
        }
        let maintenance = if data.is_end() {
            None
        } else {
            data.magic(RECEIPT)?;
            Some(DurableMaintenance::decode(&mut data)?)
        };
        data.end()?;
        let result = Self {
            store,
            config,
            state: RetentionView {
                generation,
                history_start,
                raw_floor,
                rollup_floor,
                covered_sequence,
                active,
            },
            catalog,
            catalog_format: format,
            highest_block,
            retired,
            maintenance,
        };
        result.validate(file)?;
        Ok(result)
    }

    pub fn validate(&self, file: &str) -> Result<()> {
        let view = &self.state;
        if self.store == 0
            || view.history_start != self.config.history_start
            || view.rollup_floor < view.history_start
            || view.raw_floor < view.rollup_floor
            || view.raw_floor > crate::time::HIGH_TIME
            || view.raw_floor.rem_euclid(TILE_MS) != 0
            || view.rollup_floor.rem_euclid(TILE_MS) != 0
            || view.active.len() > MAX_BLOCKS
            || self.retired.len() > MAX_BLOCKS
            || self.catalog.len() > self.config.max_series
        {
            return Err(Error::corrupt(
                file,
                0,
                "invalid retention frontiers, limits or store identity",
            ));
        }
        if let Some(record) = &self.maintenance {
            record
                .validate()
                .map_err(|err| Error::corrupt(file, 0, err.to_string()))?;
            if record.generation > view.generation
                || record.decision.raw_after != view.raw_floor
                || record.decision.rollup_after != view.rollup_floor
                || record.decision.raw_before < view.history_start
                || record.decision.rollup_before < view.history_start
                || record
                    .retired_blocks
                    .iter()
                    .any(|id| !self.retired.contains_key(id))
                || record
                    .source_blocks
                    .iter()
                    .any(|&id| id > self.highest_block)
                || record.output_block.is_some_and(|id| {
                    !view.active.iter().any(|block| {
                        block.kind == Kind::Rollup
                            && block.id == id
                            && block.rows == record.bucket_rows
                            && block.source_sequence == record.decision.source_sequence
                            && block.source_blocks == record.source_blocks
                    })
                })
            {
                return Err(Error::corrupt(
                    file,
                    0,
                    "maintenance receipt differs from published coverage",
                ));
            }
        }

        let mut spans = Vec::new();
        for block in &view.active {
            let good = match block.kind {
                Kind::Raw => {
                    block.span.start >= view.history_start
                        && block.span.end > view.raw_floor
                        && block.source_sequence <= view.covered_sequence
                }
                Kind::Rollup => {
                    spans.push(block.span);
                    block.span.aligned(TILE_MS)
                        && block.span.start >= view.history_start
                        && block.span.end <= view.raw_floor
                        && block.span.end > view.rollup_floor
                }
            };
            if !good {
                return Err(Error::corrupt(
                    file,
                    0,
                    "active block does not match its retention tier",
                ));
            }
        }
        spans.sort_by_key(|span| span.start);
        let mut through = view.rollup_floor;
        for span in spans {
            if (span.start.max(view.rollup_floor)) != through {
                return Err(Error::corrupt(
                    file,
                    0,
                    "rollup coverage has a gap or overlap",
                ));
            }
            through = span.end;
        }
        if through != view.raw_floor {
            return Err(Error::corrupt(
                file,
                0,
                "raw expiry without a complete rollup cover",
            ));
        }
        Ok(())
    }
}
