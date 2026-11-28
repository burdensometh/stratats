use std::collections::{BTreeMap, BTreeSet};

use crate::{
    blocks::{BlockId, BlockRef, Kind},
    config::DEFAULT_CLASS,
    retention::DurableMaintenance,
    series::Catalog,
    wire::{self, Decode, Encode, MAX_FILE},
    Config, Error, Result, TILE_MS,
};

pub(crate) const MANIFEST_V1: &[u8; 8] = b"STSMANI1";
pub(crate) const MANIFEST_V2: &[u8; 8] = b"STSMANI2";
pub(crate) const RECEIPT_V1: &[u8; 8] = b"STSTICK1";
pub(crate) const RECEIPT_V2: &[u8; 8] = b"STSTICK2";
const MAX_BLOCKS: usize = 1_000_000;
const MAX_CLASSES: usize = 256;

/// Durable retention frontiers of one named retention class. Every frontier is
/// a tile boundary; samples below `raw_floor` are no longer writable and
/// rollup coverage below `rollup_floor` has itself expired.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClassFrontier {
    pub class: String,
    pub raw_floor: i64,
    pub rollup_floor: i64,
}

impl ClassFrontier {
    pub(crate) fn new(class: &str, at: i64) -> Self {
        Self {
            class: class.to_owned(),
            raw_floor: at,
            rollup_floor: at,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionView {
    pub generation: u64,
    pub history_start: i64,
    pub raw_floor: i64,
    pub rollup_floor: i64,
    pub covered_sequence: u64,
    pub active: Vec<BlockRef>,
    /// Frontiers for every retention class, default class first and then in
    /// name order. The scalar floors above mirror the default class entry.
    pub classes: Vec<ClassFrontier>,
}

impl RetentionView {
    pub(crate) fn frontier(&self, class: &str) -> Option<&ClassFrontier> {
        self.classes.iter().find(|item| item.class == class)
    }

    pub(crate) fn raw_floor_of(&self, class: &str) -> i64 {
        self.frontier(class)
            .map_or(self.raw_floor, |item| item.raw_floor)
    }

    pub(crate) fn rollup_floor_of(&self, class: &str) -> i64 {
        self.frontier(class)
            .map_or(self.rollup_floor, |item| item.rollup_floor)
    }

    /// Earliest time any visible series can still be written at. Appending
    /// below this would target an interval some class has already retired.
    pub(crate) fn global_write_floor(&self) -> i64 {
        self.classes
            .iter()
            .map(|item| item.raw_floor)
            .min()
            .unwrap_or(self.raw_floor)
    }

    /// Earliest raw point still readable by at least one visible class.
    pub(crate) fn global_raw_floor(&self) -> i64 {
        self.classes
            .iter()
            .map(|item| item.raw_floor)
            .min()
            .unwrap_or(self.raw_floor)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct View {
    pub store: u64,
    pub config: Config,
    pub state: RetentionView,
    pub catalog: Catalog,
    pub highest_block: BlockId,
    pub retired: BTreeMap<BlockId, Kind>,
    pub maintenance: Option<DurableMaintenance>,
    /// Manifest format this view was decoded from. New writes use v2; upgraded
    /// v1 stores keep v1 until their first native v2 publication.
    pub format: u8,
}

impl View {
    pub fn empty(store: u64, config: Config) -> Self {
        let classes = config
            .class_names()
            .into_iter()
            .map(|name| ClassFrontier::new(name, config.history_start))
            .collect();
        Self {
            store,
            config: config.clone(),
            state: RetentionView {
                generation: 0,
                history_start: config.history_start,
                raw_floor: config.history_start,
                rollup_floor: config.history_start,
                covered_sequence: 0,
                active: Vec::new(),
                classes,
            },
            catalog: Catalog::default(),
            highest_block: 0,
            retired: BTreeMap::new(),
            maintenance: None,
            format: 2,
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

    /// Publish new per-class frontiers together with the blocks already
    /// installed in the candidate. A block retires only once every retention
    /// class whose data it carries has moved past the block's visible extent.
    pub fn advance(&mut self, frontiers: &[ClassFrontier]) {
        for next in frontiers {
            let Some(current) = self.state.classes.iter_mut().find(|item| item.class == next.class)
            else {
                continue;
            };
            current.raw_floor = current.raw_floor.max(next.raw_floor);
            current.rollup_floor = current.rollup_floor.max(next.rollup_floor);
            if current.class == DEFAULT_CLASS {
                self.state.raw_floor = current.raw_floor;
                self.state.rollup_floor = current.rollup_floor;
            }
        }
        let retired = &mut self.retired;
        let state = &mut self.state;
        let keep: BTreeSet<BlockId> = state
            .active
            .iter()
            .filter(|block| {
                let expired = match block.kind {
                    Kind::Raw => block
                        .classes
                        .iter()
                        .all(|class| state.raw_floor_of(class) >= block.span.end),
                    Kind::Rollup => block
                        .classes
                        .iter()
                        .all(|class| state.rollup_floor_of(class) >= block.span.end),
                };
                if expired {
                    retired.insert(block.id, block.kind);
                }
                !expired
            })
            .map(|block| block.id)
            .collect();
        state.active.retain(|block| keep.contains(&block.id));
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        if self.format == 1 {
            self.encode_v1()
        } else {
            self.encode_v2()
        }
    }

    fn encode_v1(&self) -> Result<Vec<u8>> {
        let mut data = Encode::default();
        data.bytes(MANIFEST_V1);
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
        self.catalog.encode(&mut data)?;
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
            data.bytes(RECEIPT_V1);
            record.encode_v1(&mut data)?;
        }
        let bytes = data.sealed();
        if bytes.len() > MAX_FILE {
            return Err(Error::Limit("manifest bytes"));
        }
        Ok(bytes)
    }

    fn encode_v2(&self) -> Result<Vec<u8>> {
        let mut data = Encode::default();
        data.bytes(MANIFEST_V2);
        data.u64(self.store);
        data.u64(self.state.generation);
        data.i64(self.config.history_start);
        // Policy table: default class first, then named classes in order.
        data.count(self.config.classes.len() + 1)?;
        data.str(DEFAULT_CLASS)?;
        data.i64(self.config.policy.raw_ttl_ms);
        data.i64(self.config.policy.rollup_ttl_ms);
        for class in &self.config.classes {
            data.str(&class.name)?;
            data.i64(class.policy.raw_ttl_ms);
            data.i64(class.policy.rollup_ttl_ms);
        }
        data.count(self.config.max_batch)?;
        data.count(self.config.max_series)?;
        data.count(self.config.max_tiles)?;
        data.count(self.config.max_result)?;
        // Metric assignments.
        data.count(self.config.metric_classes.len())?;
        for (metric, class) in &self.config.metric_classes {
            data.str(metric)?;
            data.str(class)?;
        }
        // Per-class durable frontiers.
        data.count(self.state.classes.len())?;
        for frontier in &self.state.classes {
            data.str(&frontier.class)?;
            data.i64(frontier.raw_floor);
            data.i64(frontier.rollup_floor);
        }
        data.u64(self.state.covered_sequence);
        data.u64(self.highest_block);
        self.catalog.encode_versioned(&mut data, true)?;
        data.count(self.state.active.len())?;
        for block in &self.state.active {
            block.encode_versioned(&mut data, true)?;
        }
        data.count(self.retired.len())?;
        for (&id, &kind) in &self.retired {
            data.u64(id);
            kind.encode(&mut data);
        }
        if let Some(record) = &self.maintenance {
            data.bytes(RECEIPT_V2);
            record.encode_v2(&mut data)?;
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
        let magic = data.bytes(8)?;
        if magic == MANIFEST_V1 {
            Self::decode_v1(file, data)
        } else if magic == MANIFEST_V2 {
            Self::decode_v2(file, data)
        } else {
            Err(Error::corrupt(file, 0, "unsupported manifest format"))
        }
    }

    fn decode_v1(file: &str, mut data: Decode<'_>) -> Result<Self> {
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
            classes: Vec::new(),
            metric_classes: BTreeMap::new(),
            max_batch: data.count(65_536)?,
            max_series: data.count(1_000_000)?,
            max_tiles: data.count(4_096)?,
            max_result: data.count(1_000_000)?,
        };
        config.clone().validate().map_err(|err| data.bad(err.to_string()))?;
        let raw_floor = data.i64()?;
        let rollup_floor = data.i64()?;
        let covered_sequence = data.u64()?;
        let highest_block = data.u64()?;
        let catalog = Catalog::decode(&mut data)?;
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
            data.magic(RECEIPT_V1)?;
            Some(DurableMaintenance::decode_v1(&mut data)?)
        };
        data.end()?;
        let state = RetentionView {
            generation,
            history_start,
            raw_floor,
            rollup_floor,
            covered_sequence,
            active,
            classes: vec![ClassFrontier {
                class: DEFAULT_CLASS.to_owned(),
                raw_floor,
                rollup_floor,
            }],
        };
        let result = Self {
            store,
            config,
            state,
            catalog,
            highest_block,
            retired,
            maintenance,
            format: 1,
        };
        result.validate(file)?;
        Ok(result)
    }

    fn decode_v2(file: &str, mut data: Decode<'_>) -> Result<Self> {
        let store = data.u64()?;
        let generation = data.u64()?;
        let history_start = data.i64()?;
        let policy_count = data.count(MAX_CLASSES)?;
        let mut default_policy = crate::Policy::default();
        let mut classes = Vec::new();
        let mut known = BTreeSet::new();
        for index in 0..policy_count {
            let name = data.str(64)?;
            let policy = crate::Policy {
                raw_ttl_ms: data.i64()?,
                rollup_ttl_ms: data.i64()?,
            };
            if index == 0 {
                if name != DEFAULT_CLASS {
                    return Err(data.bad("v2 policy table must open with the default class"));
                }
                default_policy = policy;
            } else if name == DEFAULT_CLASS
                || !known.insert(name.clone())
                || !crate::retention::class_name_valid(&name)
            {
                return Err(data.bad("invalid or repeated retention class"));
            } else {
                classes.push(crate::RetentionClass {
                    name,
                    policy,
                });
            }
        }
        let max_batch = data.count(65_536)?;
        let max_series = data.count(1_000_000)?;
        let max_tiles = data.count(4_096)?;
        let max_result = data.count(1_000_000)?;
        let mut metric_classes = BTreeMap::new();
        for _ in 0..data.count(MAX_BLOCKS)? {
            let metric = data.str(64)?;
            let class = data.str(64)?;
            if metric_classes.insert(metric, class).is_some() {
                return Err(data.bad("repeated metric assignment"));
            }
        }
        let config = Config {
            history_start,
            policy: default_policy,
            classes,
            metric_classes,
            max_batch,
            max_series,
            max_tiles,
            max_result,
        };
        let mut config = config;
        config.validate().map_err(|err| data.bad(err.to_string()))?;
        let mut frontiers = Vec::new();
        for index in 0..data.count(MAX_CLASSES)? {
            let class = data.str(64)?;
            let raw_floor = data.i64()?;
            let rollup_floor = data.i64()?;
            let expected = config.class_names().get(index).copied();
            if expected != Some(class.as_str()) {
                return Err(data.bad("frontier table order does not match policy table"));
            }
            frontiers.push(ClassFrontier {
                class,
                raw_floor,
                rollup_floor,
            });
        }
        let covered_sequence = data.u64()?;
        let highest_block = data.u64()?;
        let catalog = Catalog::decode_versioned(&mut data, true)?;
        let mut active = Vec::new();
        let mut ids = BTreeSet::new();
        let mut prior = 0;
        for _ in 0..data.count(MAX_BLOCKS)? {
            let block = BlockRef::decode_versioned(&mut data, true)?;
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
            data.magic(RECEIPT_V2)?;
            Some(DurableMaintenance::decode_v2(&mut data)?)
        };
        data.end()?;
        let default = frontiers
            .iter()
            .find(|item| item.class == DEFAULT_CLASS)
            .ok_or_else(|| data.bad("v2 manifest lacks the default frontier"))?;
        let state = RetentionView {
            generation,
            history_start,
            raw_floor: default.raw_floor,
            rollup_floor: default.rollup_floor,
            covered_sequence,
            active,
            classes: frontiers,
        };
        let result = Self {
            store,
            config,
            state,
            highest_block,
            catalog,
            retired,
            maintenance,
            format: 2,
        };
        result.validate(file)?;
        Ok(result)
    }

    pub fn validate(&self, file: &str) -> Result<()> {
        let view = &self.state;
        let configured: BTreeSet<&str> = self.config.class_names().into_iter().collect();
        let durable: BTreeSet<&str> = view.classes.iter().map(|item| item.class.as_str()).collect();
        if self.store == 0
            || view.history_start != self.config.history_start
            || configured != durable
            || view.classes.first().map(|item| item.class.as_str()) != Some(DEFAULT_CLASS)
            || view.raw_floor != view.raw_floor_of(DEFAULT_CLASS)
            || view.rollup_floor != view.rollup_floor_of(DEFAULT_CLASS)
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
        for frontier in &view.classes {
            if frontier.rollup_floor < view.history_start
                || frontier.raw_floor < frontier.rollup_floor
                || frontier.raw_floor > crate::time::HIGH_TIME
                || frontier.raw_floor.rem_euclid(TILE_MS) != 0
                || frontier.rollup_floor.rem_euclid(TILE_MS) != 0
            {
                return Err(Error::corrupt(
                    file,
                    0,
                    "a class frontier violates the retention ordering",
                ));
            }
        }
        if let Some(record) = &self.maintenance {
            record
                .validate(self)
                .map_err(|err| Error::corrupt(file, 0, err.to_string()))?;
        }

        let class_known = |class: &str| durable.contains(class);
        for block in &view.active {
            if block.classes.is_empty()
                || block.classes.iter().any(|class| !class_known(class))
                || block.classes.windows(2).any(|pair| pair[0] >= pair[1])
            {
                return Err(Error::corrupt(
                    file,
                    0,
                    "block carries an unknown or unsorted retention class",
                ));
            }
            let good = match block.kind {
                Kind::Raw => {
                    block.span.start >= view.history_start
                        && block.source_sequence <= view.covered_sequence
                        // Still visible to at least one class it carries.
                        && block
                            .classes
                            .iter()
                            .any(|class| block.span.end > view.raw_floor_of(class))
                }
                Kind::Rollup => {
                    block.span.aligned(TILE_MS)
                        && block.span.start >= view.history_start
                        && block
                            .classes
                            .iter()
                            .any(|class| {
                                block.span.end <= view.raw_floor_of(class)
                                    && block.span.end > view.rollup_floor_of(class)
                            })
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

        // Rollup coverage must tile every class's interval
        // [rollup_floor, raw_floor) without gaps or overlaps. A class with no
        // declared series never stores data, so it needs no physical cover;
        // its frontiers still advance to preserve ordering.
        for frontier in &view.classes {
            let has_series = self
                .catalog
                .series_in_class(&frontier.class)
                .into_iter()
                .next()
                .is_some();
            let mut spans: Vec<_> = view
                .active
                .iter()
                .filter(|block| {
                    block.kind == Kind::Rollup && block.classes.iter().any(|c| c == &frontier.class)
                })
                .map(|block| block.span)
                .collect();
            spans.sort_by_key(|span| span.start);
            let mut through = frontier.rollup_floor;
            for span in spans {
                if span.start.max(frontier.rollup_floor) != through {
                    return Err(Error::corrupt(
                        file,
                        0,
                        "rollup coverage has a gap or overlap",
                    ));
                }
                through = through.max(span.end);
            }
            if has_series && through < frontier.raw_floor {
                return Err(Error::corrupt(
                    file,
                    0,
                    "raw expiry without a complete rollup cover",
                ));
            }
        }
        Ok(())
    }
}
