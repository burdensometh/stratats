use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
};

use crate::{
    time::{HIGH_TIME, LOW_TIME},
    Error, Result, TILE_MS,
};

/// Default retention class identifier. The empty string names the class that
/// owns the two original store-wide TTLs, so v1 stores and unlabelled metrics
/// keep their historical policy.
pub const DEFAULT_CLASS: &str = "";

const MAX_CLASS_NAME: usize = 64;
const MAX_CLASSES: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    pub raw_ttl_ms: i64,
    pub rollup_ttl_ms: i64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            raw_ttl_ms: 3_600_000,
            rollup_ttl_ms: 86_400_000,
        }
    }
}

impl Policy {
    pub fn validate(self) -> Result<()> {
        if self.raw_ttl_ms < TILE_MS
            || self.rollup_ttl_ms < self.raw_ttl_ms
            || self.rollup_ttl_ms > HIGH_TIME
        {
            return Err(Error::Invalid(
                "requires 60s <= raw TTL <= rollup TTL within the time domain".to_owned(),
            ));
        }
        Ok(())
    }
}

/// A named retention policy. Fast metrics use a short pair of TTLs, slow
/// metrics a long pair, and both may live in the same shared physical blocks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionClass {
    pub name: String,
    pub policy: Policy,
}

impl RetentionClass {
    fn valid_name(name: &str) -> bool {
        name.len() <= MAX_CLASS_NAME
            && name
                .bytes()
                .all(|byte| byte == b'_' || byte.is_ascii_alphanumeric())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    pub history_start: i64,
    pub policy: Policy,
    /// Additional named classes. The default class named by
    /// [`DEFAULT_CLASS`] always exists and is never listed here. Sorted by name.
    pub classes: Vec<RetentionClass>,
    /// Metric name to class name. Metrics absent from the map use the default
    /// class. The map is kept sorted by metric name.
    pub metric_classes: BTreeMap<String, String>,
    pub max_batch: usize,
    pub max_series: usize,
    pub max_tiles: usize,
    pub max_result: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            history_start: 0,
            policy: Policy::default(),
            classes: Vec::new(),
            metric_classes: BTreeMap::new(),
            max_batch: 4096,
            max_series: 250_000,
            max_tiles: 64,
            max_result: 100_000,
        }
    }
}

impl Config {
    pub fn read(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let meta = fs::metadata(path).map_err(|err| Error::io("stat configuration", path, err))?;
        if meta.len() > 65536 {
            return Err(Error::Limit("configuration bytes"));
        }
        let source =
            fs::read_to_string(path).map_err(|err| Error::io("read configuration", path, err))?;
        Self::parse(&source)
    }

    /// Resolve the retention class of a metric. Unknown metrics fall back to
    /// the default class, which is also the only class in v1 stores.
    pub fn class_for_metric(&self, metric: &str) -> &str {
        self.metric_classes
            .get(metric)
            .map_or(DEFAULT_CLASS, String::as_str)
    }

    /// All class names in stable order, with the default class first.
    pub fn class_names(&self) -> Vec<&str> {
        let mut names = Vec::with_capacity(self.classes.len() + 1);
        names.push(DEFAULT_CLASS);
        for class in &self.classes {
            names.push(class.name.as_str());
        }
        names
    }

    pub fn policy_of(&self, class: &str) -> Option<Policy> {
        if class == DEFAULT_CLASS {
            return Some(self.policy);
        }
        self.classes
            .iter()
            .find(|item| item.name == class)
            .map(|item| item.policy)
    }

    /// Replace TTL policies without changing class topology or assignments.
    /// Durable frontiers are untouched: extending a TTL can never make a
    /// retired interval writable again or present it as covered.
    pub fn update_policies(
        &mut self,
        default: Policy,
        named: impl IntoIterator<Item = RetentionClass>,
    ) -> Result<()> {
        let mut updates: BTreeMap<String, Policy> = BTreeMap::new();
        for item in named {
            if item.name == DEFAULT_CLASS || !RetentionClass::valid_name(&item.name) {
                return Err(Error::Invalid(
                    "policy update names an invalid class".to_owned(),
                ));
            }
            if updates.insert(item.name.clone(), item.policy).is_some() {
                return Err(Error::Invalid(
                    "policy update names a class more than once".to_owned(),
                ));
            }
        }
        let existing: BTreeSet<&str> = self
            .classes
            .iter()
            .map(|item| item.name.as_str())
            .collect();
        if updates.keys().any(|name| !existing.contains(name.as_str())) {
            return Err(Error::Invalid(
                "policy update cannot add or remove a retention class".to_owned(),
            ));
        }
        default.validate()?;
        for policy in updates.values() {
            policy.validate()?;
        }
        self.policy = default;
        for class in &mut self.classes {
            if let Some(policy) = updates.get(&class.name) {
                class.policy = *policy;
            }
        }
        Ok(())
    }

    pub fn parse(source: &str) -> Result<Self> {
        let mut config = Self::default();
        let mut seen = BTreeSet::new();
        let mut class_policies: BTreeMap<String, Policy> = BTreeMap::new();
        for (index, raw) in source.lines().enumerate() {
            let line = raw.split_once('#').map_or(raw, |(prefix, _)| prefix).trim();
            if line.is_empty() {
                continue;
            }
            let error = || {
                Error::Invalid(format!(
                    "configuration line {}: expected known unique key = value",
                    index + 1
                ))
            };
            let (key, raw_value) = line.split_once('=').ok_or_else(error)?;
            let name = key.trim();
            let value = raw_value.trim();
            if !seen.insert(name) {
                return Err(error());
            }

            if let Some(metric) = name.strip_prefix("assign.") {
                // Metric-to-class assignments carry a string class name.
                if metric.is_empty()
                    || !RetentionClass::valid_name(metric)
                    || (value != DEFAULT_CLASS && !RetentionClass::valid_name(value))
                {
                    return Err(error());
                }
                config
                    .metric_classes
                    .insert(metric.to_owned(), value.to_owned());
                continue;
            }

            if let Some((class, field)) = name.split_once('.') {
                // Per-class TTL overrides: `<class>.raw_ttl_ms` / `.rollup_ttl_ms`.
                if !RetentionClass::valid_name(class)
                    || (field != "raw_ttl_ms" && field != "rollup_ttl_ms")
                {
                    return Err(error());
                }
                let parsed: i64 = value.parse().map_err(|_| error())?;
                let policy = class_policies.entry(class.to_owned()).or_default();
                match field {
                    "raw_ttl_ms" => policy.raw_ttl_ms = parsed,
                    "rollup_ttl_ms" => policy.rollup_ttl_ms = parsed,
                    _ => unreachable!(),
                }
                continue;
            }

            let integer: i64 = value.parse().map_err(|_| error())?;
            let positive = || usize::try_from(integer).map_err(|_| error());
            match name {
                "history_start" => config.history_start = integer,
                "raw_ttl_ms" => config.policy.raw_ttl_ms = integer,
                "rollup_ttl_ms" => config.policy.rollup_ttl_ms = integer,
                "max_batch" => config.max_batch = positive()?,
                "max_series" => config.max_series = positive()?,
                "max_tiles" => config.max_tiles = positive()?,
                "max_result" => config.max_result = positive()?,
                _ => return Err(error()),
            }
        }
        for (name, policy) in class_policies {
            if name == DEFAULT_CLASS {
                config.policy = policy;
            } else {
                config.classes.push(RetentionClass {
                    name,
                    policy,
                });
            }
        }
        config.classes.sort_by(|left, right| left.name.cmp(&right.name));
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&mut self) -> Result<()> {
        if !(LOW_TIME..HIGH_TIME).contains(&self.history_start)
            || self.history_start.rem_euclid(TILE_MS) != 0
        {
            return Err(Error::Invalid(
                "history_start must be a supported 60s boundary".to_owned(),
            ));
        }
        if !(1..=65_536).contains(&self.max_batch)
            || !(1..=1_000_000).contains(&self.max_series)
            || !(1..=4_096).contains(&self.max_tiles)
            || !(1..=1_000_000).contains(&self.max_result)
        {
            return Err(Error::Invalid("invalid engine limits".to_owned()));
        }
        if self.classes.len() >= MAX_CLASSES {
            return Err(Error::Invalid("too many retention classes".to_owned()));
        }
        let mut names = BTreeSet::new();
        names.insert(DEFAULT_CLASS);
        for class in &self.classes {
            if class.name == DEFAULT_CLASS
                || !RetentionClass::valid_name(&class.name)
                || !names.insert(class.name.as_str())
            {
                return Err(Error::Invalid(
                    "retention class names must be unique and identifier-like".to_owned(),
                ));
            }
            class.policy.validate()?;
        }
        for (metric, class) in &self.metric_classes {
            if !names.contains(class.as_str()) || !RetentionClass::valid_name(metric) {
                return Err(Error::Invalid(format!(
                    "metric {metric} is assigned to unknown retention class {class}"
                )));
            }
        }
        self.policy.validate()
    }
}
