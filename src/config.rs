use std::{collections::BTreeSet, fs, path::Path};

use crate::{
    time::{HIGH_TIME, LOW_TIME},
    Error, Result, TILE_MS,
};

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Config {
    pub history_start: i64,
    pub policy: Policy,
    pub max_batch: usize,
    pub max_series: usize,
    pub max_series_per_metric: usize,
    pub max_tiles: usize,
    pub max_result: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            history_start: 0,
            policy: Policy::default(),
            max_batch: 4096,
            max_series: 250_000,
            max_series_per_metric: 250_000,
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

    pub fn parse(source: &str) -> Result<Self> {
        let mut config = Self::default();
        let mut seen = BTreeSet::new();
        for (index, raw) in source.lines().enumerate() {
            let line = raw.split_once('#').map_or(raw, |(prefix, _)| prefix).trim();
            if line.is_empty() {
                continue;
            }
            let error = || {
                Error::Invalid(format!(
                    "configuration line {}: expected known unique key = integer",
                    index + 1
                ))
            };
            let (key, value) = line.split_once('=').ok_or_else(error)?;
            let name = key.trim();
            let value: i64 = value.trim().parse().map_err(|_| error())?;
            if !seen.insert(name) {
                return Err(error());
            }
            let positive = || usize::try_from(value).map_err(|_| error());
            match name {
                "history_start" => config.history_start = value,
                "raw_ttl_ms" => config.policy.raw_ttl_ms = value,
                "rollup_ttl_ms" => config.policy.rollup_ttl_ms = value,
                "max_batch" => config.max_batch = positive()?,
                "max_series" => config.max_series = positive()?,
                "max_series_per_metric" => config.max_series_per_metric = positive()?,
                "max_tiles" => config.max_tiles = positive()?,
                "max_result" => config.max_result = positive()?,
                _ => return Err(error()),
            }
        }
        config.validate()?;
        Ok(config)
    }

    pub fn validate(self) -> Result<()> {
        if !(LOW_TIME..HIGH_TIME).contains(&self.history_start)
            || self.history_start.rem_euclid(TILE_MS) != 0
        {
            return Err(Error::Invalid(
                "history_start must be a supported 60s boundary".to_owned(),
            ));
        }
        if !(1..=65_536).contains(&self.max_batch)
            || !(1..=1_000_000).contains(&self.max_series)
            || !(1..=1_000_000).contains(&self.max_series_per_metric)
            || self.max_series_per_metric > self.max_series
            || !(1..=4_096).contains(&self.max_tiles)
            || !(1..=1_000_000).contains(&self.max_result)
        {
            return Err(Error::Invalid("invalid engine limits".to_owned()));
        }
        self.policy.validate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_per_metric_quota() {
        let config =
            Config::parse("history_start = 0\nmax_series = 100\nmax_series_per_metric = 7\n")
                .unwrap();
        assert_eq!(config.max_series, 100);
        assert_eq!(config.max_series_per_metric, 7);
    }

    #[test]
    fn rejects_per_metric_quota_above_global_limit() {
        let config = Config {
            history_start: 0,
            max_series: 5,
            max_series_per_metric: 6,
            ..Config::default()
        };
        assert!(matches!(config.validate(), Err(Error::Invalid(_))));
    }
}
