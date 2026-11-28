use std::collections::{BTreeMap, BTreeSet};

use super::{Predicate, Series, SeriesId, SeriesKey};
use crate::{
    wire::{Decode, Encode},
    Error, Result,
};

pub(crate) const MAX_SERIES: usize = 1_000_000;

/// Series admission limits shared by live appends and WAL replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Limits {
    /// Maximum number of series across every metric.
    pub total: usize,
    /// Maximum number of series allowed under a single metric.
    pub per_metric: usize,
}

#[derive(Clone, Debug, Default)]
pub struct Catalog {
    pub(super) ids: BTreeMap<SeriesKey, SeriesId>,
    pub(super) keys: BTreeMap<SeriesId, SeriesKey>,
    pub(super) metrics: BTreeMap<String, BTreeSet<SeriesId>>,
    pub(super) present: BTreeMap<String, BTreeSet<SeriesId>>,
    pub(super) exact: BTreeMap<String, BTreeMap<String, BTreeSet<SeriesId>>>,
}

impl Catalog {
    pub fn len(&self) -> usize {
        self.keys.len()
    }
    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }
    pub fn highest(&self) -> SeriesId {
        self.keys.last_key_value().map_or(0, |(&id, _)| id)
    }
    pub fn key(&self, id: SeriesId) -> Option<&SeriesKey> {
        self.keys.get(&id)
    }
    pub fn id(&self, key: &SeriesKey) -> Option<SeriesId> {
        self.ids.get(key).copied()
    }

    pub(crate) fn canonical_eq(&self, other: &Self) -> bool {
        self.keys == other.keys
    }

    pub(crate) fn extends(&self, prior: &Self) -> bool {
        self.len() >= prior.len()
            && prior
                .keys
                .iter()
                .all(|(&id, key)| self.key(id) == Some(key))
    }

    pub(crate) fn resolve_or_allocate(
        &self,
        inputs: impl IntoIterator<Item = SeriesKey>,
        limits: Limits,
    ) -> Result<(Vec<SeriesId>, Vec<Series>)> {
        let mut pending = BTreeMap::new();
        // New series counted per metric inside this batch, so a mixed batch
        // cannot spend the last slot on one metric and then overflow another.
        let mut pending_per_metric = BTreeMap::new();
        let mut additions = Vec::new();
        let mut ids = Vec::new();
        let mut highest = self.highest();

        for key in inputs {
            if let Some(id) = self.id(&key).or_else(|| pending.get(&key).copied()) {
                ids.push(id);
                continue;
            }
            if self.len().saturating_add(additions.len()) >= limits.total {
                return Err(Error::Limit("series count"));
            }
            let metric_count = self.metrics.get(key.metric()).map_or(0, BTreeSet::len)
                + pending_per_metric.get(key.metric()).copied().unwrap_or(0);
            if metric_count >= limits.per_metric {
                return Err(Error::Limit("series count per metric"));
            }
            highest = highest.checked_add(1).ok_or(Error::Limit("series ID"))?;
            ids.push(highest);
            pending.insert(key.clone(), highest);
            *pending_per_metric
                .entry(key.metric().to_owned())
                .or_insert(0) += 1;
            additions.push(Series { id: highest, key });
        }
        Ok((ids, additions))
    }

    /// Verifies that a replayed batch's declarations still fit the configured
    /// limits against the catalog recovered so far.
    pub(crate) fn check_replay_limits(&self, batch: &[Series], limits: Limits) -> Result<()> {
        if self.len().saturating_add(batch.len()) > limits.total {
            return Err(Error::Limit("series count"));
        }
        let mut additions_per_metric = BTreeMap::new();
        for series in batch {
            let count = self
                .metrics
                .get(series.key.metric())
                .map_or(0, BTreeSet::len)
                + additions_per_metric
                    .get(series.key.metric())
                    .copied()
                    .unwrap_or(0);
            if count >= limits.per_metric {
                return Err(Error::Limit("series count per metric"));
            }
            *additions_per_metric
                .entry(series.key.metric().to_owned())
                .or_insert(0) += 1;
        }
        Ok(())
    }

    pub(crate) fn install(&mut self, series: Series) {
        self.metrics
            .entry(series.key.metric().to_owned())
            .or_default()
            .insert(series.id);
        for (name, value) in series.key.labels() {
            self.present
                .entry(name.clone())
                .or_default()
                .insert(series.id);
            self.exact
                .entry(name.clone())
                .or_default()
                .entry(value.clone())
                .or_default()
                .insert(series.id);
        }
        self.ids.insert(series.key.clone(), series.id);
        self.keys.insert(series.id, series.key);
    }

    pub(crate) fn match_series(
        &self,
        metric: Option<&str>,
        predicates: &[Predicate],
    ) -> (Vec<Series>, usize) {
        let mut filters: Vec<&BTreeSet<SeriesId>> = Vec::new();
        if let Some(metric) = metric {
            let Some(group) = self.metrics.get(metric) else {
                return (Vec::new(), 0);
            };
            filters.push(group);
        }
        for predicate in predicates {
            let group = match predicate {
                Predicate::Equal(name, value) => {
                    self.exact.get(name).and_then(|all| all.get(value))
                }
                Predicate::Exists(name) | Predicate::NotEqual(name, _) => self.present.get(name),
                Predicate::Missing(_) => continue,
            };
            let Some(group) = group else {
                return (Vec::new(), 0);
            };
            filters.push(group);
        }

        let mut candidates = 0;
        let mut matched = Vec::new();
        let mut visit = |id: SeriesId, key: &SeriesKey| {
            candidates += 1;
            if predicates.iter().all(|predicate| predicate.matches(key)) {
                matched.push(Series {
                    id,
                    key: key.clone(),
                });
            }
        };
        // Process the conjunction in request order. The planner can account for
        // how many series this driving list causes the evaluator to visit.
        if let Some(group) = filters.first() {
            for &id in *group {
                if let Some(key) = self.keys.get(&id) {
                    visit(id, key);
                }
            }
        } else {
            for (&id, key) in &self.keys {
                visit(id, key);
            }
        }
        (matched, candidates)
    }

    pub(crate) fn encode(&self, wire: &mut Encode) -> Result<()> {
        wire.count(self.keys.len())?;
        for (&id, key) in &self.keys {
            wire.u64(id);
            key.encode(wire)?;
        }
        Ok(())
    }

    pub(crate) fn decode(wire: &mut Decode<'_>) -> Result<Self> {
        let mut output = Self::default();
        for _ in 0..wire.count(MAX_SERIES)? {
            let series = Series::decode(wire)?;
            if series.id != output.highest() + 1 || output.ids.contains_key(&series.key) {
                return Err(wire.bad("noncanonical catalog series ID or repeated key"));
            }
            output.install(series);
        }
        Ok(output)
    }
}
