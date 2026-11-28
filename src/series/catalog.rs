use std::collections::{BTreeMap, BTreeSet};

use super::{Predicate, Series, SeriesId, SeriesKey};
use crate::{
    wire::{Decode, Encode},
    Error, Result,
};

pub(crate) const MAX_SERIES: usize = 1_000_000;
const MAX_CLASS_NAME: usize = 64;

#[derive(Clone, Debug, Default)]
pub struct Catalog {
    pub(super) ids: BTreeMap<SeriesKey, SeriesId>,
    pub(super) keys: BTreeMap<SeriesId, SeriesKey>,
    pub(super) metrics: BTreeMap<String, BTreeSet<SeriesId>>,
    pub(super) present: BTreeMap<String, BTreeSet<SeriesId>>,
    pub(super) exact: BTreeMap<String, BTreeMap<String, BTreeSet<SeriesId>>>,
    /// Retention class captured when each series was first declared. A series
    /// keeps this class for its whole life even if assignments later change,
    /// so its retention tier can never move underneath existing blocks.
    pub(super) classes: BTreeMap<SeriesId, String>,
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

    pub fn resolve_or_allocate(
        &self,
        inputs: impl IntoIterator<Item = SeriesKey>,
        max_series: usize,
    ) -> Result<(Vec<SeriesId>, Vec<Series>)> {
        let mut pending = BTreeMap::new();
        let mut additions = Vec::new();
        let mut ids = Vec::new();
        let mut highest = self.highest();

        for key in inputs {
            if let Some(id) = self.id(&key).or_else(|| pending.get(&key).copied()) {
                ids.push(id);
                continue;
            }
            if self.len().saturating_add(additions.len()) >= max_series {
                return Err(Error::Limit("series count"));
            }
            highest = highest.checked_add(1).ok_or(Error::Limit("series ID"))?;
            ids.push(highest);
            pending.insert(key.clone(), highest);
            additions.push(Series { id: highest, key });
        }
        Ok((ids, additions))
    }

    #[allow(dead_code)]
    pub(crate) fn install(&mut self, series: Series) {
        self.install_in(series, crate::config::DEFAULT_CLASS);
    }

    pub(crate) fn install_in(&mut self, series: Series, class: &str) {
        if self.classes.contains_key(&series.id) {
            return;
        }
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
        self.classes.insert(series.id, class.to_owned());
    }

    /// Retention class a series was declared into. Upgraded v1 series and
    /// every series of a single-class store report the default class.
    pub fn class_of(&self, id: SeriesId) -> &str {
        self.classes
            .get(&id)
            .map_or(crate::config::DEFAULT_CLASS, String::as_str)
    }

    /// Series IDs that currently belong to a retention class. The result is
    /// used by per-class rollup maintenance to scan only that class's rows.
    pub(crate) fn series_in_class(&self, class: &str) -> BTreeSet<SeriesId> {
        self.classes
            .iter()
            .filter_map(|(id, name)| (name == class).then_some(*id))
            .collect()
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
        self.encode_versioned(wire, false)
    }

    /// v1 catalogs store series identities only; v2 catalogs additionally
    /// persist the retention class each series was declared into.
    pub(crate) fn encode_versioned(&self, wire: &mut Encode, v2: bool) -> Result<()> {
        wire.count(self.keys.len())?;
        for (&id, key) in &self.keys {
            wire.u64(id);
            key.encode(wire)?;
            if v2 {
                let class = self.classes.get(&id).map_or("", String::as_str);
                wire.str(class)?;
            }
        }
        Ok(())
    }

    pub(crate) fn decode(wire: &mut Decode<'_>) -> Result<Self> {
        Self::decode_versioned(wire, false)
    }

    pub(crate) fn decode_versioned(wire: &mut Decode<'_>, v2: bool) -> Result<Self> {
        let mut output = Self::default();
        for _ in 0..wire.count(MAX_SERIES)? {
            let series = Series::decode(wire)?;
            let class = if v2 { wire.str(MAX_CLASS_NAME)? } else { String::new() };
            if series.id != output.highest() + 1 || output.ids.contains_key(&series.key) {
                return Err(wire.bad("noncanonical catalog series ID or repeated key"));
            }
            output.install_in(series, &class);
        }
        Ok(output)
    }
}
