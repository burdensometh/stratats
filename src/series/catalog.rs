use std::collections::{BTreeMap, BTreeSet};

use super::{Predicate, Series, SeriesId, SeriesKey};
use crate::{
    wire::{Decode, Encode},
    Error, Result,
};

pub(crate) const MAX_SERIES: usize = 1_000_000;
/// Upper bound on distinct strings in a dictionary-encoded catalog. Every
/// series contributes at most one metric and one label name plus one label
/// value per label, so this can be larger than `MAX_SERIES`, but it stays
/// inside what a maximum-size manifest file can hold.
pub(crate) const MAX_DICTIONARY: usize = 4_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DictionaryStats {
    pub strings: usize,
    pub plain_bytes: u64,
    pub dictionary_bytes: u64,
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

    /// Encode the catalog in the dictionary form used by v2 manifests.
    ///
    /// Strings are sorted by their exact bytes and stored once each, then each
    /// series stores the indices of its metric and `(label name, label value)`
    /// pairs. Series IDs and the series order are untouched by the encoding, so
    /// a v1 catalog round-trips through this form with identical semantics.
    pub(crate) fn encode_dictionary(&self) -> Result<Vec<u8>> {
        let mut dictionary: BTreeSet<&str> = BTreeSet::new();
        for key in self.keys.values() {
            dictionary.insert(key.metric());
            for (name, value) in key.labels() {
                dictionary.insert(name);
                dictionary.insert(value);
            }
        }
        let dictionary: Vec<&str> = dictionary.into_iter().collect();
        let index: BTreeMap<&str, u32> = dictionary
            .iter()
            .enumerate()
            .map(|(at, value)| {
                let at = u32::try_from(at).map_err(|_| Error::Limit("dictionary strings"))?;
                Ok((*value, at))
            })
            .collect::<Result<_>>()?;
        let mut wire = Encode::default();
        wire.count(self.keys.len())?;
        wire.count(dictionary.len())?;
        for value in &dictionary {
            wire.str(value)?;
        }
        let at = |text: &str| {
            index
                .get(text)
                .copied()
                .ok_or_else(|| Error::Limit("dictionary strings"))
        };
        for (&id, key) in &self.keys {
            wire.u64(id);
            wire.u32(at(key.metric())?);
            wire.count(key.labels().len())?;
            for (name, value) in key.labels() {
                wire.u32(at(name)?);
                wire.u32(at(value)?);
            }
        }
        Ok(wire.take())
    }

    pub(crate) fn decode_dictionary(wire: &mut Decode<'_>) -> Result<Self> {
        let series_count = wire.count(MAX_SERIES)?;
        let dictionary_count = wire.count(MAX_DICTIONARY)?;
        let mut dictionary: Vec<String> = Vec::with_capacity(dictionary_count);
        for _ in 0..dictionary_count {
            let value = wire.str(super::key::MAX_LABEL_VALUE)?;
            if dictionary.last().is_some_and(|previous| previous >= &value) {
                return Err(wire.bad("dictionary strings must be strictly sorted"));
            }
            dictionary.push(value);
        }
        let mut output = Self::default();
        for _ in 0..series_count {
            let id = wire.u64()?;
            if id == 0 {
                return Err(wire.bad("series ID must be positive"));
            }
            let metric_index = wire.u32()?;
            let metric = dictionary
                .get(metric_index as usize)
                .ok_or_else(|| wire.bad("dictionary index out of range"))?
                .clone();
            let label_count = wire.count(super::key::MAX_LABELS)?;
            let mut labels = Vec::with_capacity(label_count);
            for _ in 0..label_count {
                let name_index = wire.u32()?;
                let value_index = wire.u32()?;
                let name = dictionary
                    .get(name_index as usize)
                    .ok_or_else(|| wire.bad("dictionary index out of range"))?
                    .clone();
                let value = dictionary
                    .get(value_index as usize)
                    .ok_or_else(|| wire.bad("dictionary index out of range"))?
                    .clone();
                labels.push((name, value));
            }
            let series = Series {
                id,
                key: SeriesKey::new(metric, labels).map_err(|err| wire.bad(err.to_string()))?,
            };
            if series.id != output.highest() + 1 || output.ids.contains_key(&series.key) {
                return Err(wire.bad("noncanonical catalog series ID or repeated key"));
            }
            output.install(series);
        }
        Ok(output)
    }

    /// Report how much the dictionary form would save for this catalog.
    pub fn dictionary_stats(&self) -> DictionaryStats {
        let mut plain = Encode::default();
        let _ = self.encode(&mut plain);
        let dictionary_bytes = self
            .encode_dictionary()
            .map(|bytes| bytes.len() as u64)
            .unwrap_or(0);
        let mut strings = BTreeSet::new();
        for key in self.keys.values() {
            strings.insert(key.metric());
            for (name, value) in key.labels() {
                strings.insert(name.as_str());
                strings.insert(value.as_str());
            }
        }
        DictionaryStats {
            strings: strings.len(),
            plain_bytes: plain.len() as u64,
            dictionary_bytes,
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::Decode;

    fn catalog(keys: &[(&str, &[(&str, &str)])]) -> Catalog {
        let mut catalog = Catalog::default();
        for (at, (metric, labels)) in keys.iter().enumerate() {
            let key = SeriesKey::new(
                *metric,
                labels
                    .iter()
                    .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
                    .collect(),
            )
            .unwrap();
            catalog.install(Series {
                id: at as u64 + 1,
                key,
            });
        }
        catalog
    }

    fn round_trip(catalog: &Catalog) -> Catalog {
        let bytes = catalog.encode_dictionary().unwrap();
        let mut wire = Decode::new(&bytes, "catalog", 0);
        let decoded = Catalog::decode_dictionary(&mut wire).unwrap();
        wire.end().unwrap();
        decoded
    }

    #[test]
    fn dictionary_round_trip_preserves_every_key_and_id() {
        let catalog = catalog(&[
            ("reading", &[("site", "north"), ("zone", "a")]),
            ("reading", &[("site", "north "), ("zone", "a")]),
            ("reading", &[("site", ""), ("zone", "a")]),
            ("reading", &[("zone", "")]),
            ("reading", &[]),
            ("other", &[("site", "north")]),
        ]);
        let decoded = round_trip(&catalog);
        assert_eq!(decoded.keys, catalog.keys);
        assert_eq!(
            decoded
                .audit_indexes()
                .map(|audit| audit.series)
                .unwrap_or_default(),
            catalog
                .audit_indexes()
                .map(|audit| audit.series)
                .unwrap_or_default()
        );
        // Missing labels are not the same as an empty value.
        assert_eq!(decoded.key(4).unwrap().value("site"), None);
        assert_eq!(decoded.key(4).unwrap().value("zone"), Some(""));
        assert_eq!(decoded.key(5).unwrap().value("zone"), None);
        assert_eq!(decoded.key(3).unwrap().value("site"), Some(""));
        assert_eq!(decoded.key(1).unwrap().value("site"), Some("north"));
        assert_eq!(decoded.key(2).unwrap().value("site"), Some("north "));
    }

    #[test]
    fn dictionary_rejects_unsorted_duplicates_and_bad_indices() {
        // series count = 1, dictionary count = 2 but strings out of order.
        let mut wire = Encode::default();
        wire.count(1).unwrap();
        wire.count(2).unwrap();
        wire.str("b").unwrap();
        wire.str("a").unwrap();
        let bytes = wire.take();
        let mut input = Decode::new(&bytes, "catalog", 0);
        assert!(Catalog::decode_dictionary(&mut input).is_err());

        // dictionary index beyond the table.
        let mut wire = Encode::default();
        wire.count(1).unwrap();
        wire.count(1).unwrap();
        wire.str("a").unwrap();
        wire.u64(1);
        wire.u32(5);
        wire.count(0).unwrap();
        let bytes = wire.take();
        let mut input = Decode::new(&bytes, "catalog", 0);
        assert!(Catalog::decode_dictionary(&mut input).is_err());
    }

    #[test]
    fn repeated_values_compress_and_empty_catalog_is_tiny() {
        let mut catalog = Catalog::default();
        for id in 0..200u64 {
            let key = SeriesKey::new(
                "reading",
                vec![
                    ("site".to_owned(), "north".to_owned()),
                    ("unit".to_owned(), "milliseconds".to_owned()),
                    ("host".to_owned(), format!("h{}", id % 10)),
                ],
            )
            .unwrap();
            catalog.install(Series { id: id + 1, key });
        }
        let stats = catalog.dictionary_stats();
        assert!(stats.strings < 20);
        assert!(stats.dictionary_bytes < stats.plain_bytes);

        let empty = Catalog::default();
        let stats = empty.dictionary_stats();
        assert_eq!(stats.strings, 0);
        assert_eq!(round_trip(&empty).len(), 0);
    }
}
