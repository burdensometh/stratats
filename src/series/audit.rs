use std::collections::BTreeMap;

use super::catalog::Catalog;
use crate::{Error, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LabelAudit {
    pub name: String,
    pub present_series: usize,
    pub distinct_values: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogAudit {
    pub series: usize,
    pub metrics: BTreeMap<String, usize>,
    pub labels: Vec<LabelAudit>,
}

impl Catalog {
    pub(crate) fn audit_indexes(&self) -> Result<CatalogAudit> {
        let mut expected_metrics = BTreeMap::new();
        let mut expected_labels: BTreeMap<&str, BTreeMap<&str, usize>> = BTreeMap::new();
        for (&id, key) in &self.keys {
            if self.ids.get(key) != Some(&id) {
                return Err(problem(format!(
                    "series ID {id} is missing its canonical reverse mapping"
                )));
            }
            let metric = key.metric();
            if !self
                .metrics
                .get(metric)
                .is_some_and(|group| group.contains(&id))
            {
                return Err(problem(format!(
                    "series ID {id} is missing from metric {metric}"
                )));
            }
            *expected_metrics.entry(metric.to_owned()).or_insert(0) += 1;
            for (name, value) in key.labels() {
                let known_name = self
                    .present
                    .get(name)
                    .is_some_and(|group| group.contains(&id));
                let known_value = self
                    .exact
                    .get(name)
                    .and_then(|group| group.get(value))
                    .is_some_and(|group| group.contains(&id));
                if !known_name || !known_value {
                    return Err(problem(format!(
                        "series ID {id} has incomplete postings for label {name}"
                    )));
                }
                *expected_labels
                    .entry(name.as_str())
                    .or_default()
                    .entry(value.as_str())
                    .or_insert(0) += 1;
            }
        }
        if self.ids.len() != self.keys.len()
            || self.metrics.len() != expected_metrics.len()
            || self.present.len() != expected_labels.len()
            || self.exact.len() != expected_labels.len()
        {
            return Err(problem(
                "an index has entries outside the canonical catalog",
            ));
        }
        for (metric, &expected) in &expected_metrics {
            if self.metrics[metric].len() != expected {
                return Err(problem(format!("metric {metric} has extra postings")));
            }
        }
        let labels = expected_labels
            .into_iter()
            .map(|(name, values)| {
                let present_series: usize = values.values().sum();
                let group = &self.exact[name];
                if self.present[name].len() != present_series
                    || group.len() != values.len()
                    || values
                        .iter()
                        .any(|(&value, &count)| group[value].len() != count)
                {
                    return Err(problem(format!("label {name} has extra postings")));
                }
                Ok(LabelAudit {
                    name: name.to_owned(),
                    present_series,
                    distinct_values: values.len(),
                })
            })
            .collect::<Result<_>>()?;
        Ok(CatalogAudit {
            series: self.keys.len(),
            metrics: expected_metrics,
            labels,
        })
    }
}

fn problem(reason: impl Into<String>) -> Error {
    Error::corrupt("series catalog", 0, reason)
}
