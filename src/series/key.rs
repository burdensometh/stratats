use crate::{
    wire::{Decode, Encode},
    Error, Result,
};

pub type SeriesId = u64;
pub(crate) const MAX_LABELS: usize = 32;
const MAX_NAME: usize = 64;
pub(crate) const MAX_LABEL_VALUE: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SeriesKey {
    metric: String,
    labels: Vec<(String, String)>,
}

impl SeriesKey {
    pub fn new(metric: impl Into<String>, mut labels: Vec<(String, String)>) -> Result<Self> {
        let metric = metric.into();
        if !valid_name(&metric) || labels.len() > MAX_LABELS {
            return Err(Error::Invalid(
                "invalid metric name or label count".to_owned(),
            ));
        }
        for (name, value) in &labels {
            if !valid_name(name) || value.len() > MAX_LABEL_VALUE {
                return Err(Error::Invalid(format!("invalid label {name:?}")));
            }
        }
        labels.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        if labels.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            return Err(Error::Invalid(
                "label name occurs more than once".to_owned(),
            ));
        }
        Ok(Self { metric, labels })
    }

    pub fn metric(&self) -> &str {
        &self.metric
    }
    pub fn labels(&self) -> &[(String, String)] {
        &self.labels
    }

    pub fn value(&self, name: &str) -> Option<&str> {
        let at = self
            .labels
            .binary_search_by(|label| label.0.as_str().cmp(name))
            .ok()?;
        Some(self.labels[at].1.as_str())
    }

    pub(crate) fn encode(&self, wire: &mut Encode) -> Result<()> {
        wire.str(&self.metric)?;
        wire.count(self.labels.len())?;
        for (key, value) in &self.labels {
            wire.str(key)?;
            wire.str(value)?;
        }
        Ok(())
    }

    pub(crate) fn decode(wire: &mut Decode<'_>) -> Result<Self> {
        let metric = wire.str(MAX_NAME)?;
        let mut labels: Vec<(String, String)> = Vec::new();
        for _ in 0..wire.count(MAX_LABELS)? {
            let key = wire.str(MAX_NAME)?;
            let value = wire.str(MAX_LABEL_VALUE)?;
            if labels.last().is_some_and(|previous| previous.0 >= key) {
                return Err(wire.bad("labels must be in canonical key order"));
            }
            labels.push((key, value));
        }
        Self::new(metric, labels).map_err(|err| wire.bad(err.to_string()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Series {
    pub id: SeriesId,
    pub key: SeriesKey,
}

impl Series {
    pub(crate) fn encode(&self, wire: &mut Encode) -> Result<()> {
        wire.u64(self.id);
        self.key.encode(wire)
    }

    pub(crate) fn decode(wire: &mut Decode<'_>) -> Result<Self> {
        let id = wire.u64()?;
        if id == 0 {
            return Err(wire.bad("series ID must be positive"));
        }
        Ok(Self {
            id,
            key: SeriesKey::decode(wire)?,
        })
    }
}

fn valid_name(value: &str) -> bool {
    let mut bytes = value.bytes();
    value.len() <= MAX_NAME
        && bytes
            .next()
            .is_some_and(|first| first == b'_' || first.is_ascii_alphabetic())
        && bytes.all(|byte| byte == b'_' || byte.is_ascii_alphanumeric())
}
