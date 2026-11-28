mod audit;
mod catalog;
mod key;

pub use audit::{CatalogAudit, LabelAudit};
pub use catalog::Catalog;
pub(crate) use catalog::Limits;
pub use key::{Series, SeriesId, SeriesKey};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Predicate {
    Equal(String, String),
    NotEqual(String, String),
    Exists(String),
    Missing(String),
}

impl Predicate {
    pub fn matches(&self, entry: &SeriesKey) -> bool {
        match self {
            Self::Equal(name, value) => entry.value(name) == Some(value),
            Self::NotEqual(name, value) => entry.value(name).is_some_and(|actual| actual != value),
            Self::Exists(name) => entry.value(name).is_some(),
            Self::Missing(name) => entry.value(name).is_none(),
        }
    }
}
