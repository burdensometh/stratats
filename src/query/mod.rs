mod coverage;
mod executor;
mod layout;
mod merge;
mod pages;

pub use crate::series::Predicate;
pub use coverage::{
    Coverage, CoverageSpan, QueryOptions, RawResult, ReadEvidence, Window, WindowResult,
};
pub(crate) use executor::{explain, raw, windows};
pub use layout::{Gap, PlannedBucket, QueryPlan};
pub(crate) use merge::merge_raw;
pub use pages::{PageToken, Paging, WindowPage};
pub(crate) use pages::PageSession;
