mod coverage;
mod executor;
mod layout;
mod merge;

pub use crate::series::Predicate;
pub use coverage::{
    ActivityResult, Coverage, CoverageSpan, QueryOptions, RawResult, ReadEvidence, ValueActivity,
    Window, WindowResult,
};
pub(crate) use executor::{activity, explain, raw, windows};
pub use layout::{Gap, PlannedBucket, QueryPlan};
pub(crate) use merge::merge_raw;
