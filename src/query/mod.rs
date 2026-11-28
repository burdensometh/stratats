mod coverage;
mod executor;
mod layout;
mod merge;

pub use crate::series::Predicate;
pub use coverage::{
    Coverage, CoverageSpan, QueryOptions, RawResult, ReadEvidence, Window, WindowResult,
};
pub(crate) use executor::{explain, raw, windows};
pub use layout::{Gap, PlannedBucket, QueryPlan};
pub(crate) use merge::{merge_blocks, merge_raw};
