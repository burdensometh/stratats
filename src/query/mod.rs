mod coarse;
mod coverage;
mod executor;
mod layout;
mod merge;

pub use crate::series::Predicate;
pub(crate) use coarse::{coarse, explain as explain_coarse};
pub use coarse::{
    normalize_width, validate_width, CoarsePart, CoarsePlan, CoarseResult, CoarseWindow,
    PlannedCoarseWindow, COARSE_120S, COARSE_300S, COARSE_WIDTHS,
};
pub use coverage::{
    Coverage, CoverageSpan, QueryOptions, RawResult, ReadEvidence, Window, WindowResult,
};
pub(crate) use executor::{explain, raw, windows};
pub use layout::{Gap, PlannedBucket, QueryPlan};
pub(crate) use merge::merge_raw;
