mod config;
mod engine;
mod error;
mod time;
mod wire;

pub mod blocks;
pub mod ingest;
pub mod manifest;
pub mod query;
pub mod retention;
pub mod series;

pub use config::{Config, Policy};
pub use engine::{AppendReceipt, Engine, FlushPlan, FlushReceipt, Inspect, Snapshot};
pub use error::{Error, Result};
pub use ingest::{Input, Sample, Stamp};
pub use manifest::{Clock, FaultInjector, FaultPoint, SystemClock};
pub use query::{
    normalize_width as normalize_coarse_width, validate_width as validate_coarse_width, CoarsePart,
    CoarsePlan, CoarseResult, CoarseWindow, Coverage, Gap, PlannedCoarseWindow, Predicate,
    QueryOptions, QueryPlan, RawResult, Window, WindowResult, COARSE_120S, COARSE_300S,
    COARSE_WIDTHS,
};
pub use retention::{
    Decision, MaintenancePlan, MaintenanceReceipt, MaintenanceWork, PreparedMaintenance, Stop,
    TileProof,
};
pub use series::{Series, SeriesId, SeriesKey};
pub use time::{Span, FRAME_MS, TILE_MS};
