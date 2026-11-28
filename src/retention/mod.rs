mod plan;
mod receipt;
mod rollup;
mod work;

pub(crate) use plan::plan_tick;
pub use plan::{ClassDecision, Decision, MaintenancePlan, MaintenanceReceipt, Stop};
pub use receipt::DurableMaintenance;
pub(crate) use rollup::compute_rollup;
pub use work::{MaintenanceWork, PreparedMaintenance, TilePlan, TileProof};

pub(crate) fn class_name_valid(name: &str) -> bool {
    name.len() <= 64
        && name
            .bytes()
            .all(|byte| byte == b'_' || byte.is_ascii_alphanumeric())
}
