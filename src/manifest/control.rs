use std::time::{SystemTime, UNIX_EPOCH};

use crate::Result;

pub trait Clock: Send + Sync {
    fn now_ms(&self) -> i64;
}

#[derive(Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        match SystemTime::now().duration_since(UNIX_EPOCH) {
            Ok(elapsed) => i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX),
            Err(early) => -i64::try_from(early.duration().as_millis()).unwrap_or(i64::MAX),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultPoint {
    AfterWalSync,
    AfterBlockSync,
    AfterCatalogPrepare,
    BeforeCurrent,
    AfterCurrent,
    BeforeWalTrim,
    BeforeUnlink,
}

impl FaultPoint {
    pub fn name(self) -> &'static str {
        match self {
            Self::AfterWalSync => "after_wal_sync",
            Self::AfterBlockSync => "after_block_sync",
            Self::AfterCatalogPrepare => "after_catalog_prepare",
            Self::BeforeCurrent => "before_current",
            Self::AfterCurrent => "after_current",
            Self::BeforeWalTrim => "before_wal_trim",
            Self::BeforeUnlink => "before_unlink",
        }
    }
}

pub trait FaultInjector: Send + Sync {
    fn hit(&self, point: FaultPoint) -> Result<()>;
}

#[derive(Default)]
pub struct NoFault;

impl FaultInjector for NoFault {
    fn hit(&self, _: FaultPoint) -> Result<()> {
        Ok(())
    }
}
