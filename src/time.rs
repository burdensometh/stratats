use crate::{Error, Result};

pub const FRAME_MS: i64 = 10_000;
pub const TILE_MS: i64 = 60_000;
pub const LOW_TIME: i64 = -8_000_000_000_000_000;
pub const HIGH_TIME: i64 = 8_000_000_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Span {
    pub start: i64,
    pub end: i64,
}

impl Span {
    pub fn new(start: i64, end: i64) -> Result<Self> {
        if (LOW_TIME..=HIGH_TIME).contains(&start)
            && (LOW_TIME..=HIGH_TIME).contains(&end)
            && start < end
        {
            Ok(Self { start, end })
        } else {
            Err(Error::Invalid(format!(
                "invalid half-open span [{start},{end})"
            )))
        }
    }

    pub fn contains(self, time: i64) -> bool {
        self.start <= time && time < self.end
    }

    pub fn covers(self, other: Self) -> bool {
        self.start <= other.start && other.end <= self.end
    }

    pub fn overlaps(self, other: Self) -> bool {
        self.start < other.end && other.start < self.end
    }

    pub fn intersect(self, other: Self) -> Option<Self> {
        let start = self.start.max(other.start);
        let end = self.end.min(other.end);
        (start < end).then_some(Self { start, end })
    }

    pub fn aligned(self, width: i64) -> bool {
        self.start.rem_euclid(width) == 0 && self.end.rem_euclid(width) == 0
    }

    pub(crate) fn validate(self) -> Result<()> {
        Self::new(self.start, self.end).map(|_| ())
    }
}

pub(crate) fn floor(time: i64, width: i64) -> i64 {
    time.div_euclid(width) * width
}

pub(crate) fn sample_time(time: i64) -> Result<()> {
    if (LOW_TIME..HIGH_TIME).contains(&time) {
        Ok(())
    } else {
        Err(Error::Invalid(
            "sample time lies outside the supported domain".to_owned(),
        ))
    }
}

pub(crate) fn advance_bounded(from: i64, target: i64, units: usize) -> i64 {
    target.min(from + (units as i64) * TILE_MS).max(from)
}

pub(crate) fn retention_floor(now: i64, age: i64) -> i64 {
    floor(
        (i128::from(now) - i128::from(age))
            .clamp(i128::from(LOW_TIME + TILE_MS), i128::from(HIGH_TIME)) as i64,
        TILE_MS,
    )
}
