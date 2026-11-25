use crate::{
    wire::{Decode, Encode},
    Error, Result, SeriesId,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Statistics {
    pub count: u64,
    pub sum: i128,
    pub min: Option<i64>,
    pub max: Option<i64>,
}

impl Statistics {
    pub fn add(&mut self, value: i64) -> Result<()> {
        self.merge(Self {
            count: 1,
            sum: value.into(),
            min: Some(value),
            max: Some(value),
        })
    }

    pub fn merge(&mut self, item: Self) -> Result<()> {
        if let (Some(low), Some(high)) = (item.min, item.max) {
            let count = self
                .count
                .checked_add(item.count)
                .ok_or(Error::Limit("bucket count"))?;
            let sum = self
                .sum
                .checked_add(item.sum)
                .ok_or(Error::Limit("bucket sum"))?;
            self.count = count;
            self.sum = sum;
            self.min = Some(self.min.map_or(low, |value| value.min(low)));
            self.max = Some(self.max.map_or(high, |value| value.max(high)));
        }
        Ok(())
    }

    fn encode(self, out: &mut Encode) {
        out.u64(self.count);
        out.i128(self.sum);
        out.i64(self.min.unwrap_or(0));
        out.i64(self.max.unwrap_or(0));
    }

    fn decode(input: &mut Decode<'_>) -> Result<Self> {
        let count = input.u64()?;
        let sum = input.i128()?;
        let min = input.i64()?;
        let max = input.i64()?;
        if count == 0
            || min > max
            || sum < i128::from(min) * i128::from(count)
            || sum > i128::from(max) * i128::from(count)
        {
            return Err(input.bad("invalid bucket statistics"));
        }
        Ok(Self {
            count,
            sum,
            min: Some(min),
            max: Some(max),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bucket {
    pub series: SeriesId,
    pub start: i64,
    pub stats: Statistics,
}

impl Bucket {
    pub fn key(self) -> (SeriesId, i64) {
        (self.series, self.start)
    }

    pub(crate) fn encode(self, out: &mut Encode) {
        out.u64(self.series);
        out.i64(self.start);
        self.stats.encode(out);
    }

    pub(crate) fn decode(input: &mut Decode<'_>) -> Result<Self> {
        let series = input.u64()?;
        let start = input.i64()?;
        let stats = Statistics::decode(input)?;
        if series == 0 {
            return Err(input.bad("invalid bucket series"));
        }
        Ok(Self {
            series,
            start,
            stats,
        })
    }
}
