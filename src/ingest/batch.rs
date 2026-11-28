use std::collections::BTreeSet;

use crate::{
    series::{Catalog, Series},
    time::sample_time,
    wire::{Decode, Encode},
    Error, Result, SeriesId, SeriesKey,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Input {
    pub series: SeriesKey,
    pub time: i64,
    pub value: i64,
}

impl Input {
    pub fn new(series: SeriesKey, time: i64, value: i64) -> Self {
        Self {
            series,
            time,
            value,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Stamp {
    pub batch_seq: u64,
    pub ordinal: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sample {
    pub series: SeriesId,
    pub time: i64,
    pub value: i64,
    pub stamp: Stamp,
}

impl Sample {
    pub fn key(self) -> (SeriesId, i64) {
        (self.series, self.time)
    }

    pub(crate) fn encode(self, wire: &mut Encode) {
        wire.u64(self.series);
        wire.i64(self.time);
        wire.i64(self.value);
        wire.u64(self.stamp.batch_seq);
        wire.u32(self.stamp.ordinal);
    }

    pub(crate) fn decode(wire: &mut Decode<'_>) -> Result<Self> {
        let series = wire.u64()?;
        let time = wire.i64()?;
        let value = wire.i64()?;
        let batch_seq = wire.u64()?;
        let ordinal = wire.u32()?;
        if series == 0 || batch_seq == 0 || ordinal >= 65_536 {
            return Err(wire.bad("invalid sample identity"));
        }
        sample_time(time).map_err(|err| wire.bad(err.to_string()))?;
        Ok(Self {
            series,
            time,
            value,
            stamp: Stamp { batch_seq, ordinal },
        })
    }
}

pub(crate) struct Batch {
    pub sequence: u64,
    pub catalog: Vec<Series>,
    pub samples: Vec<Sample>,
}

impl Batch {
    pub fn new(
        sequence: u64,
        inputs: Vec<Input>,
        catalog: &Catalog,
        floor: i64,
        limits: (usize, usize),
    ) -> Result<Self> {
        Self::check(&inputs, floor, limits)?;
        let (ids, additions) = catalog
            .resolve_or_allocate(inputs.iter().map(|input| input.series.clone()), limits.1)?;
        let samples = ids
            .into_iter()
            .zip(inputs)
            .enumerate()
            .map(|(i, (series, input))| Sample {
                series,
                time: input.time,
                value: input.value,
                stamp: Stamp {
                    batch_seq: sequence,
                    ordinal: i as u32,
                },
            })
            .collect();
        Ok(Self {
            sequence,
            catalog: additions,
            samples,
        })
    }

    /// Validates a whole input batch against the append rules. Any violation
    /// rejects the entire batch before anything is resolved or written.
    pub fn check(inputs: &[Input], floor: i64, limits: (usize, usize)) -> Result<()> {
        if inputs.is_empty() || inputs.len() > limits.0 {
            return Err(Error::Limit("batch samples"));
        }
        for input in inputs {
            sample_time(input.time)?;
            if input.time < floor {
                return Err(Error::TooLate {
                    time: input.time,
                    floor,
                });
            }
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut wire = Encode::default();
        wire.u64(self.sequence);
        wire.count(self.catalog.len())?;
        for series in &self.catalog {
            series.encode(&mut wire)?;
        }
        wire.count(self.samples.len())?;
        for sample in &self.samples {
            sample.encode(&mut wire);
        }
        Ok(wire.take())
    }

    pub fn decode(bytes: &[u8], file: &str, offset: u64) -> Result<Self> {
        let mut wire = Decode::new(bytes, file, offset);
        let sequence = wire.u64()?;
        let mut catalog = Vec::new();
        for _ in 0..wire.count(65_536)? {
            catalog.push(Series::decode(&mut wire)?);
        }
        let count = wire.count(65_536)?;
        if sequence == 0 || count == 0 || catalog.len() > count {
            return Err(wire.bad("invalid batch size or sequence"));
        }
        let mut samples = Vec::new();
        for ordinal in 0..count {
            let sample = Sample::decode(&mut wire)?;
            if sample.stamp.batch_seq != sequence || sample.stamp.ordinal != ordinal as u32 {
                return Err(wire.bad("invalid sample ordinal or sequence"));
            }
            samples.push(sample);
        }
        wire.end()?;
        Ok(Self {
            sequence,
            catalog,
            samples,
        })
    }

    pub fn validate_replay(
        &self,
        catalog: &Catalog,
        history_start: i64,
        file: &str,
        offset: u64,
    ) -> Result<()> {
        let mut highest = catalog.highest();
        let mut keys = BTreeSet::new();
        let listed: BTreeSet<_> = self.samples.iter().map(|sample| sample.series).collect();
        for series in &self.catalog {
            if highest.checked_add(1) != Some(series.id)
                || catalog.id(&series.key).is_some()
                || !keys.insert(&series.key)
                || !listed.contains(&series.id)
            {
                return Err(Error::corrupt(file, offset, "inconsistent batch catalog"));
            }
            highest = series.id;
        }
        if self
            .samples
            .iter()
            .any(|sample| sample.series > highest || sample.time < history_start)
        {
            return Err(Error::corrupt(
                file,
                offset,
                "batch sample lacks valid series or history time",
            ));
        }
        Ok(())
    }
}
