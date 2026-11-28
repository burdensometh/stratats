use std::collections::BTreeMap;

use super::Sample;
use crate::{time::floor, SeriesId, Span, TILE_MS};

#[derive(Debug, Clone, Default)]
pub(crate) struct Head {
    rows: BTreeMap<(SeriesId, i64), Sample>,
    touches: BTreeMap<i64, u64>,
}

impl Head {
    pub fn insert(&mut self, sample: Sample) {
        let tile = floor(sample.time, TILE_MS);
        let stamp = sample.stamp.batch_seq;
        self.touches
            .entry(tile)
            .and_modify(|previous| *previous = (*previous).max(stamp))
            .or_insert(stamp);
        let entry = self.rows.entry(sample.key()).or_insert(sample);
        if entry.stamp < sample.stamp {
            *entry = sample;
        }
    }

    pub fn get_series(&self, id: SeriesId, span: Span) -> impl Iterator<Item = Sample> + '_ {
        self.rows
            .range((id, span.start)..(id, span.end))
            .map(|(_, sample)| *sample)
    }

    pub fn all(&self) -> impl Iterator<Item = Sample> + '_ {
        self.rows.values().copied()
    }

    pub fn discard_through(&mut self, sequence: u64) {
        self.rows
            .retain(|_, sample| sample.stamp.batch_seq > sequence);
        self.touches.retain(|_, touch| *touch > sequence);
    }

    pub fn discard_before(&mut self, floor: i64) {
        self.rows.retain(|(_, time), _| *time >= floor);
        self.touches = self.touches.split_off(&floor);
    }

    pub fn last_touch(&self, span: Span) -> u64 {
        self.touches
            .range(span.start..span.end)
            .map(|(_, sequence)| *sequence)
            .max()
            .unwrap_or(0)
    }

    /// Drop write-head rows hidden by a retraction of `span` for `series`.
    ///
    /// Blocks are immutable and filtered at read time, but the head is live
    /// state and should not carry withdrawn rows into a later flush.
    pub fn retract(&mut self, series: &[SeriesId], span: Span, through: u64) {
        self.rows.retain(|(id, time), sample| {
            !(span.contains(*time)) || !series.contains(id) || sample.stamp.batch_seq > through
        });
    }
}
