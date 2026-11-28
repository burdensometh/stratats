use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

use super::{
    descriptor::{self, MAX_RECORDS, PAGE_ROWS},
    pages::{Pages, MAGIC, V1},
    sink::BlockSink,
    BlockId, BlockRef, Bucket, Kind,
};
use crate::{
    wire::{self, Decode, Encode},
    Error, Result, Sample, SeriesId, Span, FRAME_MS, TILE_MS,
};

#[derive(Clone, Debug)]
pub(crate) struct BlockFiles {
    dir: PathBuf,
    store: u64,
}

impl BlockFiles {
    pub fn new(dir: &Path, store: u64) -> Self {
        Self {
            dir: dir.to_path_buf(),
            store,
        }
    }

    pub fn write_raw(&self, id: BlockId, rows: &[Sample], highest: u64) -> Result<BlockRef> {
        let low = rows
            .iter()
            .map(|sample| sample.time)
            .min()
            .ok_or_else(|| Error::Invalid("empty raw block".to_owned()))?;
        let high = rows.iter().map(|sample| sample.time + 1).max().unwrap();
        let span = Span::new(low, high)?;
        if rows.windows(2).any(|pair| pair[0].key() >= pair[1].key())
            || rows.iter().any(|sample| sample.stamp.batch_seq > highest)
        {
            return Err(Error::Invalid(
                "raw block is not a canonical frozen prefix".to_owned(),
            ));
        }

        self.write(
            id,
            Kind::Raw,
            span,
            highest,
            Vec::new(),
            rows,
            |sample, page| sample.encode(page),
        )
    }

    pub fn write_rollup(
        &self,
        id: BlockId,
        coverage: Span,
        through: u64,
        sources: Vec<BlockId>,
        rows: &[Bucket],
    ) -> Result<BlockRef> {
        if !coverage.aligned(TILE_MS)
            || rows.windows(2).any(|pair| pair[0].key() >= pair[1].key())
            || rows
                .iter()
                .any(|row| !coverage.contains(row.start) || row.stats.count == 0)
        {
            return Err(Error::Invalid(
                "rollup coverage or bucket order is invalid".to_owned(),
            ));
        }
        self.write(
            id,
            Kind::Rollup,
            coverage,
            through,
            sources,
            rows,
            |bucket, page| bucket.encode(page),
        )
    }

    /// Replace a group of overlapping raw blocks with their canonical winners.
    /// The new block keeps every `(series, millisecond)` winner together with
    /// its original write stamp, so later head or block writes with a newer
    /// stamp continue to shadow these rows.
    pub fn write_compacted(
        &self,
        id: BlockId,
        span: Span,
        through: u64,
        sources: Vec<BlockId>,
        rows: &[Sample],
    ) -> Result<BlockRef> {
        if span.validate().is_err()
            || through == 0
            || sources.is_empty()
            || sources.iter().any(|source| *source == 0 || *source >= id)
            || sources.windows(2).any(|pair| pair[0] >= pair[1])
            || rows.is_empty()
            || rows.windows(2).any(|pair| pair[0].key() >= pair[1].key())
            || rows
                .iter()
                .any(|sample| !span.contains(sample.time) || sample.stamp.batch_seq > through)
        {
            return Err(Error::Invalid(
                "compacted raw block is not a canonical winner set".to_owned(),
            ));
        }
        self.write(
            id,
            Kind::Raw,
            span,
            through,
            sources,
            rows,
            |sample, page| sample.encode(page),
        )
    }

    pub fn next_id(&self) -> Result<BlockId> {
        let latest = self
            .inventory()?
            .iter()
            .map(|(_, id)| *id)
            .max()
            .unwrap_or(0);
        latest.checked_add(1).ok_or(Error::Limit("block ID"))
    }

    pub fn inventory(&self) -> Result<Vec<(Kind, BlockId)>> {
        let scan = fs::read_dir(&self.dir)
            .map_err(|err| Error::io("list database blocks", &self.dir, err))?;
        let mut found = Vec::new();
        for item in scan {
            let entry = item.map_err(|err| Error::io("list database entry", &self.dir, err))?;
            if let Some(block) = entry.file_name().to_str().and_then(descriptor::from_name) {
                found.push(block);
            }
        }
        found.sort_unstable_by_key(|(_, id)| *id);
        Ok(found)
    }

    pub fn unlink_retired(&self, kind: Kind, id: BlockId) -> Result<bool> {
        let path = self.dir.join(descriptor::name(kind, id));
        match fs::remove_file(&path) {
            Ok(()) => {
                wire::sync_dir(&self.dir)?;
                Ok(true)
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(Error::io("unlink retired block", &path, err)),
        }
    }

    pub fn open_cursor(
        &self,
        block: &BlockRef,
        span: Span,
        series: Option<&BTreeSet<SeriesId>>,
    ) -> Result<RawRead> {
        let mut result = RawRead::default();
        self.walk_raw(block, |sample| {
            if span.contains(sample.time) && series.is_none_or(|ids| ids.contains(&sample.series)) {
                result.rows.push(sample);
            }
            Ok(())
        })?;
        result.pages = block.pages;
        result.bytes = block.bytes;
        Ok(result)
    }

    pub fn walk_raw(
        &self,
        block: &BlockRef,
        mut visit: impl FnMut(Sample) -> Result<()>,
    ) -> Result<()> {
        let mut prior = None;
        self.read(block, Kind::Raw, |input| {
            let sample = Sample::decode(input)?;
            if prior.is_some_and(|key| key >= sample.key())
                || !block.span.contains(sample.time)
                || sample.stamp.batch_seq > block.source_sequence
            {
                return Err(input.bad("noncanonical or out-of-range raw sample"));
            }
            prior = Some(sample.key());
            visit(sample)
        })
    }

    pub fn read_rollup(&self, block: &BlockRef) -> Result<Vec<Bucket>> {
        let mut rows = Vec::new();
        self.walk_rollup(block, |bucket| {
            rows.push(bucket);
            Ok(())
        })?;
        Ok(rows)
    }

    pub fn walk_rollup(
        &self,
        block: &BlockRef,
        mut visit: impl FnMut(Bucket) -> Result<()>,
    ) -> Result<()> {
        let mut previous = None;
        self.read(block, Kind::Rollup, |input| {
            let bucket = Bucket::decode(input)?;
            if !block.span.aligned(TILE_MS)
                || bucket.start.rem_euclid(FRAME_MS) != 0
                || !block.span.contains(bucket.start)
                || previous.is_some_and(|prior| prior >= bucket.key())
            {
                return Err(input.bad("noncanonical or out-of-range bucket"));
            }
            previous = Some(bucket.key());
            visit(bucket)
        })
    }

    fn write<T>(
        &self,
        id: BlockId,
        kind: Kind,
        span: Span,
        source_sequence: u64,
        source_blocks: Vec<BlockId>,
        rows: &[T],
        pack: impl Fn(&T, &mut Encode),
    ) -> Result<BlockRef> {
        if rows.len() > MAX_RECORDS || source_blocks.len() > descriptor::MAX_BLOCKS {
            return Err(Error::Limit("block rows or provenance"));
        }
        let pages = rows.len().div_ceil(PAGE_ROWS);
        let mut out = Encode::default();
        out.bytes(MAGIC);
        out.u32(V1);
        out.u64(self.store);
        out.u64(id);
        kind.encode(&mut out);
        out.span(span);
        out.u64(source_sequence);
        out.count(rows.len())?;
        out.count(pages)?;
        let mut sink = BlockSink::create(&self.dir, descriptor::name(kind, id))?;
        sink.body(&out.take())?;
        for page in rows.chunks(PAGE_ROWS) {
            let mut encoded = Encode::default();
            encoded.count(page.len())?;
            for row in page {
                pack(row, &mut encoded);
            }
            sink.page(&encoded.sealed())?;
        }
        let sealed = sink.seal()?;
        Ok(BlockRef {
            id,
            kind,
            span,
            rows: rows.len(),
            pages,
            source_sequence,
            bytes: sealed.bytes,
            digest: sealed.digest,
            source_blocks,
        })
    }

    fn read(
        &self,
        block: &BlockRef,
        expected: Kind,
        mut record: impl FnMut(&mut Decode<'_>) -> Result<()>,
    ) -> Result<()> {
        let name = block.name();
        let path = self.dir.join(&name);
        let mut pages = Pages::open(&path, name, block, self.store, expected)?;
        while let Some(page) = pages.next_page()? {
            page.decode(&mut record)?;
        }
        pages.finish()
    }
}

#[derive(Debug, Default)]
pub(crate) struct RawRead {
    pub rows: Vec<Sample>,
    pub pages: usize,
    pub bytes: u64,
}
