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

    pub(crate) fn raw_cursor<'a>(
        &self,
        block: &'a BlockRef,
        filter: Span,
        series: Option<&'a BTreeSet<SeriesId>>,
    ) -> Result<RawCursor<'a>> {
        let name = block.name();
        let path = self.dir.join(&name);
        let pages = Pages::open(&path, name, block, self.store, Kind::Raw)?;
        Ok(RawCursor {
            pages: Some(pages),
            block,
            filter,
            series,
            page: Vec::new(),
            index: 0,
            prior: None,
        })
    }

    pub fn walk_raw(
        &self,
        block: &BlockRef,
        mut visit: impl FnMut(Sample) -> Result<()>,
    ) -> Result<()> {
        let mut cursor = self.raw_cursor(block, block.span, None)?;
        while let Some(sample) = cursor.next_match()? {
            visit(sample)?;
        }
        Ok(())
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

/// Streams one raw block in canonical key order, decoding at most one page at
/// a time, so overlapping blocks can be fused without buffering whole blocks.
pub(crate) struct RawCursor<'a> {
    pages: Option<Pages>,
    block: &'a BlockRef,
    filter: Span,
    series: Option<&'a BTreeSet<SeriesId>>,
    page: Vec<Sample>,
    index: usize,
    prior: Option<(SeriesId, i64)>,
}

impl RawCursor<'_> {
    /// Returns the next sample inside the query filter, or `None` once the
    /// block is exhausted and its trailing digest has been verified.
    pub(crate) fn next_match(&mut self) -> Result<Option<Sample>> {
        loop {
            if self.index == self.page.len() && !self.refill()? {
                return Ok(None);
            }
            let sample = self.page[self.index];
            self.index += 1;
            if self.filter.contains(sample.time)
                && self.series.is_none_or(|ids| ids.contains(&sample.series))
            {
                return Ok(Some(sample));
            }
        }
    }

    fn refill(&mut self) -> Result<bool> {
        self.page.clear();
        self.index = 0;
        let page = match self.pages.as_mut() {
            Some(pages) => pages.next_page()?,
            None => return Ok(false),
        };
        let Some(page) = page else {
            if let Some(pages) = self.pages.take() {
                pages.finish()?;
            }
            return Ok(false);
        };
        let block = self.block;
        let mut prior = self.prior;
        let mut decoded = std::mem::take(&mut self.page);
        page.decode(|input| {
            let sample = Sample::decode(input)?;
            if prior.is_some_and(|key| key >= sample.key())
                || !block.span.contains(sample.time)
                || sample.stamp.batch_seq > block.source_sequence
            {
                return Err(input.bad("noncanonical or out-of-range raw sample"));
            }
            prior = Some(sample.key());
            decoded.push(sample);
            Ok(())
        })?;
        self.page = decoded;
        self.prior = prior;
        Ok(true)
    }
}
