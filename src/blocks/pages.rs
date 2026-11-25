use std::{
    fs::File,
    io::{BufReader, Read},
    path::Path,
};

use crate::{
    wire::{self, Checksum, Decode, MAX_FILE},
    Error, Result,
};

use super::{
    descriptor::{MAX_RECORDS, PAGE_ROWS},
    BlockRef, Kind,
};

pub(super) const MAGIC: &[u8; 8] = b"STSBLOCK";
pub(super) const V1: u32 = 1;
const MAX_PAGE_BYTES: usize = PAGE_ROWS * 64;
const HEADER_BYTES: usize = 61;
const FOOTER_BYTES: usize = 8;

pub(super) struct Pages {
    input: BufReader<File>,
    path: String,
    body_bytes: u64,
    offset: u64,
    header: Header,
    expected_digest: u64,
    checksum: Checksum,
    pages_read: usize,
    rows_read: usize,
}

struct Header {
    rows: usize,
    pages: usize,
}

pub(super) struct Page {
    data: Vec<u8>,
    file: String,
    offset: u64,
    expected_rows: usize,
}

impl Pages {
    pub fn open(
        path: &Path,
        name: String,
        reference: &BlockRef,
        store: u64,
        expected: Kind,
    ) -> Result<Self> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Err(Error::corrupt(&name, 0, "referenced block is missing"));
            }
            Err(err) => return Err(Error::io("open referenced block", path, err)),
        };
        let meta = file
            .metadata()
            .map_err(|err| Error::io("stat referenced block", path, err))?;
        let bytes = meta.len();
        if !meta.is_file()
            || bytes != reference.bytes
            || bytes > MAX_FILE as u64
            || bytes < (HEADER_BYTES + FOOTER_BYTES) as u64
        {
            return Err(Error::corrupt(&name, 0, "manifest and block sizes differ"));
        }
        let mut input = BufReader::new(file);
        let mut bytes = [0; HEADER_BYTES];
        read_record(&mut input, &mut bytes, &name, 0)?;
        let mut checksum = Checksum::new();
        checksum.update(&bytes);
        let header = decode_header(&name, &bytes, reference, store, expected)?;

        Ok(Self {
            input,
            path: name,
            body_bytes: reference.bytes - FOOTER_BYTES as u64,
            offset: HEADER_BYTES as u64,
            header,
            expected_digest: reference.digest,
            checksum,
            pages_read: 0,
            rows_read: 0,
        })
    }

    pub fn next_page(&mut self) -> Result<Option<Page>> {
        if self.pages_read == self.header.pages {
            return Ok(None);
        }
        let mut length = [0u8; 4];
        self.read_body(&mut length)?;
        let length = u32::from_le_bytes(length) as usize;
        if !(4 + FOOTER_BYTES..=MAX_PAGE_BYTES).contains(&length) {
            return Err(Error::corrupt(
                &self.path,
                self.offset,
                "block page size outside supported domain",
            ));
        }
        let offset = self.offset;
        let mut data = vec![0; length];
        self.read_body(&mut data)?;
        let checked = wire::checked_body(&data, &self.path)
            .map_err(|_| Error::corrupt(&self.path, offset, "block page checksum mismatch"))?;
        data.truncate(checked.len());

        let expected_rows = (self.header.rows - self.rows_read).min(PAGE_ROWS);
        self.pages_read += 1;
        self.rows_read += expected_rows;
        Ok(Some(Page {
            data,
            file: self.path.clone(),
            offset,
            expected_rows,
        }))
    }

    pub fn finish(mut self) -> Result<()> {
        if self.offset != self.body_bytes
            || self.rows_read != self.header.rows
            || self.pages_read != self.header.pages
        {
            return Err(Error::corrupt(
                &self.path,
                self.offset,
                "block has missing data or trailing body bytes",
            ));
        }
        let mut footer = [0u8; FOOTER_BYTES];
        read_record(&mut self.input, &mut footer, &self.path, self.offset)?;
        let stored = u64::from_le_bytes(footer);
        if stored != self.expected_digest || stored != self.checksum.value() {
            return Err(Error::corrupt(
                &self.path,
                self.offset,
                "block digest differs from manifest or payload",
            ));
        }
        let mut extra = [0u8; 1];
        if self
            .input
            .read(&mut extra)
            .map_err(|err| Error::io("read block footer", Path::new(&self.path), err))?
            != 0
        {
            return Err(Error::corrupt(
                &self.path,
                self.offset + FOOTER_BYTES as u64,
                "unexpected trailing bytes",
            ));
        }
        Ok(())
    }

    fn read_body(&mut self, bytes: &mut [u8]) -> Result<()> {
        if self.body_bytes.saturating_sub(self.offset) < bytes.len() as u64 {
            return Err(Error::corrupt(
                &self.path,
                self.offset,
                "page extends beyond the block body",
            ));
        }
        read_record(&mut self.input, bytes, &self.path, self.offset)?;
        self.checksum.update(bytes);
        self.offset += bytes.len() as u64;
        Ok(())
    }
}

impl Page {
    pub fn decode(&self, mut record: impl FnMut(&mut Decode<'_>) -> Result<()>) -> Result<()> {
        let mut page = Decode::new(&self.data, &self.file, self.offset);
        let rows = page.count(PAGE_ROWS)?;
        if rows != self.expected_rows || rows == 0 {
            return Err(page.bad("noncanonical page size"));
        }
        for _ in 0..rows {
            record(&mut page)?;
        }
        page.end()
    }
}

fn decode_header(
    name: &str,
    bytes: &[u8],
    reference: &BlockRef,
    store: u64,
    expected: Kind,
) -> Result<Header> {
    let mut input = Decode::new(bytes, name, 0);
    input.magic(MAGIC)?;
    if input.u32()? != V1
        || input.u64()? != store
        || input.u64()? != reference.id
        || Kind::decode(&mut input)? != expected
        || expected != reference.kind
        || input.span()? != reference.span
        || input.u64()? != reference.source_sequence
    {
        return Err(input.bad("block header differs from manifest descriptor"));
    }
    let rows = input.count(MAX_RECORDS)?;
    let pages = input.count(MAX_RECORDS / PAGE_ROWS + 1)?;
    if rows != reference.rows || pages != reference.pages {
        return Err(input.bad("block row or page count differs from manifest"));
    }
    input.end()?;
    Ok(Header { rows, pages })
}

fn read_record(input: &mut impl Read, bytes: &mut [u8], file: &str, offset: u64) -> Result<()> {
    match input.read_exact(bytes) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => Err(Error::corrupt(
            file,
            offset,
            "unexpected end of physical block",
        )),
        Err(err) => Err(Error::io("read block bytes", Path::new(file), err)),
    }
}
