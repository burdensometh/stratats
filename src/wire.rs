use std::{
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::Path,
};

use crate::{Error, Result, Span};

pub(crate) const MAX_FILE: usize = 512 * 1024 * 1024;
pub(crate) const MAX_FRAME: usize = 16 * 1024 * 1024;
const FNV_OFFSET: u64 = 0xcbf29ce484222325;
const FNV_PRIME: u64 = 0x100000001b3;

pub(crate) struct Checksum(u64);

impl Checksum {
    pub fn new() -> Self {
        Self(FNV_OFFSET)
    }

    pub fn update(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = (self.0 ^ u64::from(*byte)).wrapping_mul(FNV_PRIME);
        }
    }

    pub fn value(&self) -> u64 {
        self.0
    }
}

pub(crate) fn checksum(bytes: &[u8]) -> u64 {
    let mut result = Checksum::new();
    result.update(bytes);
    result.value()
}

pub(crate) fn checked_body<'a>(bytes: &'a [u8], file: &str) -> Result<&'a [u8]> {
    if bytes.len() < 8 {
        return Err(Error::corrupt(file, 0, "missing checksum"));
    }
    let (body, footer) = bytes.split_at(bytes.len() - 8);
    let digest = u64::from_le_bytes(footer.try_into().expect("fixed width checksum"));
    if checksum(body) != digest {
        return Err(Error::corrupt(file, body.len() as u64, "checksum mismatch"));
    }
    Ok(body)
}

pub(crate) fn bounded_read(path: &Path, max: usize) -> Result<Vec<u8>> {
    let file = File::open(path).map_err(|err| Error::io("open", path, err))?;
    let length = file
        .metadata()
        .map_err(|err| Error::io("stat", path, err))?
        .len();
    if length > max as u64 {
        return Err(Error::Limit("file bytes"));
    }
    let mut bytes = Vec::with_capacity(length as usize);
    file.take(max as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|err| Error::io("read", path, err))?;
    if bytes.len() > max {
        return Err(Error::Limit("file bytes"));
    }
    Ok(bytes)
}

pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(|err| Error::io("sync directory", path, err))
}

pub(crate) fn install(dir: &Path, name: &str, temporary: &str, bytes: &[u8]) -> Result<()> {
    let staged = dir.join(temporary);
    let final_path = dir.join(name);
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&staged)
        .map_err(|err| Error::io("open temporary file", &staged, err))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|err| Error::io("write and sync", &staged, err))?;
    drop(file);
    fs::rename(&staged, &final_path).map_err(|err| Error::io("install", &final_path, err))?;
    sync_dir(dir)
}

#[derive(Default)]
pub(crate) struct Encode(Vec<u8>);

impl Encode {
    pub fn bytes(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }
    pub fn byte(&mut self, value: u8) {
        self.0.push(value);
    }
    pub fn u32(&mut self, value: u32) {
        self.bytes(&value.to_le_bytes());
    }
    pub fn u64(&mut self, value: u64) {
        self.bytes(&value.to_le_bytes());
    }
    pub fn i64(&mut self, value: i64) {
        self.bytes(&value.to_le_bytes());
    }
    pub fn i128(&mut self, value: i128) {
        self.bytes(&value.to_le_bytes());
    }
    pub fn count(&mut self, value: usize) -> Result<()> {
        self.u32(
            value
                .try_into()
                .map_err(|_| Error::Limit("encoded count"))?,
        );
        Ok(())
    }
    pub fn str(&mut self, value: &str) -> Result<()> {
        self.count(value.len())?;
        self.bytes(value.as_bytes());
        Ok(())
    }
    pub fn span(&mut self, value: Span) {
        self.i64(value.start);
        self.i64(value.end);
    }
    pub fn take(self) -> Vec<u8> {
        self.0
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn sealed(mut self) -> Vec<u8> {
        self.u64(checksum(&self.0));
        self.0
    }
}

pub(crate) struct Decode<'a> {
    bytes: &'a [u8],
    file: &'a str,
    base: u64,
    at: usize,
}

impl<'a> Decode<'a> {
    pub fn new(bytes: &'a [u8], file: &'a str, base: u64) -> Self {
        Self {
            bytes,
            file,
            base,
            at: 0,
        }
    }
    pub fn offset(&self) -> u64 {
        self.base + self.at as u64
    }
    pub fn bad(&self, msg: impl Into<String>) -> Error {
        Error::corrupt(self.file, self.offset(), msg)
    }
    pub fn bytes(&mut self, length: usize) -> Result<&'a [u8]> {
        let value = self
            .bytes
            .get(self.at..self.at.saturating_add(length))
            .ok_or_else(|| self.bad("incomplete field"))?;
        self.at += length;
        Ok(value)
    }
    pub fn magic(&mut self, magic: &[u8]) -> Result<()> {
        if self.bytes(magic.len())? == magic {
            Ok(())
        } else {
            Err(self.bad("unsupported format"))
        }
    }
    pub fn byte(&mut self) -> Result<u8> {
        Ok(self.bytes(1)?[0])
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.bytes(4)?.try_into().unwrap()))
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }
    pub fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.bytes(8)?.try_into().unwrap()))
    }
    pub fn i128(&mut self) -> Result<i128> {
        Ok(i128::from_le_bytes(self.bytes(16)?.try_into().unwrap()))
    }
    pub fn count(&mut self, max: usize) -> Result<usize> {
        let size = self.u32()? as usize;
        if size <= max {
            Ok(size)
        } else {
            Err(self.bad("size exceeds format limit"))
        }
    }
    pub fn str(&mut self, max: usize) -> Result<String> {
        let size = self.count(max)?;
        std::str::from_utf8(self.bytes(size)?)
            .map(str::to_owned)
            .map_err(|_| self.bad("invalid UTF-8"))
    }
    pub fn span(&mut self) -> Result<Span> {
        let start = self.i64()?;
        let end = self.i64()?;
        Span::new(start, end).map_err(|err| self.bad(err.to_string()))
    }
    pub fn is_end(&self) -> bool {
        self.at == self.bytes.len()
    }

    pub fn end(&self) -> Result<()> {
        if self.at == self.bytes.len() {
            Ok(())
        } else {
            Err(self.bad("unexpected trailing bytes"))
        }
    }
}
