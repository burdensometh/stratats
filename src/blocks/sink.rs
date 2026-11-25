use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    path::Path,
};

use crate::{
    wire::{self, Checksum, MAX_FILE},
    Error, Result,
};

pub(super) struct BlockSink<'a> {
    dir: &'a Path,
    temp: std::path::PathBuf,
    name: String,
    output: BufWriter<File>,
    checksum: Checksum,
    written: usize,
}

pub(super) struct SealedBlock {
    pub digest: u64,
    pub bytes: u64,
}

impl<'a> BlockSink<'a> {
    pub fn create(dir: &'a Path, name: String) -> Result<Self> {
        let temp = dir.join(".block.install");
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temp)
            .map_err(|err| Error::io("open staged block", &temp, err))?;
        let output = BufWriter::new(file);
        Ok(Self {
            dir,
            temp,
            name,
            output,
            checksum: Checksum::new(),
            written: 0,
        })
    }

    pub fn body(&mut self, bytes: &[u8]) -> Result<()> {
        let total = self
            .written
            .checked_add(bytes.len())
            .ok_or(Error::Limit("block bytes"))?;
        if total > MAX_FILE - 8 {
            return Err(Error::Limit("block bytes"));
        }
        self.output
            .write_all(bytes)
            .map_err(|err| Error::io("write staged block", &self.temp, err))?;
        self.written = total;
        self.checksum.update(bytes);
        Ok(())
    }

    pub fn page(&mut self, bytes: &[u8]) -> Result<()> {
        let length: u32 = bytes
            .len()
            .try_into()
            .map_err(|_| Error::Limit("block page bytes"))?;
        self.body(&length.to_le_bytes())?;
        self.body(bytes)
    }

    pub fn seal(mut self) -> Result<SealedBlock> {
        let digest = self.checksum.value();
        self.output
            .write_all(&digest.to_le_bytes())
            .and_then(|()| self.output.flush())
            .and_then(|()| self.output.get_ref().sync_all())
            .map_err(|err| Error::io("sync staged block", &self.temp, err))?;
        drop(self.output);
        let final_path = self.dir.join(&self.name);
        // The store lease serializes file and generation publication. An ID
        // already present here means allocation and durable inventory disagree.
        if final_path
            .try_exists()
            .map_err(|err| Error::io("stat new block", &final_path, err))?
        {
            return Err(Error::Exists);
        }
        fs::rename(&self.temp, &final_path)
            .map_err(|err| Error::io("install sealed block", &final_path, err))?;
        wire::sync_dir(self.dir)?;
        Ok(SealedBlock {
            digest,
            bytes: self.written as u64 + 8,
        })
    }
}
