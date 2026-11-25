use std::{
    fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Read, Write},
    path::{Path, PathBuf},
};

use super::{Batch, WAL_FILE};
use crate::{
    wire::{self, MAX_FRAME},
    Error, Result,
};

const MAGIC: &[u8; 8] = b"STSWAL01";
const HEADER_BYTES: usize = 16;

pub(crate) struct Journal {
    path: PathBuf,
    store: u64,
}

impl Journal {
    pub fn create(dir: &Path, store: u64) -> Result<Self> {
        let journal = Self {
            path: dir.join(WAL_FILE),
            store,
        };
        wire::install(dir, WAL_FILE, ".wal.install", &journal.header())?;
        Ok(journal)
    }

    pub fn open(dir: &Path, store: u64) -> Self {
        Self {
            path: dir.join(WAL_FILE),
            store,
        }
    }

    pub fn append(&self, batch: &Batch) -> Result<()> {
        let frame = encode_frame(batch)?;
        let mut out = OpenOptions::new()
            .append(true)
            .open(&self.path)
            .map_err(|err| Error::io("open WAL for append", &self.path, err))?;
        write_frame(&mut out, &frame)
            .and_then(|()| out.sync_data())
            .map_err(|err| Error::io("append and sync WAL", &self.path, err))
    }

    pub fn trim_covered(&self, covered: u64, visible: u64) -> Result<()> {
        let dir = self.path.parent().expect("WAL has directory");
        let temporary = dir.join(".wal.trim");
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&temporary)
            .map_err(|err| Error::io("open WAL trim output", &temporary, err))?;
        let mut output = BufWriter::new(file);
        output
            .write_all(&self.header())
            .map_err(|err| Error::io("write WAL trim header", &temporary, err))?;

        let staged = self.read_tail(covered, |_, _, original| {
            write_frame(&mut output, original)
                .map_err(|err| Error::io("preserve WAL frame", &temporary, err))
        })?;
        if staged.last != visible || staged.truncated {
            return Err(Error::corrupt(
                WAL_FILE,
                staged.complete_bytes,
                "unexpected WAL boundary at trim",
            ));
        }
        output
            .flush()
            .and_then(|()| output.get_ref().sync_all())
            .map_err(|err| Error::io("sync WAL trim output", &temporary, err))?;
        drop(output);
        fs::rename(&temporary, &self.path)
            .map_err(|err| Error::io("install trimmed WAL", &self.path, err))?;
        wire::sync_dir(dir)
    }

    pub fn replay_tail(
        &self,
        covered: u64,
        mut apply: impl FnMut(Batch, u64) -> Result<()>,
    ) -> Result<Replay> {
        self.read_tail(covered, |batch, offset, _| apply(batch, offset))
    }

    pub fn repair_tail(&self, replay: &Replay) -> Result<()> {
        if replay.truncated {
            let file = OpenOptions::new()
                .write(true)
                .open(&self.path)
                .map_err(|err| Error::io("open WAL for recovery", &self.path, err))?;
            file.set_len(replay.complete_bytes)
                .and_then(|()| file.sync_data())
                .map_err(|err| Error::io("truncate torn WAL", &self.path, err))?;
        }
        Ok(())
    }

    fn read_tail(
        &self,
        covered: u64,
        mut apply: impl FnMut(Batch, u64, &[u8]) -> Result<()>,
    ) -> Result<Replay> {
        let mut reader = BufReader::new(
            File::open(&self.path).map_err(|err| Error::io("open WAL", &self.path, err))?,
        );
        self.read_header(&mut reader)?;
        let mut last: Option<u64> = None;
        let mut replay = Replay {
            last: covered,
            complete_bytes: HEADER_BYTES as u64,
            ..Replay::default()
        };
        loop {
            let offset = replay.complete_bytes;
            match self.next_frame(&mut reader, offset)? {
                Frame::End => break,
                Frame::Torn => {
                    replay.truncated = true;
                    break;
                }
                Frame::Complete(body) => {
                    let batch = Batch::decode(&body, WAL_FILE, offset + 4)?;
                    if last.is_some_and(|seq| seq.checked_add(1) != Some(batch.sequence)) {
                        return Err(Error::corrupt(
                            WAL_FILE,
                            offset,
                            "nonconsecutive WAL frames",
                        ));
                    }
                    last = Some(batch.sequence);
                    if batch.sequence > covered {
                        if replay.last.checked_add(1) != Some(batch.sequence) {
                            return Err(Error::corrupt(
                                WAL_FILE,
                                offset,
                                "gap after covered WAL prefix",
                            ));
                        }
                        replay.last = batch.sequence;
                        apply(batch, offset, &body)?;
                        replay.batches += 1;
                    }
                    replay.complete_bytes += 4 + body.len() as u64 + 8;
                }
            }
        }
        Ok(replay)
    }

    fn read_header(&self, reader: &mut impl Read) -> Result<()> {
        let mut header = [0u8; HEADER_BYTES];
        if read_partial(reader, &mut header)
            .map_err(|err| Error::io("read WAL header", &self.path, err))?
            != HEADER_BYTES
        {
            return Err(Error::corrupt(WAL_FILE, 0, "incomplete WAL header"));
        }
        if header != self.header() {
            return Err(Error::corrupt(
                WAL_FILE,
                0,
                "WAL format or store identity mismatch",
            ));
        }
        Ok(())
    }

    fn next_frame(&self, reader: &mut impl Read, offset: u64) -> Result<Frame> {
        let mut length = [0u8; 4];
        let consumed = read_partial(reader, &mut length)
            .map_err(|err| Error::io("read WAL length", &self.path, err))?;
        if consumed == 0 {
            return Ok(Frame::End);
        }
        if consumed != length.len() {
            return Ok(Frame::Torn);
        }
        let length = u32::from_le_bytes(length) as usize;
        if !(16..=MAX_FRAME).contains(&length) {
            return Err(Error::corrupt(
                WAL_FILE,
                offset,
                "WAL frame size outside the format",
            ));
        }
        let mut body = vec![0; length + 8];
        if read_partial(reader, &mut body)
            .map_err(|err| Error::io("read WAL frame", &self.path, err))?
            != body.len()
        {
            return Ok(Frame::Torn);
        }
        let actual = u64::from_le_bytes(body[length..].try_into().expect("fixed checksum width"));
        body.truncate(length);
        if wire::checksum(&body) != actual {
            return Err(Error::corrupt(
                WAL_FILE,
                offset,
                "WAL frame checksum mismatch",
            ));
        }
        Ok(Frame::Complete(body))
    }

    fn header(&self) -> [u8; HEADER_BYTES] {
        let mut header = [0u8; HEADER_BYTES];
        header[..8].copy_from_slice(MAGIC);
        header[8..].copy_from_slice(&self.store.to_le_bytes());
        header
    }
}

#[derive(Debug, Default)]
pub(crate) struct Replay {
    pub last: u64,
    pub batches: usize,
    pub truncated: bool,
    pub complete_bytes: u64,
}

enum Frame {
    End,
    Torn,
    Complete(Vec<u8>),
}

fn encode_frame(batch: &Batch) -> Result<Vec<u8>> {
    let bytes = batch.encode()?;
    if bytes.len() > MAX_FRAME {
        return Err(Error::Limit("WAL frame bytes"));
    }
    Ok(bytes)
}

fn write_frame(output: &mut impl Write, bytes: &[u8]) -> std::io::Result<()> {
    output.write_all(&(bytes.len() as u32).to_le_bytes())?;
    output.write_all(bytes)?;
    output.write_all(&wire::checksum(bytes).to_le_bytes())
}

fn read_partial(input: &mut impl Read, bytes: &mut [u8]) -> std::io::Result<usize> {
    let mut done = 0;
    while done < bytes.len() {
        match input.read(&mut bytes[done..]) {
            Ok(0) => break,
            Ok(count) => done += count,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(done)
}
