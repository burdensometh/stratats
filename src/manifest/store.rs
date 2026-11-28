use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

use super::View;
use crate::{
    blocks::{BlockFiles, Kind},
    series::Catalog,
    wire::{self, Decode, Encode, MAX_FILE},
    Error, Result,
};

const LEASE: &str = ".stratats.lock";
const CURRENT: &str = "CURRENT";
const MAGIC: &[u8; 8] = b"STSCUR01";

pub(crate) struct Store {
    pub dir: PathBuf,
    pub lease: Arc<File>,
}

impl Store {
    pub fn lock(dir: &Path, create: bool) -> Result<Self> {
        if create {
            fs::create_dir_all(dir)
                .map_err(|err| Error::io("create database directory", dir, err))?;
        }
        let directory = fs::canonicalize(dir)
            .map_err(|err| Error::io("resolve database directory", dir, err))?;
        let path = directory.join(LEASE);
        let lease = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|err| Error::io("open database lease", &path, err))?;
        match lease.try_lock() {
            Ok(()) => Ok(Self {
                dir: directory,
                lease: Arc::new(lease),
            }),
            Err(TryLockError::WouldBlock) => Err(Error::InUse),
            Err(TryLockError::Error(err)) => Err(Error::io("take database lease", &path, err)),
        }
    }

    pub fn ensure_empty(&self) -> Result<()> {
        for item in fs::read_dir(&self.dir)
            .map_err(|err| Error::io("list init directory", &self.dir, err))?
        {
            let item = item.map_err(|err| Error::io("check init content", &self.dir, err))?;
            if item.file_name() != LEASE {
                return Err(Error::Exists);
            }
        }
        Ok(())
    }

    pub fn new_store_id(&self) -> Result<u64> {
        let device = Path::new("/dev/urandom");
        let mut bytes = [0; 8];
        File::open(device)
            .and_then(|mut file| file.read_exact(&mut bytes))
            .map_err(|err| Error::io("generate store identity", device, err))?;
        Ok(u64::from_le_bytes(bytes).max(1))
    }

    pub fn save_candidate(&self, view: &View) -> Result<()> {
        let name = manifest_name(view.state.generation);
        view.validate(&name)?;
        wire::install(&self.dir, &name, ".manifest.install", &view.encode()?)
    }

    pub fn publish_current(&self, view: &View) -> Result<()> {
        let mut data = Encode::default();
        data.bytes(MAGIC);
        data.u64(view.store);
        data.u64(view.state.generation);
        wire::install(&self.dir, CURRENT, ".current.install", &data.sealed())
    }

    pub fn open_store(&self) -> Result<View> {
        let content = wire::bounded_read(&self.dir.join(CURRENT), 256)?;
        let mut current = Decode::new(wire::checked_body(&content, CURRENT)?, CURRENT, 0);
        current.magic(MAGIC)?;
        let store = current.u64()?;
        let generation = current.u64()?;
        current.end()?;
        let name = manifest_name(generation);
        let data = match wire::bounded_read(&self.dir.join(&name), MAX_FILE) {
            Ok(data) => data,
            // v1 stores keep their original manifest file names.
            Err(Error::Io { .. }) => {
                let legacy = legacy_manifest_name(generation);
                let data = wire::bounded_read(&self.dir.join(&legacy), MAX_FILE)?;
                let view = View::decode(&legacy, &data)?;
                return verify_current(view, store, generation);
            }
            Err(err) => return Err(err),
        };
        let view = View::decode(&name, &data)?;
        verify_current(view, store, generation)
    }

    pub fn validate_blocks(&self, view: &View, catalog: &Catalog, high: u64) -> Result<()> {
        if view
            .maintenance
            .as_ref()
            .is_some_and(|record| record.decision.source_sequence > high)
        {
            return Err(Error::corrupt(
                CURRENT,
                0,
                "maintenance receipt exceeds recovered WAL",
            ));
        }
        let files = BlockFiles::new(&self.dir, view.store);
        for block in &view.state.active {
            if block.source_sequence > high {
                return Err(Error::corrupt(
                    &block.name(),
                    0,
                    "block exceeds recovered write sequence",
                ));
            }
            let bad_series = || Error::corrupt(&block.name(), 0, "block refers to unknown series");
            match block.kind {
                Kind::Raw => files.walk_raw(block, |row| {
                    view.catalog
                        .key(row.series)
                        .map(|_| ())
                        .ok_or_else(bad_series)
                })?,
                Kind::Rollup => files.walk_rollup(block, |row| {
                    catalog.key(row.series).map(|_| ()).ok_or_else(bad_series)
                })?,
            }
        }
        Ok(())
    }
}

fn manifest_name(generation: u64) -> String {
    format!("MANIFEST.{generation:016x}.v2")
}

fn legacy_manifest_name(generation: u64) -> String {
    format!("MANIFEST.{generation:016x}.v1")
}

fn verify_current(view: View, store: u64, generation: u64) -> Result<View> {
    if view.store != store || view.state.generation != generation {
        return Err(Error::corrupt(
            CURRENT,
            0,
            "manifest does not match CURRENT",
        ));
    }
    Ok(view)
}
