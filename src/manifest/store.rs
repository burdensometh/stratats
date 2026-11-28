use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::Read,
    path::{Path, PathBuf},
    sync::Arc,
};

use super::{CatalogFormat, View};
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
        let name = manifest_name(view.state.generation, view.catalog_format);
        view.validate(&name)?;
        wire::install(
            &self.dir,
            &name,
            ".manifest.install",
            &view.encode_as(view.catalog_format)?,
        )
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
        let (name, format) = self
            .published_manifest(generation)?
            .ok_or_else(|| Error::corrupt(CURRENT, 0, "CURRENT names a missing manifest"))?;
        let data = wire::bounded_read(&self.dir.join(&name), MAX_FILE)?;
        let view = View::decode(&name, &data)?;
        if view.store != store
            || view.state.generation != generation
            || view.catalog_format != format
        {
            return Err(Error::corrupt(
                CURRENT,
                0,
                "manifest does not match CURRENT",
            ));
        }
        Ok(view)
    }

    /// Find the single manifest file for the generation CURRENT publishes. The
    /// engine keeps exactly one version per published generation: any candidate
    /// for the same generation in the other encoding is discarded before
    /// CURRENT is installed.
    fn published_manifest(&self, generation: u64) -> Result<Option<(String, CatalogFormat)>> {
        let mut found = Vec::new();
        let entries = fs::read_dir(&self.dir)
            .map_err(|err| Error::io("list database manifests", &self.dir, err))?;
        for entry in entries {
            let entry = entry.map_err(|err| Error::io("list manifest entry", &self.dir, err))?;
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if let Some((number, format)) = super::view::parse_manifest_name(&name) {
                if number == generation {
                    found.push((name, format));
                }
            }
        }
        match found.len() {
            0 => Ok(None),
            1 => Ok(found.pop()),
            _ => Err(Error::corrupt(
                CURRENT,
                0,
                "two manifest versions claim the published generation",
            )),
        }
    }

    /// Return any other manifest version that claims a generation. Only used to
    /// sweep abandoned candidates; CURRENT names exactly one encoding.
    pub fn stale_candidates(&self, view: &View) -> Result<Vec<String>> {
        let mut found = Vec::new();
        let entries = fs::read_dir(&self.dir)
            .map_err(|err| Error::io("list database manifests", &self.dir, err))?;
        for entry in entries {
            let entry = entry.map_err(|err| Error::io("list manifest entry", &self.dir, err))?;
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if let Some((generation, format)) = super::view::parse_manifest_name(&name) {
                if generation == view.state.generation && format != view.catalog_format {
                    found.push(name);
                }
            }
        }
        Ok(found)
    }

    /// Remove a candidate manifest for `view`'s generation that uses a
    /// different encoding than the candidate about to be published. Called just
    /// before CURRENT moves, so the published generation always has exactly one
    /// manifest.
    pub fn discard_stale_candidates(&self, view: &View) -> Result<()> {
        for name in self.stale_candidates(view)? {
            self.remove_manifest(&name)?;
        }
        Ok(())
    }

    /// Remove the unpublished manifest that `prepare_upgrade` staged for the
    /// generation following `view`.
    pub fn discard_prepared(&self, view: &View) -> Result<bool> {
        let generation = view
            .state
            .generation
            .checked_add(1)
            .ok_or(Error::Limit("view generation"))?;
        let mut removed = false;
        for format in [CatalogFormat::Plain, CatalogFormat::Dictionary] {
            let name = manifest_name(generation, format);
            let path = self.dir.join(&name);
            if path.is_file() {
                self.remove_manifest(&name)?;
                removed = true;
            }
        }
        Ok(removed)
    }

    fn remove_manifest(&self, name: &str) -> Result<()> {
        let path = self.dir.join(name);
        match fs::remove_file(&path) {
            Ok(()) => wire::sync_dir(&self.dir),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(Error::io("remove superseded manifest", &path, err)),
        }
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

fn manifest_name(generation: u64, format: CatalogFormat) -> String {
    super::view::manifest_name(generation, format)
}
