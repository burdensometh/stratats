use std::{fs, path::Path};

use super::CatalogFormat;
use crate::{wire, Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ArtifactKind {
    Staged,
    UnpublishedManifest,
}

impl ArtifactKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::Staged => "staged",
            Self::UnpublishedManifest => "unpublished_manifest",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Artifact {
    pub name: String,
    pub kind: ArtifactKind,
    pub bytes: u64,
}

#[derive(Debug, Default)]
pub(crate) struct ArtifactInventory {
    pub reclaimable: Vec<Artifact>,
    pub prior_manifest_count: usize,
}

pub(crate) fn classify_with(
    dir: &Path,
    current: u64,
    published: Option<CatalogFormat>,
) -> Result<ArtifactInventory> {
    let entries = fs::read_dir(dir).map_err(|err| Error::io("list database metadata", dir, err))?;
    let mut inventory = ArtifactInventory::default();
    for entry in entries {
        let entry = entry.map_err(|err| Error::io("list database metadata entry", dir, err))?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let kind = if is_staging_name(name) {
            ArtifactKind::Staged
        } else if let Some((generation, format)) = super::view::parse_manifest_name(name) {
            let live = generation == current && published.is_none_or(|live| live == format);
            if generation < current || live {
                if generation < current {
                    inventory.prior_manifest_count += 1;
                }
                continue;
            }
            ArtifactKind::UnpublishedManifest
        } else {
            continue;
        };
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)
            .map_err(|err| Error::io("stat staged metadata", &path, err))?;
        if meta.is_file() {
            inventory.reclaimable.push(Artifact {
                name: name.to_owned(),
                kind,
                bytes: meta.len(),
            });
        }
    }
    inventory
        .reclaimable
        .sort_unstable_by(|a, b| a.name.cmp(&b.name));
    Ok(inventory)
}

pub(crate) fn sweep(
    dir: &Path,
    item: &Artifact,
    current: u64,
    published: Option<CatalogFormat>,
) -> Result<bool> {
    let allowed = match item.kind {
        ArtifactKind::Staged => is_staging_name(&item.name),
        ArtifactKind::UnpublishedManifest => super::view::parse_manifest_name(&item.name)
            .is_some_and(|(generation, format)| {
                generation > current
                    || (generation == current && published.is_some_and(|live| live != format))
            }),
    };
    if !allowed {
        return Err(Error::Invalid(
            "artifact is visible or outside the staging area".to_owned(),
        ));
    }
    let path = dir.join(&item.name);
    match fs::remove_file(&path) {
        Ok(()) => {
            wire::sync_dir(dir)?;
            Ok(true)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(Error::io("remove staged metadata", &path, err)),
    }
}

fn is_staging_name(name: &str) -> bool {
    matches!(
        name,
        ".block.install" | ".manifest.install" | ".current.install" | ".wal.install" | ".wal.trim"
    )
}
