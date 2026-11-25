#![allow(dead_code)]

use std::{
    fs,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};
use stratats::{Config, Input, Policy, SeriesKey, Span};

static NEXT: AtomicU64 = AtomicU64::new(0);

pub struct Dir(PathBuf);

impl Dir {
    pub fn new() -> Self {
        let base = std::env::temp_dir().join(format!(
            "stratats-test-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        fs::create_dir(&base).unwrap();
        Self(base)
    }

    pub fn store(&self) -> PathBuf {
        self.0.join("store")
    }
    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub fn conf() -> Config {
    Config {
        history_start: -120_000,
        policy: Policy {
            raw_ttl_ms: 60_000,
            rollup_ttl_ms: 240_000,
        },
        ..Config::default()
    }
}

pub fn key(name: &str, tags: &[(&str, &str)]) -> SeriesKey {
    SeriesKey::new(
        name,
        tags.iter().map(|&(k, v)| (k.into(), v.into())).collect(),
    )
    .unwrap()
}

pub fn row(time: i64, value: i64) -> Input {
    Input::new(key("reading", &[("site", "north")]), time, value)
}

pub fn span(start: i64, end: i64) -> Span {
    Span::new(start, end).unwrap()
}

pub fn copy_fixture(mode: &str, to: &Path) {
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("fixtures/v1")
        .join(mode);
    fs::create_dir(to).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let file = entry.unwrap();
        fs::copy(file.path(), to.join(file.file_name())).unwrap();
    }
}
