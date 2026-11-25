mod common;

use common::{conf, row, span, Dir};
use std::{fs, sync::Arc};
use stratats::{
    manifest::ArtifactKind, Engine, Error, FaultInjector, FaultPoint, QueryOptions, Result,
    SystemClock,
};

struct BeforePointer;
impl FaultInjector for BeforePointer {
    fn hit(&self, point: FaultPoint) -> Result<()> {
        if point == FaultPoint::BeforeCurrent {
            return Err(Error::Injected(point.name()));
        }
        Ok(())
    }
}

#[test]
fn orphaned_manifest_is_collectible_but_the_prior_published_generation_remains() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create_with(
        &path,
        conf(),
        Arc::new(SystemClock),
        Arc::new(BeforePointer),
    )
    .unwrap();
    store.append_batch(vec![row(1, 2)]).unwrap();
    assert_eq!(store.flush(), Err(Error::Injected("before_current")));
    fs::write(
        path.join(".block.install"),
        b"arbitrary incomplete staging bytes",
    )
    .unwrap();
    fs::write(path.join("customer-notes.txt"), b"independent data").unwrap();
    assert_eq!(store.inspect_view().unwrap().view.generation, 0);
    let parts = store.collect_artifacts().unwrap();
    assert_eq!(
        parts
            .iter()
            .map(|artifact| artifact.kind)
            .collect::<Vec<_>>(),
        [ArtifactKind::Staged, ArtifactKind::UnpublishedManifest]
    );
    assert!(path.join("MANIFEST.0000000000000000.v1").is_file());
    assert!(path.join("customer-notes.txt").is_file());
    assert!(store.collect_artifacts().unwrap().is_empty());
    drop(store);

    let store = Engine::open(&path).unwrap();
    assert_eq!(
        store
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap()
            .rows[0]
            .value,
        2
    );
    store.flush().unwrap();
    assert_eq!(store.inspect_view().unwrap().prior_manifest_count, 1);
    assert!(store.collect_artifacts().unwrap().is_empty());
    assert!(path.join("MANIFEST.0000000000000000.v1").is_file());
}

#[test]
fn durable_maintenance_proof_survives_flush_and_reopen() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store.append_batch(vec![row(-1, 10), row(4, 7)]).unwrap();
    let receipt = store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    let first = store.audit_storage().unwrap();
    assert_eq!(first.cover.len(), 1);
    assert_eq!(first.cover[0].complete_tiles, 2);
    assert_eq!(first.cover[0].bucket_positions, 12);
    assert_eq!(first.cover[0].materialized_rows, 1);
    assert_eq!(
        first.last_maintenance.as_ref().unwrap().output_block,
        receipt.output_block
    );
    assert_eq!(first.durable_series, 0);
    assert_eq!(first.live_series, 1);
    assert_eq!(first.live_catalog.metrics["reading"], 1);
    assert_eq!(first.live_catalog.labels[0].present_series, 1);
    assert_eq!(first.live_catalog.labels[0].distinct_values, 1);
    store.flush().unwrap();
    drop(store);

    let store = Engine::open(path).unwrap();
    let second = store.audit_storage().unwrap();
    assert_eq!(second.cover, first.cover);
    assert_eq!(second.last_maintenance, first.last_maintenance);
    assert_eq!(second.durable_series, 1);
    assert!(second.generation > first.generation);
    assert_eq!(
        store.inspect_view().unwrap().last_committed_maintenance,
        first.last_maintenance
    );
}

#[test]
fn failed_open_neither_treats_corruption_as_empty_nor_repairs_another_file() {
    use std::io::Write;
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store.append_batch(vec![row(1, 1)]).unwrap();
    store.flush().unwrap();
    let first = store.inspect_view().unwrap().view.active[0].name();
    drop(store);
    let wal = path.join(stratats::ingest::WAL_FILE);
    let mut file = fs::OpenOptions::new().append(true).open(&wal).unwrap();
    file.write_all(&[9, 0]).unwrap();
    drop(file);
    let bytes = fs::read(&wal).unwrap();
    fs::remove_file(path.join(first)).unwrap();
    assert!(matches!(Engine::open(&path), Err(Error::Corrupt { .. })));
    assert_eq!(fs::read(&wal).unwrap(), bytes);
}
