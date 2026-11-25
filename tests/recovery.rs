mod common;

use common::{conf, copy_fixture, row, span, Dir};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    process::Command,
    sync::Arc,
};
use stratats::{
    blocks::Kind, ingest::WAL_FILE, Engine, Error, FaultInjector, FaultPoint, QueryOptions, Result,
    SystemClock,
};

#[test]
fn native_v1_tail_overlap_and_hybrid_support_future_appends() {
    for (name, old, covered, replayed) in [
        ("tail", 12, 0, 1),
        ("overlap", 41, 2, 0),
        ("hybrid", 41, 2, 0),
    ] {
        let d = Dir::new();
        let path = d.store();
        copy_fixture(name, &path);
        let engine = Engine::open(&path).unwrap();
        let inspect = engine.inspect_view().unwrap();
        assert_eq!(inspect.view.covered_sequence, covered, "{name}");
        assert_eq!(inspect.replayed_batches, replayed, "{name}");
        let pane = engine
            .run_window(span(-20_000, -10_000), &QueryOptions::metric("reading"))
            .unwrap();
        assert_eq!(pane.windows[0].stats.unwrap().sum, old, "{name}");
        let receipt = engine.append_batch(vec![row(42_000, 77)]).unwrap();
        assert_eq!(receipt.sequence, if name == "tail" { 2 } else { 3 });
        engine.flush().unwrap();
        drop(engine);
        let store = Engine::open(&path).unwrap();
        assert_eq!(
            store
                .scan_raw(span(41_000, 43_000), &QueryOptions::default())
                .unwrap()
                .rows[0]
                .value,
            77
        );
    }
}

#[test]
fn torn_suffix_is_truncated_and_bad_complete_frames_are_located() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store.append_batch(vec![row(1, 5)]).unwrap();
    drop(store);
    let log = path.join(WAL_FILE);
    let prior = fs::read(&log).unwrap();
    OpenOptions::new()
        .append(true)
        .open(&log)
        .unwrap()
        .write_all(&[17, 0])
        .unwrap();
    let store = Engine::open(&path).unwrap();
    assert!(store.inspect_view().unwrap().removed_torn_wal_tail);
    assert_eq!(fs::read(&log).unwrap(), prior);
    assert_eq!(
        store
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap()
            .rows[0]
            .value,
        5
    );
    drop(store);
    let mut corrupt = prior;
    *corrupt.last_mut().unwrap() ^= 1;
    fs::write(&log, &corrupt).unwrap();
    assert!(
        matches!(Engine::open(&path), Err(Error::Corrupt { offset: 16, file, .. }) if file == WAL_FILE)
    );
    assert_eq!(fs::read(&log).unwrap(), corrupt);
}

#[test]
fn foreign_manifest_and_missing_live_block_are_rejected() {
    let d = Dir::new();
    let a = d.store();
    let b = d.path().join("other");
    {
        let first = Engine::create(&a, conf()).unwrap();
        first.append_batch(vec![row(1, 1)]).unwrap();
        first.flush().unwrap();
        Engine::create(&b, conf()).unwrap();
    }
    fs::copy(
        a.join("MANIFEST.0000000000000000.v1"),
        b.join("MANIFEST.0000000000000000.v1"),
    )
    .unwrap();
    assert!(matches!(Engine::open(&b), Err(Error::Corrupt { file, .. }) if file == "CURRENT"));
    fs::remove_file(a.join("raw-0000000000000001.blk.v1")).unwrap();
    assert!(
        matches!(Engine::open(&a), Err(Error::Corrupt { file, .. }) if file == "raw-0000000000000001.blk.v1")
    );
}

#[test]
fn orphaned_block_does_not_prevent_open_and_id_is_never_recycled_past_frontier() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create_with(
        &path,
        conf(),
        Arc::new(SystemClock),
        Arc::new(Fail(FaultPoint::AfterBlockSync)),
    )
    .unwrap();
    store.append_batch(vec![row(-1, 5)]).unwrap();
    assert_eq!(store.flush(), Err(Error::Injected("after_block_sync")));
    drop(store);
    let store = Engine::open(&path).unwrap();
    assert_eq!(store.inspect_view().unwrap().orphaned, [(Kind::Raw, 1)]);
    assert_eq!(store.flush().unwrap().block, Some(2));
    assert_eq!(store.collect().unwrap(), [1]);
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    store.apply_tick(store.plan_tick(300_000).unwrap()).unwrap();
    store.collect().unwrap();
    store.append_batch(vec![row(360_000, 9)]).unwrap();
    assert!(store.flush().unwrap().block.unwrap() > 3);
}

#[test]
fn process_crashes_recover_both_wal_and_current_boundaries() {
    for point in ["wal", "block", "before", "after", "trim"] {
        let d = Dir::new();
        let path = d.store();
        Engine::create(&path, conf()).unwrap();
        let process = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child_crash_endpoint", "--nocapture"])
            .env("STRATATS_CRASH_POINT", point)
            .env("STRATATS_CRASH_DIR", &path)
            .output()
            .unwrap();
        assert_eq!(process.status.code(), Some(86), "{point} {:?}", process);
        let store = Engine::open(&path).unwrap();
        let result = store.inspect_view().unwrap();
        let covered = if point == "after" || point == "trim" {
            1
        } else {
            0
        };
        assert_eq!(result.view.covered_sequence, covered, "{point}");
        assert_eq!(result.replayed_batches, 1 - covered as usize, "{point}");
        let rows = store
            .scan_raw(span(0, 100), &QueryOptions::default())
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 1, "{point}");
        assert_eq!(rows[0].value, 11);
        assert_eq!(store.append_batch(vec![row(60, 12)]).unwrap().sequence, 2);
    }
}

#[test]
fn child_crash_endpoint() {
    let Ok(input) = std::env::var("STRATATS_CRASH_POINT") else {
        return;
    };
    let path = std::env::var_os("STRATATS_CRASH_DIR").unwrap();
    let point = match input.as_str() {
        "wal" => FaultPoint::AfterWalSync,
        "block" => FaultPoint::AfterBlockSync,
        "before" => FaultPoint::BeforeCurrent,
        "after" => FaultPoint::AfterCurrent,
        "trim" => FaultPoint::BeforeWalTrim,
        _ => panic!("invalid test fence"),
    };
    let store = Engine::open_with(path, Arc::new(SystemClock), Arc::new(ExitAt(point))).unwrap();
    store.append_batch(vec![row(55, 11)]).unwrap();
    store.flush().unwrap();
    panic!("the fault fence did not fire");
}

#[test]
fn retired_file_unlink_fault_is_retryable_and_changes_no_visible_data() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create_with(
        &path,
        conf(),
        Arc::new(SystemClock),
        Arc::new(Fail(FaultPoint::BeforeUnlink)),
    )
    .unwrap();
    store.append_batch(vec![row(-1, 5)]).unwrap();
    let old = store.flush().unwrap().block.unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    assert_eq!(store.collect(), Err(Error::Injected("before_unlink")));
    assert!(path.join("raw-0000000000000001.blk.v1").is_file());
    let visible = store
        .run_window(span(-10_000, 0), &QueryOptions::default())
        .unwrap();
    drop(store);
    let store = Engine::open(path).unwrap();
    assert_eq!(store.collect().unwrap(), [old]);
    assert_eq!(
        store
            .run_window(span(-10_000, 0), &QueryOptions::default())
            .unwrap(),
        visible
    );
}

#[test]
fn complete_raw_damage_is_not_a_proof_of_empty_coverage() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store.append_batch(vec![row(-1, 1)]).unwrap();
    let _ = store.flush().unwrap();
    let raw = path.join("raw-0000000000000001.blk.v1");
    let original = fs::read(&raw).unwrap();
    let mut damaged = original.clone();
    *damaged.last_mut().unwrap() ^= 1;
    fs::write(&raw, &damaged).unwrap();
    assert!(matches!(
        store.apply_tick(store.plan_tick(60_000).unwrap()),
        Err(Error::Corrupt { .. })
    ));
    assert_eq!(store.inspect_view().unwrap().view.raw_floor, -120_000);
    assert!(store.collect().unwrap().is_empty());
    fs::write(&raw, original).unwrap();
    assert!(store.apply_tick(store.plan_tick(60_000).unwrap()).is_ok());
}

struct Fail(FaultPoint);
impl FaultInjector for Fail {
    fn hit(&self, point: FaultPoint) -> Result<()> {
        if self.0 == point {
            return Err(Error::Injected(point.name()));
        }
        Ok(())
    }
}
struct ExitAt(FaultPoint);
impl FaultInjector for ExitAt {
    fn hit(&self, point: FaultPoint) -> Result<()> {
        if self.0 == point {
            std::process::exit(86);
        }
        Ok(())
    }
}
