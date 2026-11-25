mod common;

use common::{conf, row, span, Dir};
use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
};
use stratats::{
    Clock, Config, Coverage, Engine, Error, FaultInjector, FaultPoint, QueryOptions, Result, Stop,
};

struct Fake(AtomicI64);
impl Clock for Fake {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}
struct NoFault;
impl FaultInjector for NoFault {
    fn hit(&self, _: FaultPoint) -> Result<()> {
        Ok(())
    }
}

#[test]
fn affected_late_write_invalidates_only_relevant_pending_rollup() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(-20_000, 1)]).unwrap();
    store.flush().unwrap();
    let stale = store.plan_tick(60_000).unwrap();
    store.append_batch(vec![row(-20_000, 7)]).unwrap();
    assert_eq!(store.apply_tick(stale), Err(Error::StalePlan));

    let current = store.plan_tick(60_000).unwrap();
    store.append_batch(vec![row(35_000, 9)]).unwrap();
    let receipt = store.apply_tick(current).unwrap();
    assert_eq!(receipt.buckets, 1);
    assert_eq!(receipt.covered_tiles, 2);
    assert_eq!(receipt.source_blocks, vec![1]);
    let window = store
        .run_window(span(-20_000, -10_000), &QueryOptions::default())
        .unwrap()
        .windows[0];
    assert_eq!(window.stats.unwrap().sum, 7);
    assert_eq!(window.coverage, Coverage::Rollup);
    assert!(matches!(
        store.append_batch(vec![row(-20_000, 20)]),
        Err(Error::TooLate { floor: 0, .. })
    ));
    drop(store);
    let reopened = Engine::open(d.store()).unwrap();
    assert_eq!(
        reopened
            .run_window(span(-20_000, -10_000), &QueryOptions::default())
            .unwrap()
            .windows[0],
        window
    );
    assert_eq!(reopened.inspect_view().unwrap().replayed_batches, 2);
}

#[test]
fn archived_empty_bucket_differs_from_clipped_or_expired_history() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(-1, 7)]).unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    let opt = QueryOptions::default();
    let archived = store.run_window(span(-20_000, 1), &opt).unwrap();
    assert_eq!(archived.windows[0].coverage, Coverage::Rollup);
    assert_eq!(archived.windows[0].stats.unwrap().count, 0);
    assert_eq!(archived.windows[1].stats.unwrap().sum, 7);
    assert_eq!(archived.windows[2].coverage, Coverage::Raw);
    assert_eq!(archived.windows[2].stats.unwrap().count, 0);
    assert!(store.run_window(span(-1, 1), &opt).unwrap().windows[0]
        .stats
        .is_none());

    store.apply_tick(store.plan_tick(240_000).unwrap()).unwrap();
    assert!(store
        .run_window(span(-20_000, -10_000), &opt)
        .unwrap()
        .windows[0]
        .stats
        .is_none());
    let snapshot = store.inspect_view().unwrap();
    assert_eq!(snapshot.view.rollup_floor, 0);
    assert_eq!(snapshot.view.raw_floor, 180_000);
}

#[test]
fn leased_reader_can_open_retired_file_after_maintenance() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(-1, 1)]).unwrap();
    let old_block = store.flush().unwrap().block.unwrap();
    let pin = store.pin_view().unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    assert!(store.collect().unwrap().is_empty());
    assert_eq!(store.inspect_view().unwrap().pinned_old_generations, [1]);
    let reader = std::thread::spawn(move || {
        pin.scan_raw(span(-2, 1), &QueryOptions::default())
            .unwrap()
            .rows[0]
            .value
    });
    assert_eq!(reader.join().unwrap(), 1);
    assert_eq!(store.collect().unwrap(), [old_block]);
    assert!(store.collect().unwrap().is_empty());
}

#[test]
fn clock_and_work_limits_never_move_durable_frontiers_backward() {
    let d = Dir::new();
    let cfg = Config {
        max_tiles: 1,
        ..conf()
    };
    let clock = Arc::new(Fake(AtomicI64::new(60_000)));
    let store = Engine::create_with(d.store(), cfg, clock.clone(), Arc::new(NoFault)).unwrap();
    let preview = store.plan_tick(60_000).unwrap();
    assert_eq!(preview.decision().stop, Stop::WorkLimit);
    assert_eq!(store.inspect_view().unwrap().view.generation, 0);
    assert_eq!(store.tick().unwrap().covered_tiles, 1);
    assert_eq!(store.inspect_view().unwrap().view.raw_floor, -60_000);
    assert!(matches!(store.apply_tick(preview), Err(Error::StalePlan)));
    clock.0.store(-180_000, Ordering::SeqCst);
    assert_eq!(
        store.tick().unwrap().decision.stop,
        Stop::ClockBeforeFrontier
    );
    assert_eq!(store.inspect_view().unwrap().view.raw_floor, -60_000);
}

#[test]
fn a_partial_file_stays_referenced_until_its_remainder_expires() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(-1, 4), row(5, 9)]).unwrap();
    let block = store.flush().unwrap().block.unwrap();
    assert!(store
        .apply_tick(store.plan_tick(60_000).unwrap())
        .unwrap()
        .retired_blocks
        .is_empty());
    assert_eq!(
        store
            .scan_raw(span(-1, 6), &QueryOptions::default())
            .unwrap()
            .rows[0]
            .value,
        9
    );
    assert_eq!(
        store
            .apply_tick(store.plan_tick(120_000).unwrap())
            .unwrap()
            .retired_blocks,
        [block]
    );
}
