mod common;

use common::{conf, copy_fixture, row, span, Dir};
use std::collections::BTreeMap;
use std::sync::Arc;
use stratats::{
    blocks::Kind, Coverage, Engine, Error, FaultInjector, FaultPoint, QueryOptions, Result, Span,
    SystemClock,
};

fn blocks(engine: &Engine, kind: Kind) -> Vec<u64> {
    engine
        .inspect_view()
        .unwrap()
        .view
        .active
        .into_iter()
        .filter(|block| block.kind == kind)
        .map(|block| block.id)
        .collect()
}

#[test]
fn compaction_keeps_the_winning_value_and_original_write_order() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    // Two overlapping raw blocks: the older holds 1,3 and the newer late write
    // shadows 1 with 7 at time 1 while adding a new time.
    store.append_batch(vec![row(1, 3), row(5, 9)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1, 7), row(9_000, 4)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1, 11)]).unwrap();
    store.flush().unwrap();

    let before = store
        .scan_raw(span(0, 10_000), &QueryOptions::default())
        .unwrap();
    let before_windows = store
        .run_window(span(0, 10_000), &QueryOptions::default())
        .unwrap();
    let before_explain = store
        .explain_window(span(0, 10_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(store.inspect_view().unwrap().view.active.len(), 3);
    let source_stamps: BTreeMap<i64, u64> = before
        .rows
        .iter()
        .map(|sample| (sample.time, sample.stamp.batch_seq))
        .collect();
    assert_eq!(source_stamps[&1], 3);

    let plan = store.plan_compact(None).unwrap();
    assert_eq!(plan.groups().count(), 1);
    let receipt = store.publish_compact(plan).unwrap();
    assert_eq!(receipt.replacements.len(), 1);
    assert_eq!(receipt.retired.len(), 3);
    assert_eq!(blocks(&store, Kind::Raw).len(), 1);

    let after = store
        .scan_raw(span(0, 10_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(after.rows, before.rows);
    assert_eq!(after.coverage, before.coverage);
    // Window and explain answers and retained candidate tiers are unchanged;
    // only the physical candidate set shrinks from three blocks to one.
    let after_windows = store
        .run_window(span(0, 10_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(after_windows.windows, before_windows.windows);
    let after_explain = store
        .explain_window(span(0, 10_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(after_explain.buckets, before_explain.buckets);
    assert_eq!(after_explain.raw_candidates.len(), 1);
    assert_eq!(before_explain.raw_candidates.len(), 3);
    assert_eq!(after.evidence.blocks.len(), 1);
    let merged = store.inspect_view().unwrap().view.active[0].clone();
    assert_eq!(
        merged.span,
        Span {
            start: 1,
            end: 9_001
        }
    );
    assert_eq!(merged.rows, 3);
    assert_eq!(merged.source_sequence, 3);
    assert_eq!(merged.source_blocks.len(), 3);

    drop(store);
    let store = Engine::open(&path).unwrap();
    assert_eq!(
        store
            .scan_raw(span(0, 10_000), &QueryOptions::default())
            .unwrap(),
        after
    );
}

#[test]
fn a_newer_head_write_still_shadows_compacted_rows_after_reopen() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store.append_batch(vec![row(1, 3)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1, 7)]).unwrap();
    store.flush().unwrap();
    store.compact().unwrap();
    // A late write with a higher sequence than any source block.
    store.append_batch(vec![row(1, 99)]).unwrap();
    assert_eq!(
        store
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap()
            .rows[0]
            .value,
        99
    );
    drop(store);
    let store = Engine::open(&path).unwrap();
    let answer = store
        .scan_raw(span(0, 2), &QueryOptions::default())
        .unwrap();
    assert_eq!(answer.rows[0].value, 99);
    assert_eq!(answer.rows[0].stamp.batch_seq, 3);
}

#[test]
fn plan_and_commit_observe_the_same_generation_only() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(1, 1)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1, 2)]).unwrap();
    store.flush().unwrap();
    let stale = store.plan_compact(None).unwrap();
    // Any publication (here another compaction of the same blocks) advances
    // the generation and must invalidate the frozen plan.
    assert_eq!(store.publish_compact(stale).unwrap().retired.len(), 2);
    let plan = store.plan_compact(None).unwrap();
    assert!(plan.is_empty());
    assert!(store.publish_compact(plan).unwrap().replacements.is_empty());
}

#[test]
fn a_stale_compaction_plan_is_rejected() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(1, 1)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1, 2)]).unwrap();
    store.flush().unwrap();
    let stale = store.plan_compact(None).unwrap();
    store.append_batch(vec![row(1, 3)]).unwrap();
    store.flush().unwrap();
    assert_eq!(store.publish_compact(stale), Err(Error::StalePlan));
}

#[test]
fn disjoint_blocks_are_left_alone_and_empty_stores_compact_to_nothing() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    assert!(store.plan_compact(None).unwrap().is_empty());
    store.append_batch(vec![row(1, 1)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(20_000, 2)]).unwrap();
    store.flush().unwrap();
    assert!(store.plan_compact(None).unwrap().is_empty());
    assert!(store.compact().unwrap().replacements.is_empty());
    assert_eq!(blocks(&store, Kind::Raw).len(), 2);
}

#[test]
fn a_reader_frozen_before_compaction_keeps_reading_its_source_blocks() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(1, 3)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1, 7)]).unwrap();
    store.flush().unwrap();
    let snapshot = store.pin_view().unwrap();
    let fixed = snapshot
        .scan_raw(span(0, 2), &QueryOptions::default())
        .unwrap();
    let sources = blocks(&store, Kind::Raw);
    let receipt = store.compact().unwrap();
    assert_eq!(receipt.retired, sources);
    // The old view is pinned, so collection must not reclaim the sources yet.
    assert!(store.collect().unwrap().is_empty());
    assert_eq!(
        store.inspect_view().unwrap().retired,
        sources
            .iter()
            .map(|&id| (Kind::Raw, id))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        snapshot
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap(),
        fixed
    );
    drop(snapshot);
    assert_eq!(store.collect().unwrap(), sources);
    assert!(store.collect().unwrap().is_empty());
    assert_eq!(
        store
            .run_window(span(0, 2), &QueryOptions::default())
            .unwrap()
            .windows[0]
            .stats
            .unwrap()
            .sum,
        7
    );
}

#[test]
fn compacting_does_not_disturb_archived_rollups_and_reopen_still_serves_them() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store
        .append_batch(vec![row(-20_000, 1), row(-15_000, 2)])
        .unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(-20_000, 5)]).unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    let windows = store
        .run_window(span(-20_000, -10_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(windows.windows[0].coverage, Coverage::Rollup);
    // -20_000 and -15_000 both fall in the -20_000 bucket; the late write
    // replaces the older -20_000 value, so the bucket sums to 5 + 2.
    assert_eq!(windows.windows[0].stats.unwrap().sum, 7);
    // The rollup tier is untouched by raw compaction.
    let rollups = blocks(&store, Kind::Rollup);
    store.compact().unwrap();
    assert_eq!(blocks(&store, Kind::Rollup), rollups);
    drop(store);
    let store = Engine::open(&path).unwrap();
    assert_eq!(
        store
            .run_window(span(-20_000, -10_000), &QueryOptions::default())
            .unwrap(),
        windows
    );
}

#[test]
fn span_filter_limits_compaction_to_overlapping_groups() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(1, 1)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1, 2)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(50_000, 3)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(50_000, 4)]).unwrap();
    store.flush().unwrap();
    let plan = store.plan_compact(Some(span(0, 10))).unwrap();
    assert_eq!(plan.groups().count(), 1);
    let receipt = store.publish_compact(plan).unwrap();
    assert_eq!(receipt.retired.len(), 2);
    assert_eq!(blocks(&store, Kind::Raw).len(), 3);
}

#[test]
fn the_native_overlap_fixture_compacts_without_changing_answers() {
    let d = Dir::new();
    let path = d.store();
    copy_fixture("overlap", &path);
    let store = Engine::open(&path).unwrap();
    let options = QueryOptions::metric("reading");
    let before = store.scan_raw(span(-20_000, 20_000), &options).unwrap();
    let before_windows = store.run_window(span(-20_000, 20_000), &options).unwrap();
    assert_eq!(blocks(&store, Kind::Raw).len(), 2);

    let receipt = store.compact().unwrap();
    assert_eq!(receipt.retired.len(), 2);
    assert_eq!(blocks(&store, Kind::Raw).len(), 1);
    assert_eq!(
        store
            .scan_raw(span(-20_000, 20_000), &options)
            .unwrap()
            .rows,
        before.rows
    );
    assert_eq!(
        store
            .run_window(span(-20_000, 20_000), &options)
            .unwrap()
            .windows,
        before_windows.windows
    );
    drop(store);
    let store = Engine::open(&path).unwrap();
    assert_eq!(
        store
            .scan_raw(span(-20_000, 20_000), &options)
            .unwrap()
            .rows,
        before.rows
    );
}

#[test]
fn a_damaged_source_block_fails_compaction_without_publishing() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(1, 1)]).unwrap();
    let source = store.flush().unwrap().block.unwrap();
    store.append_batch(vec![row(1, 2)]).unwrap();
    store.flush().unwrap();
    let generation = store.inspect_view().unwrap().view.generation;
    let path = d.store().join(format!("raw-{source:016x}.blk.v1"));
    let bytes = std::fs::read(&path).unwrap();
    let mut damaged = bytes.clone();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&path, &damaged).unwrap();
    assert!(matches!(
        store.plan_compact(None),
        Err(Error::Corrupt { .. })
    ));
    assert_eq!(store.inspect_view().unwrap().view.generation, generation);
    std::fs::write(&path, &bytes).unwrap();
    assert_eq!(store.plan_compact(None).unwrap().groups().count(), 1);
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

#[test]
fn block_sync_fault_leaves_an_unreferenced_replacement_that_collects_cleanly() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store.append_batch(vec![row(1, 1)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1, 2)]).unwrap();
    store.flush().unwrap();
    let sources = blocks(&store, Kind::Raw);
    let before = store
        .scan_raw(span(0, 2), &QueryOptions::default())
        .unwrap();
    drop(store);

    let store = Engine::open_with(
        &path,
        Arc::new(SystemClock),
        Arc::new(Fail(FaultPoint::AfterBlockSync)),
    )
    .unwrap();
    assert_eq!(store.compact(), Err(Error::Injected("after_block_sync")));
    // The orphaned replacement is not referenced; the sources stay live.
    let view = store.inspect_view().unwrap();
    assert_eq!(view.view.active.len(), 2);
    assert_eq!(view.orphaned.len(), 1);
    assert_eq!(
        store
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap()
            .rows,
        before.rows
    );
    assert_eq!(store.collect().unwrap().len(), 1);
    drop(store);

    let store = Engine::open(&path).unwrap();
    assert_eq!(blocks(&store, Kind::Raw), sources);
    assert_eq!(
        store
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap()
            .rows,
        before.rows
    );
    assert_eq!(store.compact().unwrap().retired, sources);
    assert_eq!(blocks(&store, Kind::Raw).len(), 1);
}

#[test]
fn before_current_fault_recovers_to_the_old_generation() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store.append_batch(vec![row(1, 1)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1, 2)]).unwrap();
    store.flush().unwrap();
    let sources = blocks(&store, Kind::Raw);
    let before = store
        .scan_raw(span(0, 2), &QueryOptions::default())
        .unwrap();
    drop(store);

    let store = Engine::open_with(
        &path,
        Arc::new(SystemClock),
        Arc::new(Fail(FaultPoint::BeforeCurrent)),
    )
    .unwrap();
    assert_eq!(store.compact(), Err(Error::Injected("before_current")));
    assert_eq!(blocks(&store, Kind::Raw), sources);
    assert_eq!(
        store
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap()
            .rows,
        before.rows
    );

    let mut status = store.inspect_view().unwrap();
    assert_eq!(status.view.generation, 2);
    assert_eq!(status.staged.len(), 1);
    drop(store);
    let store = Engine::open(&path).unwrap();
    status = store.inspect_view().unwrap();
    assert_eq!(status.view.generation, 2);
    assert_eq!(blocks(&store, Kind::Raw), sources);
    store.collect_artifacts().unwrap();
    assert_eq!(
        store
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap()
            .rows,
        before.rows
    );
}

#[test]
fn retention_after_compaction_rolls_up_the_merged_winners_exactly() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store
        .append_batch(vec![row(-20_000, 1), row(-15_000, 2)])
        .unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(-20_000, 7)]).unwrap();
    store.flush().unwrap();
    drop(store);
    let store = Engine::open(&path).unwrap();
    store.compact().unwrap();
    let receipt = store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    assert_eq!(receipt.source_blocks.len(), 1);
    let window = store
        .run_window(span(-20_000, -10_000), &QueryOptions::default())
        .unwrap()
        .windows[0];
    assert_eq!(window.coverage, Coverage::Rollup);
    assert_eq!(window.stats.unwrap().sum, 9);

    let audit = store.audit_storage().unwrap();
    assert_eq!(audit.raw.blocks, 0);
    assert_eq!(audit.rollup.records, 1);
    drop(store);
    let store = Engine::open(&path).unwrap();
    assert_eq!(
        store
            .run_window(span(-20_000, -10_000), &QueryOptions::default())
            .unwrap()
            .windows[0],
        window
    );
}

#[test]
fn compaction_drops_shadowed_versions_so_the_row_count_falls() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    for version in 0..8i64 {
        store.append_batch(vec![row(1, version)]).unwrap();
        store.flush().unwrap();
    }
    let before = store
        .inspect_view()
        .unwrap()
        .view
        .active
        .iter()
        .map(|b| b.rows)
        .sum::<usize>();
    assert_eq!(before, 8);
    let receipt = store.compact().unwrap();
    assert_eq!(receipt.replacements.len(), 1);
    assert_eq!(receipt.replacements[0].rows, 1);
    assert_eq!(receipt.retired.len(), 8);
    assert_eq!(
        store
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap()
            .rows[0]
            .value,
        7
    );
}

#[test]
fn repeated_compaction_chains_provenance_and_preserves_winners() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store.append_batch(vec![row(1, 1)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1, 2)]).unwrap();
    store.flush().unwrap();
    let first = store.compact().unwrap();
    let merged = first.replacements[0].block;
    // A third overlapping block triggers a second compaction that includes the
    // previously compacted block as a source.
    store.append_batch(vec![row(1, 3)]).unwrap();
    store.flush().unwrap();
    let before = store
        .scan_raw(span(0, 2), &QueryOptions::default())
        .unwrap();
    let second = store.compact().unwrap();
    assert_eq!(second.retired, vec![merged, merged + 1]);
    let block = store.inspect_view().unwrap().view.active[0].clone();
    assert_eq!(block.source_blocks, vec![merged, merged + 1]);
    assert_eq!(
        store
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap()
            .rows,
        before.rows
    );
    drop(store);
    let store = Engine::open(&path).unwrap();
    assert_eq!(
        store
            .scan_raw(span(0, 2), &QueryOptions::default())
            .unwrap()
            .rows,
        before.rows
    );
}

#[test]
fn disjoint_overlap_clusters_compact_into_separate_replacements() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    for time in [1i64, 1, 50_000, 50_000] {
        store.append_batch(vec![row(time, time)]).unwrap();
        store.flush().unwrap();
    }
    let before = store
        .scan_raw(span(0, 60_000), &QueryOptions::default())
        .unwrap();
    let plan = store.plan_compact(None).unwrap();
    assert_eq!(plan.groups().count(), 2);
    let receipt = store.publish_compact(plan).unwrap();
    assert_eq!(receipt.replacements.len(), 2);
    assert_eq!(receipt.retired.len(), 4);
    assert_eq!(blocks(&store, Kind::Raw).len(), 2);
    assert_eq!(
        store
            .scan_raw(span(0, 60_000), &QueryOptions::default())
            .unwrap()
            .rows,
        before.rows
    );
}
