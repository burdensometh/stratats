mod common;

use common::{conf, row, span, Dir};
use std::{
    fs,
    sync::{mpsc, Arc},
};
use stratats::{Engine, Error, Gap, QueryOptions};

#[test]
fn frozen_prefix_can_publish_after_a_new_write_and_trim_only_its_frames() {
    let d = Dir::new();
    let path = d.store();
    let store = Arc::new(Engine::create(&path, conf()).unwrap());
    store.append_batch(vec![row(-1, 1), row(-1, 2)]).unwrap();
    let frozen = store.freeze_prefix().unwrap();
    let old = store.pin_view().unwrap();
    assert_eq!(frozen.covered_before(), 0);
    assert_eq!(frozen.covers_through(), 1);

    let (send, announced) = mpsc::channel();
    let writer = {
        let store = store.clone();
        std::thread::spawn(move || {
            let live = store.append_batch(vec![row(-1, 9), row(42, 4)]).unwrap();
            send.send(live.sequence).unwrap();
        })
    };
    assert_eq!(announced.recv().unwrap(), 2);
    writer.join().unwrap();
    assert_eq!(store.publish_flush(frozen).unwrap().covered_sequence, 1);
    let status = store.inspect_view().unwrap();
    assert_eq!(status.head_rows, 2);
    assert_eq!(status.visible_sequence, 2);
    assert_eq!(
        old.scan_raw(span(-5, 0), &QueryOptions::default())
            .unwrap()
            .rows[0]
            .value,
        2
    );
    assert_eq!(status.view.active[0].source_sequence, 1);
    assert!(
        fs::metadata(path.join(stratats::ingest::WAL_FILE))
            .unwrap()
            .len()
            > 16
    );
    drop(old);
    drop(store);

    let store = Engine::open(&path).unwrap();
    let status = store.inspect_view().unwrap();
    assert_eq!(status.replayed_batches, 1);
    assert_eq!(status.view.covered_sequence, 1);
    let rows = store
        .scan_raw(span(-5, 100), &QueryOptions::default())
        .unwrap()
        .rows;
    assert_eq!(rows.iter().map(|r| r.value).collect::<Vec<_>>(), [9, 4]);
    assert_eq!(store.flush().unwrap().covered_sequence, 2);
    assert_eq!(
        fs::metadata(path.join(stratats::ingest::WAL_FILE))
            .unwrap()
            .len(),
        16
    );
}

#[test]
fn a_second_prefix_cannot_replace_the_generation_it_was_frozen_against() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(-1, 9)]).unwrap();
    let old = store.freeze_prefix().unwrap();
    store.flush().unwrap();
    assert_eq!(store.publish_flush(old), Err(Error::StalePlan));
    assert_eq!(store.inspect_view().unwrap().view.covered_sequence, 1);
}

#[test]
fn metadata_plan_and_execution_agree_on_clipped_archives_and_sources() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(-1, 3), row(5, 9)]).unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    let options = QueryOptions::default();
    let area = span(-10_000, 6);
    let plan = store.explain_window(area, &options).unwrap();
    let actual = store.run_window(area, &options).unwrap();
    assert_eq!(plan.evidence.view_gen, actual.evidence.view_gen);
    assert_eq!(plan.evidence.pages, 0);
    assert_eq!(plan.buckets[0].block, actual.windows[0].rollup_block);
    assert_eq!(plan.raw_candidates.len(), 1);
    assert_eq!(plan.rollup_candidates.len(), 1);
    assert_eq!(actual.windows[1].stats.unwrap().sum, 9);
    assert_eq!(
        store.explain_window(span(-1, 1), &options).unwrap().buckets[0].gap,
        Some(Gap::PartialRollup)
    );
}
