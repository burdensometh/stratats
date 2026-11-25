mod common;

use stratats::{Engine, Error, QueryOptions};

use common::{conf, row, span, Dir};

#[test]
fn a_prepared_copy_never_replaces_archived_samples_after_a_late_write() {
    let temp = Dir::new();
    let store = Engine::create(temp.store(), conf()).unwrap();
    store
        .append_batch(vec![row(-61_000, 1), row(-3, 2)])
        .unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(-3, 5)]).unwrap();

    let plan = store.plan_tick(60_000).unwrap();
    let work = plan.work();
    assert_eq!(work.candidates, [1]);
    assert_eq!(work.tiles.len(), 2);
    assert_eq!(work.tiles[0].last_head_write, 0);
    assert_eq!(work.tiles[1].last_head_write, 2);
    let ready = plan.prepare().unwrap();
    assert_eq!(ready.tiles()[0].raw_winners, 1);
    assert_eq!(ready.tiles()[1].bucket_rows, 1);
    assert_eq!(ready.tiles()[1].latest.unwrap().batch_seq, 2);
    assert_eq!(ready.reads().unwrap().shadowed_versions, 1);

    store.append_batch(vec![row(-3, 9)]).unwrap();
    assert_eq!(store.publish_tick(ready), Err(Error::StalePlan));
    let published = store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    assert_eq!(published.tiles[1].latest.unwrap().batch_seq, 3);
    let result = store
        .run_window(span(-10_000, 0), &QueryOptions::default())
        .unwrap();
    assert_eq!(result.windows[0].stats.unwrap().sum, 9);
}
