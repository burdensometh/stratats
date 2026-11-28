mod common;

use common::{conf, key, row, span, Dir};
use stratats::{Engine, Error, Input, QueryOptions};

fn values(engine: &Engine, start: i64, end: i64) -> Vec<i64> {
    engine
        .scan_raw(span(start, end), &QueryOptions::default())
        .unwrap()
        .rows
        .into_iter()
        .map(|sample| sample.value)
        .collect()
}

#[test]
fn backfill_fills_only_positions_without_a_winning_sample() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    // One value already flushed into a raw block, one still in the head.
    engine.append_batch(vec![row(1_000, 10)]).unwrap();
    engine.flush().unwrap();
    engine.append_batch(vec![row(2_000, 20)]).unwrap();

    let receipt = engine
        .backfill_batch(vec![
            row(1_000, 99), // occupied in a raw block
            row(2_000, 99), // occupied in the head
            row(3_000, 30), // empty position in a known series
            Input::new(key("reading", &[("site", "south")]), 1_000, 40), // new series
        ])
        .unwrap();
    assert_eq!(receipt.filled, 2);
    assert_eq!(receipt.skipped, 2);
    assert_eq!(receipt.sequence, Some(3));
    assert_eq!(receipt.new_series.len(), 1);

    // Existing values are preserved; only the empty positions were filled.
    assert_eq!(values(&engine, 0, 4_000), vec![10, 20, 30, 40]);
}

#[test]
fn interleaved_online_writes_win_the_final_view() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    // Backfill first, then an online correction supersedes it by stamp.
    let receipt = engine.backfill_batch(vec![row(5_000, 50)]).unwrap();
    assert_eq!((receipt.filled, receipt.skipped), (1, 0));
    engine.append_batch(vec![row(5_000, 51)]).unwrap();
    // Online first, then a backfill of the same position is skipped.
    let receipt = engine
        .backfill_batch(vec![row(5_000, 52), row(6_000, 60)])
        .unwrap();
    assert_eq!((receipt.filled, receipt.skipped), (1, 1));
    assert_eq!(values(&engine, 0, 10_000), vec![51, 60]);
}

#[test]
fn repeated_backfill_writes_nothing_and_stays_durable() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    let batch = || vec![row(1_000, 1), row(2_000, 2)];
    let first = engine.backfill_batch(batch()).unwrap();
    assert_eq!((first.filled, first.skipped), (2, 0));

    // The identical repeat is a no-op: no new samples, no sequence consumed.
    let second = engine.backfill_batch(batch()).unwrap();
    assert_eq!((second.filled, second.skipped), (0, 2));
    assert_eq!(second.sequence, None);
    let inspect = engine.inspect_view().unwrap();
    assert_eq!(inspect.visible_sequence, 1);
    assert_eq!(inspect.head_rows, 2);
    drop(engine);

    // The fills survive a reopen and are still not duplicated.
    let engine = Engine::open(d.store()).unwrap();
    assert_eq!(engine.inspect_view().unwrap().replayed_batches, 1);
    let third = engine.backfill_batch(batch()).unwrap();
    assert_eq!((third.filled, third.skipped), (0, 2));
    assert_eq!(engine.inspect_view().unwrap().visible_sequence, 1);
    assert_eq!(values(&engine, 0, 3_000), vec![1, 2]);
}

#[test]
fn a_batch_touching_expired_raw_history_is_rejected_wholesale() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    engine.append_batch(vec![row(-1, 7)]).unwrap();
    engine.apply_tick(engine.plan_tick(60_000).unwrap()).unwrap();
    assert_eq!(engine.inspect_view().unwrap().view.raw_floor, 0);

    // One row below the raw retention frontier rejects the entire batch...
    assert!(matches!(
        engine.backfill_batch(vec![row(-30_000, 1), row(5_000, 5)]),
        Err(Error::TooLate { .. })
    ));
    // ...including its otherwise valid rows: nothing was written at all.
    let inspect = engine.inspect_view().unwrap();
    assert_eq!(inspect.visible_sequence, 1);
    assert_eq!(inspect.head_rows, 0);

    // Rows at or above the frontier still backfill normally afterwards.
    let receipt = engine.backfill_batch(vec![row(5_000, 5)]).unwrap();
    assert_eq!((receipt.filled, receipt.skipped), (1, 0));
    assert_eq!(values(&engine, 0, 6_000), vec![5]);
}

#[test]
fn flushed_backfill_positions_stay_filled() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    engine
        .backfill_batch(vec![row(1_000, 10), row(2_000, 20)])
        .unwrap();
    engine.flush().unwrap();

    // The flushed positions are now occupied inside a raw block.
    let receipt = engine
        .backfill_batch(vec![row(1_000, 99), row(2_000, 99), row(3_000, 30)])
        .unwrap();
    assert_eq!((receipt.filled, receipt.skipped), (1, 2));
    assert_eq!(values(&engine, 0, 4_000), vec![10, 20, 30]);

    // Window aggregation sees the same winners.
    let windows = engine
        .run_window(span(0, 10_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(windows.windows[0].stats.unwrap().sum, 60);
}

#[test]
fn duplicate_positions_inside_one_batch_follow_ordinal_rules() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    let receipt = engine
        .backfill_batch(vec![row(1_000, 1), row(1_000, 2)])
        .unwrap();
    assert_eq!((receipt.filled, receipt.skipped), (2, 0));
    assert_eq!(values(&engine, 0, 2_000), vec![2]);
}

#[test]
fn backfill_into_a_retiring_tile_invalidates_a_pending_plan() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    engine.append_batch(vec![row(-20_000, 1)]).unwrap();
    engine.flush().unwrap();
    let plan = engine.plan_tick(60_000).unwrap();
    // A fill at an empty position inside a retiring tile counts as a newer
    // write, exactly like an online append there.
    let receipt = engine.backfill_batch(vec![row(-30_000, 7)]).unwrap();
    assert_eq!((receipt.filled, receipt.skipped), (1, 0));
    assert_eq!(engine.apply_tick(plan), Err(Error::StalePlan));

    // Once maintenance reruns, the backfilled value lands in the rollup.
    engine.apply_tick(engine.plan_tick(60_000).unwrap()).unwrap();
    let window = engine
        .run_window(span(-30_000, -20_000), &QueryOptions::default())
        .unwrap()
        .windows[0];
    assert_eq!(window.stats.unwrap().sum, 7);
}

#[test]
fn a_fully_skipped_backfill_leaves_a_pending_plan_valid() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    engine.append_batch(vec![row(-20_000, 1)]).unwrap();
    engine.flush().unwrap();
    let plan = engine.plan_tick(60_000).unwrap();
    // This position is already occupied in the flushed block, so the
    // backfill writes nothing and the prepared plan stays valid.
    let receipt = engine.backfill_batch(vec![row(-20_000, 9)]).unwrap();
    assert_eq!((receipt.filled, receipt.skipped), (0, 1));
    engine.apply_tick(plan).unwrap();
    let window = engine
        .run_window(span(-20_000, -10_000), &QueryOptions::default())
        .unwrap()
        .windows[0];
    assert_eq!(window.stats.unwrap().sum, 1);
}
