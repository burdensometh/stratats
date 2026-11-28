mod common;

use common::{conf, key, row, span, Dir};
use std::sync::Arc;
use stratats::{Config, Engine, Error, Predicate, QueryOptions};

fn engine_with_metric_quota(dir: &Dir, total: usize, per_metric: usize) -> Engine {
    let cfg = Config {
        max_series: total,
        max_series_per_metric: per_metric,
        ..conf()
    };
    Engine::create(dir.store(), cfg).unwrap()
}

#[test]
fn two_batches_competing_for_one_metric_slot_only_one_wins() {
    let d = Dir::new();
    // The metric may hold exactly two series; one is already taken, so a
    // single slot remains for the two incoming batches.
    let engine = engine_with_metric_quota(&d, 8, 2);
    engine.append_batch(vec![row(1, 1)]).unwrap();

    let contender = |tag: &'static str| {
        vec![stratats::Input::new(
            key("reading", &[("site", "north"), ("shard", tag)]),
            2,
            9,
        )]
    };

    let first = engine.append_batch(contender("a"));
    let second = engine.append_batch(contender("b"));
    let outcomes = [first.is_ok(), second.is_ok()];
    assert_eq!(
        outcomes.iter().filter(|ok| **ok).count(),
        1,
        "exactly one of the competing batches must be accepted"
    );

    let accepted = if first.is_ok() {
        first.unwrap()
    } else {
        second.unwrap()
    };
    assert_eq!(accepted.new_series.len(), 1);
    assert_eq!(engine.inspect_view().unwrap().known_series, 2);
    assert!(matches!(
        engine.append_batch(contender("c")),
        Err(Error::Limit(_))
    ));

    // A different metric has its own independent quota.
    engine
        .append_batch(vec![stratats::Input::new(
            key("other", &[("shard", "a")]),
            2,
            5,
        )])
        .unwrap();
    assert_eq!(engine.inspect_view().unwrap().known_series, 3);
}

#[test]
fn over_quota_mixed_batch_rejects_existing_series_samples_atomically() {
    let d = Dir::new();
    let engine = engine_with_metric_quota(&d, 8, 1);
    engine.append_batch(vec![row(1, 10)]).unwrap();

    let existing = key("reading", &[("site", "north")]);
    let fresh = key("reading", &[("site", "east")]);
    let rejected = engine.append_batch(vec![
        // An existing series that would otherwise be overwritten...
        stratats::Input::new(existing.clone(), 1, 999),
        // ...bundled with a new series that breaches the metric quota.
        stratats::Input::new(fresh, 1, 7),
    ]);
    assert!(matches!(rejected, Err(Error::Limit(_))));

    // The whole batch is rejected: no new series and no sample update.
    assert_eq!(engine.inspect_view().unwrap().known_series, 1);
    let rows = engine
        .scan_raw(span(0, 2), &QueryOptions::default())
        .unwrap()
        .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].value, 10);

    // The rejected attempt did not consume a batch sequence.
    let receipt = engine
        .append_batch(vec![stratats::Input::new(existing, 1, 11)])
        .unwrap();
    assert_eq!(receipt.sequence, 2);
    let rows = engine
        .scan_raw(span(0, 2), &QueryOptions::default())
        .unwrap()
        .rows;
    assert_eq!(rows[0].value, 11);
}

#[test]
fn reordered_labels_share_one_series_and_one_quota_slot() {
    let d = Dir::new();
    let engine = engine_with_metric_quota(&d, 8, 1);
    let forward = key("reading", &[("a", "1"), ("b", "2"), ("c", "3")]);
    let reverse = key("reading", &[("c", "3"), ("b", "2"), ("a", "1")]);
    assert_eq!(forward, reverse);

    let receipt = engine
        .append_batch(vec![
            stratats::Input::new(forward, 1, 4),
            stratats::Input::new(reverse, 2, 5),
        ])
        .unwrap();
    assert_eq!(receipt.new_series.len(), 1);
    assert_eq!(engine.inspect_view().unwrap().known_series, 1);

    // Any further genuinely different series for this metric is over quota.
    let other = key("reading", &[("a", "1"), ("b", "2"), ("c", "4")]);
    assert!(matches!(
        engine.append_batch(vec![stratats::Input::new(other, 1, 6)]),
        Err(Error::Limit(_))
    ));
}

#[test]
fn rejected_series_remain_invisible_after_reopen() {
    let d = Dir::new();
    let engine = engine_with_metric_quota(&d, 8, 1);
    engine.append_batch(vec![row(1, 10)]).unwrap();
    let fresh = key("reading", &[("site", "east")]);
    assert!(matches!(
        engine.append_batch(vec![
            stratats::Input::new(key("reading", &[("site", "north")]), 1, 999),
            stratats::Input::new(fresh.clone(), 1, 7),
        ]),
        Err(Error::Limit(_))
    ));
    engine.flush().unwrap();
    drop(engine);

    let reopened = Engine::open(d.store()).unwrap();
    assert_eq!(reopened.inspect_view().unwrap().known_series, 1);

    // Label queries only discover the accepted series, including the
    // rejected label name which must have no postings at all.
    let east = reopened
        .scan_raw(
            span(0, 2),
            &QueryOptions::default().with(Predicate::Equal("site".into(), "east".into())),
        )
        .unwrap();
    assert!(east.series.is_empty());
    assert!(east.rows.is_empty());

    let north = reopened
        .scan_raw(
            span(0, 2),
            &QueryOptions::default().with(Predicate::Equal("site".into(), "north".into())),
        )
        .unwrap();
    assert_eq!(north.series.len(), 1);
    assert_eq!(north.rows.len(), 1);
    assert_eq!(north.rows[0].value, 10);

    // The quota is still enforced after reopening.
    assert!(matches!(
        reopened.append_batch(vec![stratats::Input::new(fresh, 1, 7)]),
        Err(Error::Limit(_))
    ));
}

#[test]
fn one_batch_cannot_spend_the_same_metric_slot_twice() {
    let d = Dir::new();
    let engine = engine_with_metric_quota(&d, 8, 2);
    engine.append_batch(vec![row(1, 10)]).unwrap();

    // Both additions target the already-half-full metric: accepting the
    // first would leave no room for the second, so the whole batch fails.
    let rejected = engine.append_batch(vec![
        stratats::Input::new(key("reading", &[("site", "east")]), 1, 1),
        stratats::Input::new(key("reading", &[("site", "west")]), 1, 2),
    ]);
    assert!(matches!(rejected, Err(Error::Limit(_))));
    assert_eq!(engine.inspect_view().unwrap().known_series, 1);

    // One addition fits and survives.
    engine
        .append_batch(vec![stratats::Input::new(
            key("reading", &[("site", "east")]),
            1,
            1,
        )])
        .unwrap();
    assert_eq!(engine.inspect_view().unwrap().known_series, 2);
}

#[test]
fn concurrent_batches_competing_for_one_slot_accept_exactly_one() {
    let d = Dir::new();
    let engine = Arc::new(engine_with_metric_quota(&d, 8, 2));
    engine.append_batch(vec![row(1, 10)]).unwrap();

    let mut handles = Vec::new();
    for shard in 0..4 {
        let engine = Arc::clone(&engine);
        handles.push(std::thread::spawn(move || {
            engine.append_batch(vec![stratats::Input::new(
                key("reading", &[("shard", &shard.to_string())]),
                2,
                shard,
            )])
        }));
    }
    let accepted = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .filter(Result::is_ok)
        .count();
    assert_eq!(accepted, 1);
    assert_eq!(engine.inspect_view().unwrap().known_series, 2);
}

#[test]
fn quota_defaults_keep_unconfigured_stores_unrestricted_under_global_limit() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    for shard in 0..4 {
        engine
            .append_batch(vec![stratats::Input::new(
                key("reading", &[("shard", &shard.to_string())]),
                1,
                shard,
            )])
            .unwrap();
    }
    assert_eq!(engine.inspect_view().unwrap().known_series, 4);
}
