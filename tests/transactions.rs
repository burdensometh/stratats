mod common;

use common::{conf, key, row, span, Dir};
use stratats::{Config, Coverage, Engine, Error, Input, Predicate, QueryOptions, SeriesKey, Span};

#[test]
fn insertion_and_canonical_keys_are_atomic() {
    let d = Dir::new();
    let cfg = Config {
        max_series: 2,
        max_series_per_metric: 2,
        ..conf()
    };
    let engine = Engine::create(d.store(), cfg).unwrap();
    let a = key("reading", &[("z", "4"), ("a", "")]);
    let b = key("reading", &[("a", ""), ("z", "4")]);
    let receipt = engine
        .append_batch(vec![Input::new(a, 1, 7), Input::new(b, 1, 11)])
        .unwrap();
    assert_eq!(receipt.new_series.len(), 1);
    assert_eq!(
        engine
            .scan_raw(span(0, 10), &QueryOptions::default())
            .unwrap()
            .rows[0]
            .value,
        11
    );
    assert!(matches!(
        engine.append_batch(vec![row(2, 5), row(-120_001, 1)]),
        Err(Error::TooLate { .. })
    ));
    assert_eq!(engine.inspect_view().unwrap().known_series, 1);
    assert_eq!(engine.inspect_view().unwrap().visible_sequence, 1);
    assert!(SeriesKey::new(
        "m",
        vec![("a".into(), "1".into()), ("a".into(), "2".into())]
    )
    .is_err());
    assert!(matches!(
        engine.append_batch(vec![row(2, 5), Input::new(key("extra", &[]), 4, 1)]),
        Err(Error::Limit(_))
    ));
    let receipt = engine.append_batch(vec![row(2, 5)]).unwrap();
    assert_eq!(receipt.sequence, 2);
    assert_eq!(receipt.new_series[0].id, 2);
}

#[test]
fn labels_distinguish_empty_value_and_missing_name() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    for (labels, value) in [
        (vec![("zone", "")], 1),
        (vec![], 2),
        (vec![("zone", "west")], 3),
    ] {
        engine
            .append_batch(vec![Input::new(key("reading", &labels), 10, value)])
            .unwrap();
    }
    engine.flush().unwrap();
    drop(engine);
    let engine = Engine::open(d.store()).unwrap();
    for (predicate, expected) in [
        (Predicate::Equal("zone".into(), String::new()), vec![1]),
        (Predicate::NotEqual("zone".into(), "west".into()), vec![1]),
        (Predicate::Missing("zone".into()), vec![2]),
        (Predicate::Exists("zone".into()), vec![1, 3]),
    ] {
        let options = QueryOptions::metric("reading").with(predicate);
        let raw = engine.scan_raw(span(0, 100), &options).unwrap();
        assert_eq!(
            raw.rows.into_iter().map(|s| s.value).collect::<Vec<_>>(),
            expected
        );
        let windows = engine.run_window(span(0, 100), &options).unwrap();
        assert_eq!(windows.series, raw.series);
        assert_eq!(
            windows
                .windows
                .iter()
                .map(|w| w.stats.unwrap().sum as i64)
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn frozen_reads_keep_catalog_and_head_together() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    engine.append_batch(vec![row(1, 3), row(1, 5)]).unwrap();
    let pinned = engine.pin_view().unwrap();
    engine.flush().unwrap();
    engine
        .append_batch(vec![row(1, 8), Input::new(key("new", &[]), 2, 9)])
        .unwrap();
    let current = engine
        .scan_raw(span(0, 3), &QueryOptions::default())
        .unwrap();
    let before = pinned
        .scan_raw(span(0, 3), &QueryOptions::default())
        .unwrap();
    assert_eq!(current.series.len(), 2);
    assert_eq!(before.series.len(), 1);
    assert_eq!(before.rows[0].stamp.ordinal, 1);
    assert_eq!(before.rows[0].value, 5);
    assert_eq!(current.rows[0].value, 8);
    assert_eq!(before.evidence.visible_sequence, 1);
    assert_eq!(current.evidence.visible_sequence, 2);
    drop(engine);
    assert!(matches!(Engine::open(d.store()), Err(Error::InUse)));
    drop(pinned);
    assert!(Engine::open(d.store()).is_ok());
}

#[test]
fn epoch_bounds_and_exact_sum_are_independent_of_i64_addition() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    engine
        .append_batch(vec![
            row(-10_000, i64::MAX),
            row(-1, i64::MAX),
            row(0, i64::MIN),
            row(10_000, 8),
        ])
        .unwrap();
    assert!(matches!(
        engine.scan_raw(Span { start: 3, end: 1 }, &QueryOptions::default()),
        Err(Error::Invalid(_))
    ));
    engine
        .apply_tick(engine.plan_tick(60_000).unwrap())
        .unwrap();
    let result = engine
        .run_window(span(-10_000, 10_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(
        result.windows[0].stats.unwrap().sum,
        i128::from(i64::MAX) * 2
    );
    assert_eq!(result.windows[0].coverage, Coverage::Rollup);
    assert_eq!(result.windows[1].coverage, Coverage::Raw);
    assert_eq!(result.windows[1].stats.unwrap().min, Some(i64::MIN));
}
