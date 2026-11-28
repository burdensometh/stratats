mod common;

use common::{conf, key, span, Dir};
use stratats::{ActivityResult, Engine, Error, Gap, Input, QueryOptions};

fn pairs(result: &ActivityResult) -> Vec<(&str, usize)> {
    result
        .values
        .iter()
        .map(|value| (value.value.as_str(), value.series))
        .collect()
}

fn unknown(result: &ActivityResult) -> Vec<(i64, i64, Gap)> {
    result
        .unknown
        .iter()
        .map(|span| (span.span.start, span.span.end, span.gap.unwrap()))
        .collect()
}

/// Seeds one store where the raw floor sits at 0 and rollups cover
/// [-120000, 0): series A spans both tiers, B and F are archived only,
/// C and D are raw only, E belongs to another metric.
fn seed(dir: &Dir) -> Engine {
    let store = Engine::create(dir.store(), conf()).unwrap();
    let rows = vec![
        Input::new(key("reading", &[("site", "north"), ("lane", "fast")]), -15_000, 1),
        Input::new(key("reading", &[("site", "north"), ("lane", "fast")]), 5_000, 2),
        Input::new(key("reading", &[("site", "south"), ("lane", "slow")]), -5_000, 3),
        Input::new(key("reading", &[("site", ""), ("lane", "fast")]), 7_000, 4),
        Input::new(key("reading", &[("lane", "fast")]), 8_000, 5),
        Input::new(key("other", &[("site", "north")]), 9_000, 6),
        Input::new(key("reading", &[("site", "west"), ("lane", "slow")]), -16_000, 7),
    ];
    store.append_batch(rows).unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    store
}

#[test]
fn activity_counts_each_series_once_across_raw_and_rollup() {
    let d = Dir::new();
    let store = seed(&d);
    let options = QueryOptions::metric("reading");

    let result = store
        .label_activity(span(-20_000, 20_000), &options, "site")
        .unwrap();
    // A is active in both tiers yet counts once; the explicit empty value
    // forms its own group; D has no site label and joins no group; E is
    // filtered out by the metric selector.
    assert_eq!(result.series.len(), 5);
    assert_eq!(result.name, "site");
    assert_eq!(unknown(&result), []);
    assert_eq!(
        pairs(&result),
        [("", 1), ("north", 1), ("south", 1), ("west", 1)]
    );
    assert_eq!(result.evidence.blocks, [1, 2]);

    let lanes = store
        .label_activity(span(-20_000, 20_000), &options, "lane")
        .unwrap();
    assert_eq!(pairs(&lanes), [("fast", 3), ("slow", 2)]);

    let missing = store
        .label_activity(span(-20_000, 20_000), &options, "region")
        .unwrap();
    assert_eq!(pairs(&missing), []);
    assert_eq!(unknown(&missing), []);
}

#[test]
fn proven_empty_buckets_and_missing_keys_contribute_no_activity() {
    let d = Dir::new();
    let store = seed(&d);
    let options = QueryOptions::metric("reading");

    // The bucket [-20000,-10000) is archived: B, C and D are proven empty
    // there, so only A and F report activity.
    let archived = store
        .label_activity(span(-20_000, -10_000), &options, "site")
        .unwrap();
    assert_eq!(unknown(&archived), []);
    assert_eq!(pairs(&archived), [("north", 1), ("west", 1)]);

    // The raw-only range proves C and D; D still has no site value.
    let recent = store
        .label_activity(span(0, 20_000), &options, "site")
        .unwrap();
    assert_eq!(pairs(&recent), [("", 1), ("north", 1)]);
    let lanes = store
        .label_activity(span(0, 20_000), &options, "lane")
        .unwrap();
    assert_eq!(pairs(&lanes), [("fast", 3)]);
}

#[test]
fn uncoverable_ranges_are_reported_while_proven_counts_stand() {
    let d = Dir::new();
    let store = seed(&d);
    let options = QueryOptions::metric("reading");

    // History before the configured start is unknown; the covered part of
    // the range still produces the full counts.
    let deep = store
        .label_activity(span(-200_000, 20_000), &options, "site")
        .unwrap();
    assert_eq!(unknown(&deep), [(-200_000, -120_000, Gap::BeforeHistory)]);
    assert_eq!(
        pairs(&deep),
        [("", 1), ("north", 1), ("south", 1), ("west", 1)]
    );

    // A clipped archive bucket cannot prove its samples, so F drops out and
    // the clipped range is reported unknown.
    let clipped = store
        .label_activity(span(-15_000, 20_000), &options, "site")
        .unwrap();
    assert_eq!(unknown(&clipped), [(-15_000, -10_000, Gap::PartialRollup)]);
    assert_eq!(pairs(&clipped), [("", 1), ("north", 1), ("south", 1)]);

    // An empty selection still reports the unknown ranges truthfully.
    let nobody = store
        .label_activity(
            span(-200_000, 20_000),
            &QueryOptions::metric("absent"),
            "site",
        )
        .unwrap();
    assert_eq!(pairs(&nobody), []);
    assert_eq!(unknown(&nobody), [(-200_000, -120_000, Gap::BeforeHistory)]);

    // Expiring the rollup cover turns the old range into an unknown expired
    // range while the retained buckets keep proving their activity.
    store.apply_tick(store.plan_tick(240_000).unwrap()).unwrap();
    let expired = store
        .label_activity(span(-20_000, 20_000), &options, "site")
        .unwrap();
    assert_eq!(unknown(&expired), [(-20_000, 0, Gap::Expired)]);
    assert_eq!(pairs(&expired), [("", 1), ("north", 1)]);
    let lanes = store
        .label_activity(span(-20_000, 20_000), &options, "lane")
        .unwrap();
    assert_eq!(pairs(&lanes), [("fast", 3)]);
}

#[test]
fn unflushed_head_rows_prove_activity() {
    let d = Dir::new();
    let store = seed(&d);
    store.apply_tick(store.plan_tick(240_000).unwrap()).unwrap();
    store
        .append_batch(vec![Input::new(
            key("reading", &[("site", "east")]),
            190_000,
            8,
        )])
        .unwrap();

    let options = QueryOptions::metric("reading");
    let result = store
        .label_activity(span(180_000, 200_000), &options, "site")
        .unwrap();
    assert_eq!(unknown(&result), []);
    assert_eq!(pairs(&result), [("east", 1)]);
    assert!(result.evidence.eligible_head > 0);
}

#[test]
fn activity_rejects_oversized_grids_and_invalid_spans() {
    let d = Dir::new();
    let store = seed(&d);
    let options = QueryOptions::metric("reading");
    assert!(matches!(
        store.label_activity(
            span(-8_000_000_000_000_000, 8_000_000_000_000_000),
            &options,
            "site"
        ),
        Err(Error::Limit("query windows"))
    ));
    let inverted = stratats::Span {
        start: 10,
        end: 10,
    };
    assert!(matches!(
        store.label_activity(inverted, &options, "site"),
        Err(Error::Invalid(_))
    ));
}
