mod common;

use common::span;
use common::Dir;
use std::collections::BTreeMap;
use stratats::{
    Config, Coverage, Engine, Input, Policy, QueryOptions, RetentionClass, SeriesKey, TILE_MS,
};

const TILE: i64 = TILE_MS;

fn two_class_config() -> Config {
    // `fast` retires raw after one tile and rollups after two; `slow` keeps
    // raw for three tiles and rollups for four. The default class mirrors
    // `fast` so legacy single-metric stores behave exactly as before.
    let mut config = Config {
        history_start: -4 * TILE,
        policy: Policy {
            raw_ttl_ms: TILE,
            rollup_ttl_ms: 2 * TILE,
        },
        classes: vec![
            RetentionClass {
                name: "fast".to_owned(),
                policy: Policy {
                    raw_ttl_ms: TILE,
                    rollup_ttl_ms: 2 * TILE,
                },
            },
            RetentionClass {
                name: "slow".to_owned(),
                policy: Policy {
                    raw_ttl_ms: 3 * TILE,
                    rollup_ttl_ms: 4 * TILE,
                },
            },
        ],
        ..Config::default()
    };
    config
        .metric_classes
        .insert("temp".to_owned(), "fast".to_owned());
    config
        .metric_classes
        .insert("cpu".to_owned(), "slow".to_owned());
    config.validate().unwrap();
    config
}

fn input(metric: &str, time: i64, value: i64) -> Input {
    Input::new(SeriesKey::new(metric, Vec::new()).unwrap(), time, value)
}

fn temp_key() -> SeriesKey {
    SeriesKey::new("temp", Vec::new()).unwrap()
}
fn cpu_key() -> SeriesKey {
    SeriesKey::new("cpu", Vec::new()).unwrap()
}

#[test]
fn fast_and_slow_metrics_show_their_own_tier_in_one_range_query() {
    let d = Dir::new();
    let store = Engine::create(d.store(), two_class_config()).unwrap();
    // Both metrics share the same timestamps and therefore land in one block.
    let rows = vec![
        input("temp", -2 * TILE + 1, 10),
        input("cpu", -2 * TILE + 1, 20),
        input("temp", -TILE + 1, 11),
        input("cpu", -TILE + 1, 21),
    ];
    store.append_batch(rows).unwrap();
    store.flush().unwrap();

    // At now=0: fast raw target is -TILE (raw below -TILE retired), slow raw
    // target is -3*TILE, so both its tiles are still raw-readable.
    store
        .apply_tick(store.plan_tick(0).unwrap())
        .unwrap();

    let opt = QueryOptions::default();
    let windows = store
        .run_window(span(-2 * TILE, 0), &opt)
        .unwrap();
    let by: BTreeMap<(String, i64), Coverage> = windows
        .windows
        .iter()
        .map(|w| {
            let series = windows.series.iter().find(|s| s.id == w.series).unwrap();
            (
                (series.key.metric().to_owned(), w.bucket_start),
                w.coverage,
            )
        })
        .collect();

    // Find series ids via catalog.
    let temp_series = windows.series.iter().find(|s| s.key == temp_key()).unwrap();
    let cpu_series = windows.series.iter().find(|s| s.key == cpu_key()).unwrap();

    // Fast metric's old tile is rollup; slow metric keeps raw points there.
    let old_bucket = crate_floor(-2 * TILE + 1);
    assert_eq!(
        by[&("temp".to_owned(), old_bucket)],
        Coverage::Rollup,
        "fast metric should be rolled up"
    );
    assert_eq!(
        by[&("cpu".to_owned(), old_bucket)],
        Coverage::Raw,
        "slow metric must still read raw points in the same range"
    );
    assert_ne!(temp_series.id, cpu_series.id);

    // Raw scan returns only the slow metric's still-live old point; the fast
    // metric's retired point is absent and reported through coverage gaps.
    let raw = store
        .scan_raw(span(-2 * TILE, -TILE), &QueryOptions::default())
        .unwrap();
    let values: Vec<i64> = raw.rows.iter().map(|r| r.value).collect();
    assert!(values.contains(&20), "slow raw point survives: {values:?}");
    assert!(!values.contains(&10), "fast raw point retired: {values:?}");
}

fn crate_floor(time: i64) -> i64 {
    (time.div_euclid(10_000)) * 10_000
}

#[test]
fn a_shared_block_is_not_reclaimed_until_every_class_retires_it() {
    let d = Dir::new();
    let store = Engine::create(d.store(), two_class_config()).unwrap();
    store
        .append_batch(vec![
            input("temp", -2 * TILE + 1, 1),
            input("cpu", -2 * TILE + 1, 2),
        ])
        .unwrap();
    let shared = store.flush().unwrap().block.unwrap();

    // First tick retires fast raw for the old tile but slow keeps it live.
    store.apply_tick(store.plan_tick(0).unwrap()).unwrap();
    assert!(
        store.collect().unwrap().is_empty(),
        "shared block stays while slow class still reads raw points"
    );
    let inspect = store.inspect_view().unwrap();
    assert!(
        inspect
            .view
            .active
            .iter()
            .any(|b| b.id == shared && b.classes.len() == 2),
        "block descriptor records both classes"
    );

    // Advance enough that the slow class's raw frontier also passes the block.
    store.apply_tick(store.plan_tick(TILE).unwrap()).unwrap();
    store.apply_tick(store.plan_tick(2 * TILE).unwrap()).unwrap();
    let retired: Vec<_> = store
        .inspect_view()
        .unwrap()
        .retired
        .iter()
        .map(|(_, id)| *id)
        .collect();
    assert!(
        retired.contains(&shared),
        "block retires only after both classes move past it: {retired:?}"
    );
}

#[test]
fn rollup_coverage_is_published_together_with_each_class_frontier() {
    let d = Dir::new();
    let store = Engine::create(d.store(), two_class_config()).unwrap();
    store
        .append_batch(vec![input("temp", -2 * TILE + 1, 7)])
        .unwrap();
    store.flush().unwrap();
    let receipt = store
        .apply_tick(store.plan_tick(0).unwrap())
        .unwrap();

    // The fast class advanced; a rollup block covering its retiring tile is
    // published in the same generation as its new frontier.
    let fast = receipt
        .class_decisions
        .iter()
        .find(|c| c.class == "fast")
        .unwrap();
    assert!(fast.raw_after > fast.raw_before);
    let inspect = store.inspect_view().unwrap();
    let frontier = inspect
        .view
        .classes
        .iter()
        .find(|f| f.class == "fast")
        .unwrap();
    assert_eq!(frontier.raw_floor, fast.raw_after);
    let has_cover = inspect.view.active.iter().any(|b| {
        b.kind == stratats::blocks::Kind::Rollup
            && b.classes == vec!["fast".to_owned()]
            && b.span.end == frontier.raw_floor
    });
    assert!(has_cover, "frontier and rollup cover publish together");

    // Reopening reproduces the same per-class frontiers and coverage.
    drop(store);
    let reopened = Engine::open(d.store()).unwrap();
    let again = reopened.inspect_view().unwrap();
    assert_eq!(again.view.classes, inspect.view.classes);
    let windows = reopened
        .run_window(span(-2 * TILE, -TILE), &QueryOptions::metric("temp"))
        .unwrap();
    assert_eq!(windows.windows[0].coverage, Coverage::Rollup);
    assert_eq!(windows.windows[0].stats.unwrap().sum, 7);
}

#[test]
fn extending_a_ttl_never_reopens_a_retired_interval() {
    let d = Dir::new();
    let store = Engine::create(d.store(), two_class_config()).unwrap();
    store
        .append_batch(vec![input("temp", -2 * TILE + 1, 5)])
        .unwrap();
    store.flush().unwrap();
    // Retire the fast class's old raw tile.
    store.apply_tick(store.plan_tick(0).unwrap()).unwrap();
    let before = store.inspect_view().unwrap().view.classes.clone();
    let old_floor = before
        .iter()
        .find(|f| f.class == "fast")
        .unwrap()
        .raw_floor;

    // Lengthen the fast TTL dramatically. The durable floor must not move.
    store
        .update_policies(
            Policy {
                raw_ttl_ms: TILE,
                rollup_ttl_ms: 2 * TILE,
            },
            vec![
                RetentionClass {
                    name: "fast".to_owned(),
                    policy: Policy {
                        raw_ttl_ms: 100 * TILE,
                        rollup_ttl_ms: 200 * TILE,
                    },
                },
                RetentionClass {
                    name: "slow".to_owned(),
                    policy: Policy {
                        raw_ttl_ms: 3 * TILE,
                        rollup_ttl_ms: 4 * TILE,
                    },
                },
            ],
        )
        .unwrap();
    let after = store.inspect_view().unwrap().view.classes.clone();
    assert_eq!(before, after, "frontiers are unchanged by a TTL extension");

    // Writing below the published floor is still rejected.
    let err = store.append_batch(vec![input("temp", old_floor - 1, 9)]);
    assert!(matches!(err, Err(stratats::Error::TooLate { .. })));

    // The retired interval still presents as rollup, never as raw coverage.
    let windows = store
        .run_window(span(-2 * TILE, -TILE), &QueryOptions::metric("temp"))
        .unwrap();
    assert_eq!(windows.windows[0].coverage, Coverage::Rollup);
}

#[test]
fn policy_update_cannot_change_class_topology() {
    let d = Dir::new();
    let store = Engine::create(d.store(), two_class_config()).unwrap();
    // Adding a brand new class through a policy update is rejected.
    let err = store.update_policies(
        Policy {
            raw_ttl_ms: TILE,
            rollup_ttl_ms: 2 * TILE,
        },
        vec![
            RetentionClass {
                name: "fast".to_owned(),
                policy: Policy {
                    raw_ttl_ms: TILE,
                    rollup_ttl_ms: 2 * TILE,
                },
            },
            RetentionClass {
                name: "brand_new".to_owned(),
                policy: Policy {
                    raw_ttl_ms: TILE,
                    rollup_ttl_ms: 2 * TILE,
                },
            },
        ],
    );
    assert!(matches!(err, Err(stratats::Error::Invalid(_))));
}

#[test]
fn config_parses_named_classes_and_assignments() {
    let text = "\
history_start = -240000
raw_ttl_ms = 60000
rollup_ttl_ms = 120000
fast.raw_ttl_ms = 60000
fast.rollup_ttl_ms = 120000
slow.raw_ttl_ms = 180000
slow.rollup_ttl_ms = 360000
assign.temp = fast
assign.cpu = slow
";
    let config = Config::parse(text).unwrap();
    assert_eq!(config.class_names(), vec!["", "fast", "slow"]);
    assert_eq!(config.class_for_metric("temp"), "fast");
    assert_eq!(config.class_for_metric("cpu"), "slow");
    assert_eq!(config.class_for_metric("unknown"), "");

    // Assigning to an undeclared class is an error.
    let bad = Config::parse("assign.x = ghost\nraw_ttl_ms = 60000\nrollup_ttl_ms = 120000\n");
    assert!(matches!(bad, Err(stratats::Error::Invalid(_))));
}

#[test]
fn per_class_rollups_feed_separate_buckets_in_a_shared_range() {
    let d = Dir::new();
    let store = Engine::create(d.store(), two_class_config()).unwrap();
    store
        .append_batch(vec![
            input("temp", -2 * TILE + 1, 3),
            input("temp", -2 * TILE + 2, 4),
            input("cpu", -2 * TILE + 1, 5),
        ])
        .unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(0).unwrap()).unwrap();

    let windows = store
        .run_window(span(-2 * TILE, -TILE), &QueryOptions::default())
        .unwrap();
    let temp = windows
        .series
        .iter()
        .find(|s| s.key.metric() == "temp")
        .unwrap();
    let cpu = windows
        .series
        .iter()
        .find(|s| s.key.metric() == "cpu")
        .unwrap();

    let temp_window = windows
        .windows
        .iter()
        .find(|w| w.series == temp.id)
        .unwrap();
    let cpu_window = windows
        .windows
        .iter()
        .find(|w| w.series == cpu.id)
        .unwrap();

    // Fast metric rolled up: exact count and sum preserved.
    assert_eq!(temp_window.coverage, Coverage::Rollup);
    let stats = temp_window.stats.unwrap();
    assert_eq!(stats.count, 2);
    assert_eq!(stats.sum, 7);
    // Slow metric still raw but window aggregates its points identically.
    assert_eq!(cpu_window.coverage, Coverage::Raw);
    assert_eq!(cpu_window.stats.unwrap().sum, 5);
}

#[test]
fn each_class_advances_under_its_own_work_limit() {
    let d = Dir::new();
    let mut config = two_class_config();
    config.max_tiles = 1;
    let store = Engine::create(d.store(), config).unwrap();
    store
        .append_batch(vec![
            input("temp", -3 * TILE + 1, 1),
            input("cpu", -3 * TILE + 1, 2),
        ])
        .unwrap();
    store.flush().unwrap();

    // Both classes have far to travel; one tile per class per tick means both
    // make progress independently and the tick reports WorkLimit.
    let plan = store.plan_tick(0).unwrap();
    assert_eq!(plan.decision().stop, stratats::Stop::WorkLimit);
    let receipt = store.apply_tick(plan).unwrap();
    let fast = receipt
        .class_decisions
        .iter()
        .find(|c| c.class == "fast")
        .unwrap();
    let slow = receipt
        .class_decisions
        .iter()
        .find(|c| c.class == "slow")
        .unwrap();
    assert_eq!(fast.raw_after - fast.raw_before, TILE);
    assert_eq!(slow.raw_after - slow.raw_before, TILE);
}

#[test]
fn a_late_write_to_a_retiring_class_invalidates_the_plan() {
    let d = Dir::new();
    let store = Engine::create(d.store(), two_class_config()).unwrap();
    store
        .append_batch(vec![input("temp", -2 * TILE + 1, 1)])
        .unwrap();
    store.flush().unwrap();
    let stale = store.plan_tick(0).unwrap();
    // Touch the fast class's retiring tile after the plan was captured.
    store
        .append_batch(vec![input("temp", -2 * TILE + 2, 9)])
        .unwrap();
    assert_eq!(
        store.apply_tick(stale),
        Err(stratats::Error::StalePlan)
    );
    // A fresh plan incorporates the late write.
    let receipt = store
        .apply_tick(store.plan_tick(0).unwrap())
        .unwrap();
    let windows = store
        .run_window(span(-2 * TILE, -TILE), &QueryOptions::metric("temp"))
        .unwrap();
    assert_eq!(windows.windows[0].coverage, Coverage::Rollup);
    assert_eq!(windows.windows[0].stats.unwrap().sum, 10);
    let _ = receipt;
}

#[test]
fn upgraded_v1_store_keeps_the_default_policy_and_single_class() {
    let d = Dir::new();
    let path = d.store();
    common::copy_fixture("hybrid", &path);
    let store = Engine::open(&path).unwrap();
    let inspect = store.inspect_view().unwrap();
    // Upgraded store exposes exactly one, default, class.
    assert_eq!(inspect.view.classes.len(), 1);
    assert_eq!(inspect.view.classes[0].class, "");
    // Every legacy block is owned by the default class.
    assert!(inspect
        .view
        .active
        .iter()
        .all(|b| b.classes == vec![String::new()]));
    // A policy update cannot introduce a class the v1 store never had.
    let err = store.update_policies(
        Policy {
            raw_ttl_ms: TILE,
            rollup_ttl_ms: 2 * TILE,
        },
        vec![RetentionClass {
            name: "new".to_owned(),
            policy: Policy {
                raw_ttl_ms: TILE,
                rollup_ttl_ms: 2 * TILE,
            },
        }],
    );
    assert!(matches!(err, Err(stratats::Error::Invalid(_))));
}

#[test]
fn per_class_frontiers_and_covers_survive_reopen() {
    let d = Dir::new();
    let store = Engine::create(d.store(), two_class_config()).unwrap();
    store
        .append_batch(vec![
            input("temp", -2 * TILE + 1, 3),
            input("cpu", -2 * TILE + 1, 4),
        ])
        .unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(0).unwrap()).unwrap();
    let before = store.inspect_view().unwrap();
    let frontiers = before.view.classes.clone();
    drop(store);

    let reopened = Engine::open(d.store()).unwrap();
    let after = reopened.inspect_view().unwrap();
    assert_eq!(after.view.classes, frontiers);
    // Block class membership round-trips through the v2 manifest.
    let shared = after
        .view
        .active
        .iter()
        .find(|b| b.kind == stratats::blocks::Kind::Raw);
    // The raw block may already be retired for fast but still active for slow;
    // either way any surviving raw block retains both classes.
    if let Some(block) = shared {
        assert_eq!(block.classes, vec!["fast".to_owned(), "slow".to_owned()]);
    }
    // Both tiers still resolve correctly after reopening.
    let windows = reopened
        .run_window(span(-2 * TILE, -TILE), &QueryOptions::default())
        .unwrap();
    let tiers: Vec<Coverage> = windows
        .windows
        .iter()
        .map(|w| w.coverage)
        .collect();
    assert!(tiers.contains(&Coverage::Rollup));
    assert!(tiers.contains(&Coverage::Raw));
}

#[test]
fn raw_query_reports_per_class_coverage_segments() {
    let d = Dir::new();
    let store = Engine::create(d.store(), two_class_config()).unwrap();
    store
        .append_batch(vec![
            input("temp", -2 * TILE + 1, 3),
            input("cpu", -2 * TILE + 1, 4),
        ])
        .unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(0).unwrap()).unwrap();

    let result = store
        .scan_raw(span(-3 * TILE, 0), &QueryOptions::default())
        .unwrap();
    // The authoritative guarantee: in a shared block the fast class's retired
    // point is filtered per-series while the slow class's raw point survives.
    let values: Vec<i64> = result.rows.iter().map(|r| r.value).collect();
    assert_eq!(values, vec![4], "only the slow class stays raw: {values:?}");
    assert!(
        result
            .coverage
            .iter()
            .any(|c| c.coverage == Coverage::Raw),
        "a raw segment is reported for the still-live class"
    );

    // Widening the request past the slow class's own raw floor adds an
    // uncovered segment where neither selected series keeps raw points.
    let wide = store
        .scan_raw(span(-4 * TILE, 0), &QueryOptions::default())
        .unwrap();
    let kinds: Vec<Coverage> = wide.coverage.iter().map(|c| c.coverage).collect();
    assert!(kinds.contains(&Coverage::Raw));
    assert!(
        kinds.contains(&Coverage::Uncovered),
        "the region below every selected class's raw floor is uncovered: {kinds:?}"
    );
}
