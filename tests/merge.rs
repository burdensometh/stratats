mod common;

use common::{conf, key, span, Dir};
use stratats::{blocks::Statistics, Config, Coverage, Engine, Input, Predicate, QueryOptions, FRAME_MS};

const KEYS: usize = 100_000;
const VERSIONS: i64 = 16;

fn value(version: i64, time: i64) -> i64 {
    version * 1_000_000 + time
}

/// Sixteen overlapping sources (fifteen sealed blocks plus the unsealed head)
/// rewriting the same 100k time keys must fuse into one winner per key while
/// the merge holds only a handful of candidates at any moment.
#[test]
fn overlapping_sources_fuse_with_bounded_candidates() {
    let temp = Dir::new();
    let store = Engine::create(
        temp.store(),
        Config {
            max_batch: 65_536,
            ..conf()
        },
    )
    .unwrap();
    let series = key("reading", &[("site", "north")]);
    for version in 0..VERSIONS {
        let mut appended = 0;
        while appended < KEYS {
            let take = (KEYS - appended).min(65_536);
            let rows = (appended..appended + take)
                .map(|time| {
                    let time = time as i64;
                    Input::new(series.clone(), time, value(version, time))
                })
                .collect();
            store.append_batch(rows).unwrap();
            appended += take;
        }
        if version < VERSIONS - 1 {
            store.flush().unwrap();
        }
    }

    let result = store
        .scan_raw(span(0, KEYS as i64), &QueryOptions::default())
        .unwrap();
    assert_eq!(result.rows.len(), KEYS);
    assert!(result
        .rows
        .windows(2)
        .all(|pair| pair[0].key() < pair[1].key()));
    for row in &result.rows {
        assert_eq!(row.value, value(VERSIONS - 1, row.time));
    }

    let evidence = &result.evidence;
    assert_eq!(evidence.blocks.len(), (VERSIONS - 1) as usize);
    assert_eq!(evidence.eligible_raw, (VERSIONS - 1) as usize * KEYS);
    assert_eq!(evidence.eligible_head, KEYS);
    assert_eq!(evidence.winner_count, KEYS);
    assert_eq!(evidence.shadowed_versions, (VERSIONS - 1) as usize * KEYS);
    assert_eq!(evidence.peak_candidates, VERSIONS as usize + 1);
    assert!(
        evidence.peak_candidates <= 2 * VERSIONS as usize,
        "fusion held {} candidates",
        evidence.peak_candidates
    );

    // Window aggregation must agree with folding the point query rows.
    let windows = store
        .run_window(span(0, KEYS as i64), &QueryOptions::default())
        .unwrap();
    assert_eq!(windows.windows.len(), KEYS / FRAME_MS as usize);
    for window in &windows.windows {
        assert_eq!(window.coverage, Coverage::Raw);
        let folded = result
            .rows
            .iter()
            .filter(|row| window.span.contains(row.time))
            .fold(Statistics::default(), |mut stats, row| {
                stats.add(row.value).unwrap();
                stats
            });
        assert_eq!(window.stats, Some(folded));
        assert_eq!(window.stats.unwrap().count, FRAME_MS as u64);
    }
}

/// Winners follow write order across disk blocks and the unsealed head for
/// every series independently, with rows in stable `(series, time)` order.
#[test]
fn blocks_and_head_follow_write_order_per_series() {
    let temp = Dir::new();
    let store = Engine::create(temp.store(), conf()).unwrap();
    let sites = ["alpha", "beta", "gamma"];
    let write = |version: i64, base: i64, count: i64| {
        let rows = (0..count)
            .map(|n| {
                Input::new(
                    key("reading", &[("site", sites[((base + n) % 3) as usize])]),
                    base + n,
                    version * 1_000 + n,
                )
            })
            .collect();
        store.append_batch(rows).unwrap();
    };

    write(0, 0, 300);
    store.flush().unwrap();
    write(1, 100, 300);
    store.flush().unwrap();
    write(2, 200, 300);

    let result = store
        .scan_raw(span(0, 500), &QueryOptions::default())
        .unwrap();
    assert_eq!(result.rows.len(), 500);
    assert!(result
        .rows
        .windows(2)
        .all(|pair| pair[0].key() < pair[1].key()));
    for row in &result.rows {
        let version = (row.time / 100).min(2);
        assert_eq!(row.value, version * 1_000 + row.time - version * 100);
    }
    let count = |site: &str| {
        store
            .scan_raw(
                span(0, 500),
                &QueryOptions::default().with(Predicate::Equal("site".into(), site.into())),
            )
            .unwrap()
            .rows
            .len()
    };
    assert_eq!(count("alpha"), 167);
    assert_eq!(count("beta"), 167);
    assert_eq!(count("gamma"), 166);
    assert_eq!(result.evidence.peak_candidates, 4);

    let windows = store
        .run_window(span(0, 500), &QueryOptions::default())
        .unwrap();
    for window in &windows.windows {
        let folded = result
            .rows
            .iter()
            .filter(|row| row.series == window.series && window.span.contains(row.time))
            .fold(Statistics::default(), |mut stats, row| {
                stats.add(row.value).unwrap();
                stats
            });
        assert_eq!(window.stats, Some(folded));
    }
}
