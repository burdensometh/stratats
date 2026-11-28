mod common;

use std::collections::BTreeMap;

use common::{conf, key, row, span, Dir};
use stratats::{
    blocks::Statistics, validate_coarse_width, CoarseWindow, Coverage, Engine, Error, Gap,
    QueryOptions, Span, COARSE_120S, COARSE_300S,
};

fn statistics(values: &[i64]) -> Statistics {
    Statistics {
        count: values.len() as u64,
        sum: values.iter().map(|&value| i128::from(value)).sum(),
        min: values.iter().copied().min(),
        max: values.iter().copied().max(),
    }
}

fn expected(values: &[i64]) -> Statistics {
    if values.is_empty() {
        Statistics::default()
    } else {
        statistics(values)
    }
}

fn by_start(windows: &[CoarseWindow]) -> BTreeMap<i64, &CoarseWindow> {
    windows
        .iter()
        .map(|window| (window.bucket_start, window))
        .collect()
}

#[test]
fn coarse_window_composes_archived_and_recent_tiles_exactly_once() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store
        .append_batch(vec![
            row(-5_000, 1),
            row(20_000, 7),
            row(25_000, 9),
            row(55_000, 11),
        ])
        .unwrap();
    store.flush().unwrap();
    // raw_floor -> 60000, rollup_floor stays at history_start -120000.
    store.apply_tick(store.plan_tick(120_000).unwrap()).unwrap();
    let view = store.inspect_view().unwrap().view;
    assert_eq!(view.raw_floor, 60_000);
    assert_eq!(view.rollup_floor, -120_000);

    store
        .append_batch(vec![row(60_000, 4), row(65_000, 100), row(100_000, 1_000)])
        .unwrap();

    let options = QueryOptions::default();
    let result = store
        .run_coarse(span(0, 120_000), COARSE_120S, &options)
        .unwrap();
    assert_eq!(result.windows.len(), 1);
    let window = &result.windows[0];
    assert_eq!(window.bucket_start, 0);
    assert_eq!(window.width, COARSE_120S);
    assert!(window.complete);
    assert_eq!(window.coverage, Coverage::Mixed);
    assert_eq!(window.parts.len(), 12);

    // Archived half: buckets [0,20000) empty, [20000,30000) holds 7 and 9,
    // [50000,60000) holds 11; the rest remain proven empty.
    let rollup_parts = window
        .parts
        .iter()
        .filter(|p| p.coverage == Coverage::Rollup)
        .count();
    let raw_parts = window
        .parts
        .iter()
        .filter(|p| p.coverage == Coverage::Raw)
        .count();
    assert_eq!(rollup_parts, 6);
    assert_eq!(raw_parts, 6);
    assert!(window.parts.iter().all(|part| part.gap.is_none()));

    // Total contribution: archived 27 from 3 samples plus raw 1104 from 3.
    assert_eq!(
        window.stats.unwrap(),
        Statistics {
            count: 6,
            sum: 1131,
            min: Some(4),
            max: Some(1_000),
        }
    );
}

#[test]
fn coarse_windows_align_to_utc_widths_and_reject_other_units() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    let mut oracle = BTreeMap::new();
    for time in (-115_000..115_000).step_by(7_000) {
        let value = time / 1_000;
        oracle.insert(time, value);
        store.append_batch(vec![row(time, value)]).unwrap();
    }
    for width in [COARSE_120S, COARSE_300S] {
        let request = span(-120_000, 120_000);
        let result = store
            .run_coarse(request, width, &QueryOptions::default())
            .unwrap();
        let starts: Vec<i64> = result.windows.iter().map(|w| w.bucket_start).collect();
        assert!(
            starts.iter().all(|start| start.rem_euclid(width) == 0),
            "{width}"
        );
        assert_eq!(starts.first().copied(), Some(-width));
        for window in &result.windows {
            assert_eq!(window.width, width);
            let begin = window.span.start;
            let end = window.span.end;
            let values: Vec<i64> = oracle.range(begin..end).map(|(_, &value)| value).collect();
            assert!(window.complete, "{width} {begin}");
            assert_eq!(window.stats.unwrap(), expected(&values), "{width} {begin}");
            assert_eq!(window.coverage, Coverage::Raw);
        }
    }

    assert!(validate_coarse_width(COARSE_120S).is_ok());
    assert!(validate_coarse_width(COARSE_300S).is_ok());
    for width in [0, 10_000, 60_000, 600_000, -120_000] {
        assert!(matches!(
            validate_coarse_width(width),
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            store.run_coarse(span(0, 120_000), width, &QueryOptions::default()),
            Err(Error::Invalid(_))
        ));
    }
}

#[test]
fn uncovered_subintervals_are_explicit_and_leave_the_window_incomplete() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(-1, 5)]).unwrap();
    // Asking for times before history_start produces explicit gaps rather than
    // a fabricated zero.
    let result = store
        .run_coarse(span(-150_000, 0), COARSE_300S, &QueryOptions::default())
        .unwrap();
    let window = &result.windows[0];
    assert!(!window.complete);
    assert_eq!(window.coverage, Coverage::Uncovered);
    assert!(window.stats.is_none());
    let gaps: Vec<_> = window.parts.iter().filter_map(|part| part.gap).collect();
    assert!(gaps.contains(&Gap::BeforeHistory));
    // The three 10s buckets below history_start (-150000..-120000) are named.
    assert_eq!(
        gaps.iter()
            .filter(|gap| **gap == Gap::BeforeHistory)
            .count(),
        3
    );
    // The trailing covered bucket above the raw frontier still resolves raw.
    let last = window.parts.last().unwrap();
    assert_eq!(last.coverage, Coverage::Raw);
    assert_eq!(last.span, span(-10_000, 0));
}

#[test]
fn proven_empty_tiles_count_zero_but_expiry_without_cover_is_a_gap() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(-1, 1)]).unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(120_000).unwrap()).unwrap();

    // [-40000,-30000) is inside the retained cover and provably empty.
    let options = QueryOptions::default();
    let empty = store
        .run_coarse(span(-40_000, -30_000), COARSE_120S, &options)
        .unwrap();
    let window = &empty.windows[0];
    assert!(window.complete);
    assert_eq!(window.coverage, Coverage::Rollup);
    assert_eq!(window.stats.unwrap(), Statistics::default());

    // Once the retained cover itself expires the same time is a gap, not zero.
    store
        .apply_tick(store.plan_tick(1_200_000).unwrap())
        .unwrap();
    let view = store.inspect_view().unwrap().view;
    assert!(view.rollup_floor > -40_000);
    let expired = store
        .run_coarse(span(-40_000, -30_000), COARSE_120S, &options)
        .unwrap();
    let window = &expired.windows[0];
    assert!(!window.complete);
    assert_eq!(window.stats, None);
    assert_eq!(window.parts[0].gap, Some(Gap::Expired));
}

#[test]
fn residual_raw_below_the_frontier_is_never_double_counted() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    // One raw block spans the raw frontier: -1 is archived, 5 stays recent.
    store.append_batch(vec![row(-1, 5), row(5, 9)]).unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    let view = store.inspect_view().unwrap().view;
    assert_eq!(view.raw_floor, 0);
    assert!(view
        .active
        .iter()
        .any(|block| block.kind == stratats::blocks::Kind::Raw && block.span.end > 0));

    let result = store
        .run_coarse(span(-10_000, 10_000), COARSE_120S, &QueryOptions::default())
        .unwrap();
    let windows = by_start(&result.windows);
    // [-10000,0) must come from the retained tile alone: exactly one count.
    let archived = windows.get(&-120_000).unwrap();
    assert_eq!(archived.coverage, Coverage::Rollup);
    assert_eq!(archived.stats.unwrap(), expected(&[5]));
    // [0,10000) is recent; only the recent sample contributes.
    let recent = windows.get(&0).unwrap();
    assert_eq!(recent.coverage, Coverage::Raw);
    assert_eq!(recent.stats.unwrap(), expected(&[9]));
}

#[test]
fn explain_reports_the_same_composition_without_reading_payloads() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(-1, 3), row(5, 9)]).unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    store.append_batch(vec![row(65_000, 7)]).unwrap();

    let options = QueryOptions::default();
    let plan = store
        .explain_coarse(span(0, 120_000), COARSE_120S, &options)
        .unwrap();
    let actual = store
        .run_coarse(span(0, 120_000), COARSE_120S, &options)
        .unwrap();
    assert_eq!(plan.evidence.view_gen, actual.evidence.view_gen);
    assert_eq!(plan.evidence.pages, 0);
    assert!(plan.evidence.blocks.is_empty());
    assert_eq!(plan.windows.len(), actual.windows.len());
    for (planned, done) in plan.windows.iter().zip(&actual.windows) {
        assert_eq!(planned.series, done.series);
        assert_eq!(planned.bucket_start, done.bucket_start);
        assert_eq!(planned.span, done.span);
        assert_eq!(planned.parts, done.parts);
    }
    assert_eq!(
        plan.rollup_candidates,
        actual
            .windows
            .iter()
            .flat_map(|window| window.blocks.clone())
            .collect::<Vec<_>>()
    );
}

#[test]
fn multi_series_coarse_windows_stay_independent() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    let north = key("reading", &[("site", "north")]);
    let south = key("reading", &[("site", "south")]);
    store
        .append_batch(vec![
            stratats::Input::new(north.clone(), 1_000, 10),
            stratats::Input::new(south.clone(), 2_000, 20),
            stratats::Input::new(south.clone(), 3_000, 30),
        ])
        .unwrap();

    let result = store
        .run_coarse(
            span(0, 120_000),
            COARSE_120S,
            &QueryOptions::metric("reading"),
        )
        .unwrap();
    assert_eq!(result.series.len(), 2);
    assert_eq!(result.windows.len(), 2);
    let mut sums = BTreeMap::new();
    for window in &result.windows {
        sums.insert(window.series, window.stats.unwrap().sum);
    }
    let north_id = result.series.iter().find(|s| s.key == north).unwrap().id;
    let south_id = result.series.iter().find(|s| s.key == south).unwrap().id;
    assert_eq!(sums[&north_id], 10);
    assert_eq!(sums[&south_id], 50);
    // The same 10-second bucket is counted once per series, never merged.
    assert!(result
        .windows
        .iter()
        .all(|w| w.stats.unwrap().count == 1 || w.stats.unwrap().count == 2));
}

#[test]
fn clipped_request_reports_partial_archived_buckets_as_gaps() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store
        .append_batch(vec![row(-60_000, 1), row(-50_000, 2)])
        .unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(120_000).unwrap()).unwrap();
    // -55000 clips the archived bucket [-60000,-50000); its statistics cannot
    // be sliced, so it must surface as a partial-rollup gap.
    let result = store
        .run_coarse(span(-55_000, 0), COARSE_120S, &QueryOptions::default())
        .unwrap();
    let first = &result.windows[0];
    assert!(!first.complete);
    assert!(first.stats.is_none());
    assert!(first
        .parts
        .iter()
        .any(|part| part.gap == Some(Gap::PartialRollup)));
    let _ = Span::new(0, 1);
}

#[test]
fn request_clipping_never_includes_samples_outside_the_requested_span() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    // Request ends mid-bucket: samples after the end must not count.
    store
        .append_batch(vec![row(1_000, 5), row(9_000, 100), row(50_000, 7)])
        .unwrap();
    let result = store
        .run_coarse(span(0, 5_000), COARSE_120S, &QueryOptions::default())
        .unwrap();
    let window = &result.windows[0];
    // Only the sample at 1000 belongs to the requested [0,5000) span.
    assert_eq!(window.stats.unwrap(), expected(&[5]), "{window:?}");
    assert_eq!(window.parts.len(), 1);
    assert_eq!(window.parts[0].span, span(0, 5_000));
}

#[test]
fn coarse_windows_match_a_plain_map_across_tier_transitions() {
    for width in [COARSE_120S, COARSE_300S] {
        let d = Dir::new();
        let store = Engine::create(d.store(), conf()).unwrap();
        let mut oracle: BTreeMap<i64, i64> = BTreeMap::new();
        // Write across several batches, flushing between so multiple raw blocks
        // and a retained cover all coexist for the query.
        for batch in 0..6i64 {
            let mut inputs = Vec::new();
            for n in 0..20 {
                let time = -80_000 + ((batch * 31 + n * 17) % 160) * 1_000;
                // Ensure the last write for a given millisecond is the value we
                // remember, matching the engine's newest-stamp-wins rule.
                let value = batch * 100 + n;
                oracle.insert(time, value);
                inputs.push(row(time, value));
            }
            store.append_batch(inputs).unwrap();
            if batch % 2 == 1 {
                store.flush().unwrap();
            }
        }
        store.flush().unwrap();
        // Retire only part of the range so both tiers remain queryable.
        store.apply_tick(store.plan_tick(120_000).unwrap()).unwrap();
        let view = store.inspect_view().unwrap().view;
        assert!(view.raw_floor > -120_000, "{width}");

        let request = span(-100_000, 80_000);
        let result = store
            .run_coarse(request, width, &QueryOptions::default())
            .unwrap();
        let mut checked = 0;
        for window in &result.windows {
            let begin = window.span.start;
            let end = window.span.end;
            let values: Vec<i64> = oracle.range(begin..end).map(|(_, &v)| v).collect();
            assert!(window.complete, "{width} {begin} {:?}", window.parts);
            assert_eq!(window.stats.unwrap(), expected(&values), "{width} {begin}");
            checked += 1;
        }
        assert!(checked >= 1);
    }
}

#[test]
fn adjacent_coarse_windows_partition_time_without_double_counting() {
    for width in [COARSE_120S, COARSE_300S] {
        let d = Dir::new();
        let store = Engine::create(d.store(), conf()).unwrap();
        let mut oracle: BTreeMap<i64, i64> = BTreeMap::new();
        // Dense samples every 1s across a range that spans several windows and
        // crosses the raw frontier once maintenance runs.
        for time in (-100_000..200_000).step_by(1_000) {
            let value = (time / 1_000) * 3 + 1;
            oracle.insert(time, value);
            store.append_batch(vec![row(time, value)]).unwrap();
        }
        store.flush().unwrap();
        store.apply_tick(store.plan_tick(120_000).unwrap()).unwrap();

        let request = span(-100_000, 200_000);
        let result = store
            .run_coarse(request, width, &QueryOptions::default())
            .unwrap();
        // Total across all windows equals the oracle's total for the request.
        let total_count: u64 = result.windows.iter().map(|w| w.stats.unwrap().count).sum();
        let total_sum: i128 = result.windows.iter().map(|w| w.stats.unwrap().sum).sum();
        let expected_values: Vec<i64> = oracle.range(-100_000..200_000).map(|(_, &v)| v).collect();
        assert_eq!(total_count, expected_values.len() as u64, "{width}");
        assert_eq!(total_sum, expected(&expected_values).sum, "{width}");
        // Both tiers participate somewhere, either as a whole window or as a
        // part of a mixed window straddling the frontier.
        assert!(
            result.windows.iter().any(|w| w.coverage == Coverage::Rollup
                || w.parts.iter().any(|p| p.coverage == Coverage::Rollup)),
            "{width} expected archived contributions"
        );
        assert!(
            result.windows.iter().any(|w| w.coverage == Coverage::Raw
                || w.parts.iter().any(|p| p.coverage == Coverage::Raw)),
            "{width} expected raw contributions"
        );
    }
}
