mod common;

use common::{conf, key, row, span, Dir};
use stratats::{Coverage, Engine, Error, Input, Predicate, QueryOptions, Span, FRAME_MS};

fn north() -> stratats::SeriesKey {
    key("reading", &[("site", "north")])
}

#[test]
fn retraction_hides_head_and_every_overlapping_block_then_new_write_reappears() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();

    // Two flushed blocks that both cover millisecond 1_000.
    store.append_batch(vec![row(1_000, 1)]).unwrap();
    store.flush().unwrap();
    store
        .append_batch(vec![row(1_000, 2), row(500, 5)])
        .unwrap();
    store.flush().unwrap();
    // And one point that only lives in the write head.
    store.append_batch(vec![row(1_500, 3)]).unwrap();

    let before = store
        .scan_raw(span(0, 2_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(
        before
            .rows
            .iter()
            .map(|sample| (sample.time, sample.value))
            .collect::<Vec<_>>(),
        [(500, 5), (1_000, 2), (1_500, 3)]
    );

    let receipt = store.retract(span(0, 2_000), &north()).unwrap();
    assert_eq!(receipt.removed, 3);
    assert_eq!(receipt.series.len(), 1);
    assert_eq!(receipt.retractions.len(), 1);

    let after = store
        .scan_raw(span(0, 2_000), &QueryOptions::default())
        .unwrap();
    assert!(after.rows.is_empty());

    // A later write at the same millisecond is a newer batch sequence and is
    // therefore visible again in both the raw scan and the window rollup.
    store.append_batch(vec![row(1_000, 9)]).unwrap();
    let reappeared = store
        .scan_raw(span(0, 2_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(
        reappeared
            .rows
            .iter()
            .map(|sample| (sample.time, sample.value))
            .collect::<Vec<_>>(),
        [(1_000, 9)]
    );
}

#[test]
fn retraction_is_scoped_to_selected_series_and_partial_spans() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    let south = key("reading", &[("site", "south")]);
    store
        .append_batch(vec![
            Input::new(north(), 1_000, 1),
            Input::new(north(), 2_000, 2),
            Input::new(north(), 3_000, 3),
            Input::new(south.clone(), 2_000, 20),
        ])
        .unwrap();

    let options =
        QueryOptions::metric("reading").with(Predicate::Equal("site".into(), "north".into()));
    store.retract(span(1_500, 2_500), &options).unwrap();

    let result = store
        .scan_raw(span(0, 4_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(
        result
            .rows
            .iter()
            .map(|sample| (sample.series, sample.time, sample.value))
            .collect::<Vec<_>>()
            .len(),
        3
    );
    // South is untouched, north only loses its 2_000 point.
    let by_time: Vec<_> = result
        .rows
        .iter()
        .map(|sample| (sample.time, sample.value))
        .collect();
    assert!(by_time.contains(&(1_000, 1)));
    assert!(by_time.contains(&(2_000, 20)));
    assert!(by_time.contains(&(3_000, 3)));
    assert!(!by_time.contains(&(2_000, 2)));

    // The argument order does not matter.
    store.retract(&north(), span(0, 1_001)).unwrap();
    assert!(store
        .scan_raw(span(0, 1_001), &QueryOptions::default())
        .unwrap()
        .rows
        .iter()
        .all(|sample| sample.value != 1));
}

#[test]
fn retraction_crossing_the_raw_frontier_is_rejected_without_changing_points() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store
        .append_batch(vec![row(-30_000, 7), row(30_000, 8)])
        .unwrap();
    store.flush().unwrap();
    // Move raw_floor from -120_000 up to 0.
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    let inspect = store.inspect_view().unwrap();
    assert_eq!(inspect.view.raw_floor, 0);
    let generation = inspect.view.generation;
    let windows = store
        .run_window(span(-60_000, 60_000), &QueryOptions::default())
        .unwrap();

    // The span starts below the frontier and therefore crosses it.
    assert!(matches!(
        store.retract(span(-10_000, 10_000), &north()),
        Err(Error::TooLate { floor: 0, .. })
    ));
    // A span entirely behind the frontier is rejected as well.
    assert!(matches!(
        store.retract(span(-90_000, -60_000), &north()),
        Err(Error::TooLate { floor: 0, .. })
    ));

    let after = store.inspect_view().unwrap();
    assert_eq!(after.view.generation, generation);
    assert!(after.view.retractions.is_empty());
    assert_eq!(
        store
            .run_window(span(-60_000, 60_000), &QueryOptions::default())
            .unwrap(),
        windows
    );

    // A span fully at or above the frontier is accepted.
    store.retract(span(0, 60_000), &north()).unwrap();
    let raw = store
        .scan_raw(span(0, 60_000), &QueryOptions::default())
        .unwrap();
    assert!(raw.rows.is_empty());
}

#[test]
fn retraction_survives_reopen_and_a_later_downsample() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    store
        .append_batch(vec![row(-30_000, 1), row(-25_000, 2)])
        .unwrap();
    store.flush().unwrap();
    store.retract(span(-40_000, -20_000), &north()).unwrap();
    drop(store);

    let store = Engine::open(&path).unwrap();
    let reopened = store
        .scan_raw(span(-40_000, -20_000), &QueryOptions::default())
        .unwrap();
    assert!(reopened.rows.is_empty());
    assert_eq!(store.inspect_view().unwrap().view.retractions.len(), 1);

    // Downsampling must not resurrect the withdrawn points in the archive.
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    let windows = store
        .run_window(span(-40_000, -20_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(windows.windows[0].coverage, Coverage::Rollup);
    assert_eq!(windows.windows[0].stats.unwrap().count, 0);
    assert_eq!(windows.windows[0].stats.unwrap().sum, 0);
    drop(store);

    let store = Engine::open(&path).unwrap();
    assert_eq!(
        store
            .run_window(span(-40_000, -20_000), &QueryOptions::default())
            .unwrap(),
        windows
    );
}

#[test]
fn a_pinned_read_view_keeps_the_original_values_after_retraction() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store
        .append_batch(vec![row(1_000, 4), row(2_000, 6)])
        .unwrap();
    let pinned = store.pin_view().unwrap();
    let original = pinned
        .scan_raw(span(0, 3_000), &QueryOptions::default())
        .unwrap();

    store.retract(span(0, 3_000), &north()).unwrap();
    let current = store
        .scan_raw(span(0, 3_000), &QueryOptions::default())
        .unwrap();
    assert!(current.rows.is_empty());
    assert_eq!(
        pinned.scan_raw(span(0, 3_000), &QueryOptions::default()),
        Ok(original.clone())
    );

    // The pinned view also keeps working after the backing block is archived.
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    assert_eq!(
        pinned.scan_raw(span(0, 3_000), &QueryOptions::default()),
        Ok(original)
    );
}

#[test]
fn repeated_retraction_of_the_same_span_reports_no_new_points() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(1_000, 1)]).unwrap();
    let first = store.retract(span(0, 2_000), &north()).unwrap();
    assert_eq!(first.removed, 1);
    let second = store.retract(span(0, 2_000), &north()).unwrap();
    assert_eq!(second.removed, 0);
    assert!(second.generation > first.generation);
}

#[test]
fn retraction_of_a_wal_only_series_survives_reopen_before_any_flush() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    // The series exists only in the WAL and the write head; the durable
    // catalog has not been published yet.
    store
        .append_batch(vec![row(1_000, 1), row(2_000, 2)])
        .unwrap();
    assert_eq!(store.inspect_view().unwrap().view.active.len(), 0);
    let receipt = store.retract(span(0, 3_000), &north()).unwrap();
    assert_eq!(receipt.removed, 2);
    assert!(store
        .scan_raw(span(0, 3_000), &QueryOptions::default())
        .unwrap()
        .rows
        .is_empty());
    drop(store);

    let store = Engine::open(&path).unwrap();
    assert!(store
        .scan_raw(span(0, 3_000), &QueryOptions::default())
        .unwrap()
        .rows
        .is_empty());
    // The write head was pruned, so a flush publishes no withdrawn row.
    let flushed = store.flush().unwrap();
    assert_eq!(flushed.rows, 0);
    assert_eq!(flushed.block, None);
    let audit = store.audit_storage().unwrap();
    assert_eq!(audit.retractions.len(), 1);
    assert_eq!(audit.raw.records, 0);
}

#[test]
fn retraction_of_head_only_points_is_not_republished_by_flush() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(1_000, 1)]).unwrap();
    store.flush().unwrap();
    store
        .append_batch(vec![row(2_000, 2), row(12_000, 3)])
        .unwrap();
    store.retract(span(0, 5_000), &north()).unwrap();
    let flushed = store.flush().unwrap();
    assert_eq!(flushed.rows, 1);
    let rows = store
        .scan_raw(span(0, 15_000), &QueryOptions::default())
        .unwrap()
        .rows;
    assert_eq!(
        rows.iter()
            .map(|sample| (sample.time, sample.value))
            .collect::<Vec<_>>(),
        [(12_000, 3)]
    );
}

#[test]
fn retraction_between_accepts_explicit_bounds() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store
        .append_batch(vec![row(1_000, 1), row(2_000, 2)])
        .unwrap();
    store.retract_between(0, 1_500, &north()).unwrap();
    let rows = store
        .scan_raw(span(0, 3_000), &QueryOptions::default())
        .unwrap()
        .rows;
    assert_eq!(
        rows.iter().map(|sample| sample.value).collect::<Vec<_>>(),
        [2]
    );
}

#[test]
fn retraction_selection_accepts_series_ids_and_key_arrays() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    let south = key("reading", &[("site", "south")]);
    store
        .append_batch(vec![
            Input::new(north(), 1_000, 1),
            Input::new(south.clone(), 1_000, 2),
        ])
        .unwrap();
    // Select by the stable numeric series ID.
    store.retract(span(0, 2_000), 1u64).unwrap();
    let remaining = store
        .scan_raw(span(0, 2_000), &QueryOptions::default())
        .unwrap()
        .rows;
    assert_eq!(
        remaining
            .iter()
            .map(|sample| sample.value)
            .collect::<Vec<_>>(),
        [2]
    );
    // Select an array of keys.
    let keys = [south];
    store.retract(span(0, 2_000), keys.as_slice()).unwrap();
    assert!(store
        .scan_raw(span(0, 2_000), &QueryOptions::default())
        .unwrap()
        .rows
        .is_empty());
}

#[test]
fn retraction_rejects_unknown_series_and_empty_selectors() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store.append_batch(vec![row(1_000, 1)]).unwrap();
    let unknown = key("reading", &[("site", "west")]);
    assert!(matches!(
        store.retract(span(0, 2_000), &unknown),
        Err(Error::Invalid(_))
    ));
    let empty = QueryOptions::metric("nothing");
    assert!(matches!(
        store.retract(span(0, 2_000), &empty),
        Err(Error::Invalid(_))
    ));
    // A rebuilt series identity that disagrees with the catalog is rejected.
    let bogus = stratats::Series {
        id: 1,
        key: key("other", &[]),
    };
    assert!(matches!(
        store.retract(span(0, 2_000), &bogus),
        Err(Error::Invalid(_))
    ));
    assert_eq!(store.inspect_view().unwrap().view.retractions.len(), 0);
}

#[test]
fn retraction_window_rollup_uses_raw_until_the_tile_is_archived() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store
        .append_batch(vec![row(-5_000, 10), row(-4_000, 20)])
        .unwrap();
    store.flush().unwrap();
    store.retract(span(-6_000, -3_000), &north()).unwrap();

    // Raw window still in the raw tier.
    let recent = store
        .run_window(span(-5_000, -4_000), &QueryOptions::default())
        .unwrap();
    assert_eq!(recent.windows[0].coverage, Coverage::Raw);
    assert_eq!(recent.windows[0].stats.unwrap().count, 0);

    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    let archived = store
        .run_window(span(-10_000, 0), &QueryOptions::default())
        .unwrap();
    assert_eq!(archived.windows[0].coverage, Coverage::Rollup);
    assert_eq!(archived.windows[0].stats.unwrap().count, 0);
}

#[test]
fn retraction_span_alignments_are_honoured_inside_a_bucket() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    store
        .append_batch(vec![row(1_000, 1), row(FRAME_MS + 1_000, 2)])
        .unwrap();
    // Only the first 10-second bucket is withdrawn.
    store
        .retract(Span::new(0, 10_000).unwrap(), &north())
        .unwrap();
    let rows = store
        .scan_raw(span(0, 2 * FRAME_MS), &QueryOptions::default())
        .unwrap()
        .rows;
    assert_eq!(
        rows.iter().map(|sample| sample.value).collect::<Vec<_>>(),
        [2]
    );
}

#[test]
fn retraction_written_before_flush_blocks_rollup_after_reopen() {
    let d = Dir::new();
    let path = d.store();
    let store = Engine::create(&path, conf()).unwrap();
    // Mix of flushed and late, plus an unrelated point to keep a bucket.
    store
        .append_batch(vec![row(-30_000, 1), row(-30_000, 2), row(-20_000, 3)])
        .unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(-40_000, 9)]).unwrap();
    store.retract(span(-40_000, -10_000), &north()).unwrap();
    drop(store);

    // Reopen, then downsample. The rollup is computed from raw blocks that
    // still physically contain withdrawn versions, so filtering must apply
    // during rollup computation, not just to direct raw scans.
    let store = Engine::open(&path).unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    let window = store
        .run_window(span(-40_000, -10_000), &QueryOptions::default())
        .unwrap();
    for bucket in &window.windows {
        assert_eq!(bucket.coverage, Coverage::Rollup);
        let stats = bucket.stats.unwrap();
        assert_eq!(
            stats.count, 0,
            "bucket {} resurrected a point",
            bucket.bucket_start
        );
        assert_eq!(stats.sum, 0);
        assert_eq!(stats.min, None);
        assert_eq!(stats.max, None);
    }
}

#[test]
fn retraction_reappears_independent_of_flush_boundary() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    // Point starts in the head, and a second copy is already in a block.
    store.append_batch(vec![row(1_000, 1)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1_000, 2)]).unwrap();
    store.retract(span(0, 2_000), &north()).unwrap();
    store.append_batch(vec![row(1_000, 3)]).unwrap();
    assert_eq!(
        store
            .scan_raw(span(0, 2_000), &QueryOptions::default())
            .unwrap()
            .rows[0]
            .value,
        3
    );
    // Flush moves the new version into a fresh block; the retraction is older
    // than its sequence so it stays visible.
    store.flush().unwrap();
    assert_eq!(
        store
            .scan_raw(span(0, 2_000), &QueryOptions::default())
            .unwrap()
            .rows[0]
            .value,
        3
    );
}

#[test]
fn overlapping_versions_are_all_hidden_by_one_retraction() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    // Same millisecond written in three separate batches, each flushed into
    // its own block, so three physical versions overlap.
    store.append_batch(vec![row(1_000, 10)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1_000, 20)]).unwrap();
    store.flush().unwrap();
    store.append_batch(vec![row(1_000, 30)]).unwrap();
    let active_raw = store
        .inspect_view()
        .unwrap()
        .view
        .active
        .iter()
        .filter(|b| b.kind == stratats::blocks::Kind::Raw)
        .count();
    assert_eq!(active_raw, 2);

    let receipt = store.retract(span(0, 2_000), &north()).unwrap();
    // The winner plus the head copy are two distinct visible points? No: the
    // head copy at the same millisecond hides the block winners in the merged
    // view, so the removed count is distinct visible (series, time) points.
    assert_eq!(receipt.removed, 1);
    assert!(store
        .scan_raw(span(0, 2_000), &QueryOptions::default())
        .unwrap()
        .rows
        .is_empty());
    let audit = store.audit_storage().unwrap();
    assert_eq!(audit.retractions.len(), 1);
}
