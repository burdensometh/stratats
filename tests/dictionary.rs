mod common;

use common::{conf, key, row, span, Dir};
use std::sync::Arc;
use stratats::{
    manifest::ArtifactKind, CatalogFormat, Coverage, Engine, Error, FaultInjector, FaultPoint,
    Input, Predicate, QueryOptions, Result, SystemClock,
};

fn labels(engine: &Engine) -> Vec<(u64, Vec<(String, String)>)> {
    let mut all = engine
        .scan_raw(span(-120_000, 120_000), &QueryOptions::default())
        .unwrap()
        .series;
    all.sort_by_key(|series| series.id);
    all.into_iter()
        .map(|series| {
            (
                series.id,
                series
                    .key
                    .labels()
                    .iter()
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect(),
            )
        })
        .collect()
}

fn rows(engine: &Engine, span: stratats::Span, options: &QueryOptions) -> Vec<i64> {
    engine
        .scan_raw(span, options)
        .unwrap()
        .rows
        .iter()
        .map(|sample| sample.value)
        .collect()
}

#[test]
fn dictionary_round_trip_preserves_exact_bytes_missing_and_empty_labels_and_ids() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    // Repeated label values across many series, plus pathological byte strings
    // that only differ at the byte level (case, surrounding spaces, an empty
    // value) and a missing label.
    let tags = [
        vec![("zone", "west")],
        vec![("zone", "West")],
        vec![("zone", "west ")],
        vec![("zone", "")],
        vec![],
        vec![("zone", "west"), ("rack", "west")],
        vec![("zone", "w\u{00e9}st")],
    ];
    let mut expected_ids = Vec::new();
    for (at, labels) in tags.iter().enumerate() {
        let receipt = engine
            .append_batch(vec![Input::new(
                key("reading", labels),
                at as i64 * 10,
                100 + at as i64,
            )])
            .unwrap();
        expected_ids.push(receipt.new_series[0].id);
    }
    let before = labels(&engine);
    assert_eq!(before.len(), tags.len());
    assert_eq!(
        before.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        expected_ids
    );

    let plan = engine.prepare_upgrade().unwrap();
    assert_eq!(plan.source_format(), CatalogFormat::Plain);
    assert_eq!(
        engine.inspect_view().unwrap().catalog_format,
        CatalogFormat::Plain
    );
    // A staged candidate stores the shared strings once, regardless of how
    // often they occur in series.
    assert!(plan.dictionary().strings < plan.dictionary().plain_bytes as usize);
    let receipt = engine.publish_upgrade(plan).unwrap();
    assert_eq!(receipt.format, CatalogFormat::Dictionary);
    assert_eq!(receipt.previous_format, CatalogFormat::Plain);
    assert_eq!(receipt.generation, receipt.previous_generation + 1);
    assert_eq!(
        engine.inspect_view().unwrap().catalog_format,
        CatalogFormat::Dictionary
    );
    assert_eq!(labels(&engine), before);
    drop(engine);

    let engine = Engine::open(d.store()).unwrap();
    assert_eq!(
        engine.inspect_view().unwrap().catalog_format,
        CatalogFormat::Dictionary
    );
    assert_eq!(labels(&engine), before);

    // Missing and empty labels remain distinct, and byte-different values that
    // render similarly still select their own series.
    for (predicate, expected) in [
        (
            Predicate::Equal("zone".into(), String::new()),
            vec![100 + 3],
        ),
        (Predicate::Missing("zone".into()), vec![100 + 4]),
        (
            Predicate::Equal("zone".into(), "West".into()),
            vec![100 + 1],
        ),
        (
            Predicate::Equal("zone".into(), "west ".into()),
            vec![100 + 2],
        ),
        (
            Predicate::Equal("rack".into(), "west".into()),
            vec![100 + 5],
        ),
        (
            Predicate::Equal("zone".into(), "w\u{00e9}st".into()),
            vec![100 + 6],
        ),
    ] {
        let options = QueryOptions::metric("reading").with(predicate);
        assert_eq!(rows(&engine, span(-120_000, 120_000), &options), expected);
    }
}

#[test]
fn wal_tail_series_stay_queryable_through_a_migration_and_ids_are_never_reused() {
    let d = Dir::new();
    let path = d.store();
    let engine = Engine::create(&path, conf()).unwrap();
    engine.append_batch(vec![row(1, 1)]).unwrap();
    engine.flush().unwrap();
    engine.append_batch(vec![row(2, 2)]).unwrap();
    // A series allocated only in the unsealed WAL tail, not in the manifest.
    let tail = engine
        .append_batch(vec![Input::new(key("reading", &[("site", "tail")]), 3, 3)])
        .unwrap();
    let tail_id = tail.new_series[0].id;

    // Freeze the plan against the durable catalog, then allocate another tail
    // series before publishing. The publication must not lose either one.
    let plan = engine.prepare_upgrade().unwrap();
    let later = engine
        .append_batch(vec![Input::new(key("reading", &[("site", "later")]), 4, 4)])
        .unwrap();
    let later_id = later.new_series[0].id;
    let receipt = engine.publish_upgrade(plan).unwrap();
    assert_eq!(
        receipt.series, 1,
        "only the durable series is in the manifest"
    );

    let query = QueryOptions::metric("reading");
    let live = engine.scan_raw(span(0, 10), &query).unwrap();
    assert_eq!(
        live.series
            .iter()
            .map(|series| series.id)
            .collect::<Vec<_>>(),
        [1, tail_id, later_id]
    );
    assert_eq!(
        live.rows
            .iter()
            .map(|sample| sample.value)
            .collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
    drop(engine);

    let engine = Engine::open(&path).unwrap();
    let reopened = engine.scan_raw(span(0, 10), &query).unwrap();
    assert_eq!(
        reopened
            .series
            .iter()
            .map(|series| series.id)
            .collect::<Vec<_>>(),
        [1, tail_id, later_id],
        "tail declarations replay with their original IDs"
    );
    assert_eq!(
        reopened
            .rows
            .iter()
            .map(|sample| sample.value)
            .collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );

    // The next allocation continues past every ID ever handed out, durable or
    // in the WAL tail.
    let next = engine
        .append_batch(vec![Input::new(key("reading", &[("site", "next")]), 5, 5)])
        .unwrap();
    assert_eq!(next.new_series[0].id, later_id + 1);
    assert!(next.new_series[0].id > tail_id);
}

#[test]
fn interrupted_prepare_leaves_the_previous_manifest_readable_and_publishable() {
    let d = Dir::new();
    let path = d.store();
    let engine = Engine::create_with(
        &path,
        conf(),
        Arc::new(SystemClock),
        Arc::new(FailAt::new(FaultPoint::AfterCatalogPrepare)),
    )
    .unwrap();
    engine.append_batch(vec![row(1, 1), row(2, 2)]).unwrap();
    engine.flush().unwrap();
    let before = engine.inspect_view().unwrap();
    assert_eq!(before.catalog_format, CatalogFormat::Plain);

    assert_eq!(
        engine.prepare_upgrade().map(|_| ()),
        Err(Error::Injected("after_catalog_prepare"))
    );
    // The candidate for the next generation is on disk but unpublished;
    // CURRENT and everything visible still describe the plain catalog.
    assert!(path.join("MANIFEST.0000000000000002.v2").is_file());
    assert!(!path.join("MANIFEST.0000000000000002.v1").is_file());
    assert_eq!(
        engine.inspect_view().unwrap().catalog_format,
        CatalogFormat::Plain
    );
    assert_eq!(engine.inspect_view().unwrap().view.generation, 1);
    let stale = engine.inspect_view().unwrap().staged.clone();
    assert!(stale
        .iter()
        .any(|item| item.kind == ArtifactKind::UnpublishedManifest && item.name.ends_with(".v2")));
    // Reopen still works against the v1 generation, and the staged candidate is
    // still reported as reclaimable.
    drop(engine);

    let engine = Engine::open(&path).unwrap();
    assert_eq!(
        engine.inspect_view().unwrap().catalog_format,
        CatalogFormat::Plain
    );
    assert_eq!(
        engine
            .scan_raw(span(0, 3), &QueryOptions::default())
            .unwrap()
            .rows
            .len(),
        2
    );
    assert_eq!(engine.collect_artifacts().unwrap().len(), 1);
    assert!(!path.join("MANIFEST.0000000000000002.v2").is_file());
    drop(engine);

    // Starting over stages and publishes cleanly at generation 2.
    let engine = Engine::open(&path).unwrap();
    let receipt = engine.upgrade_catalog().unwrap();
    assert_eq!(receipt.format, CatalogFormat::Dictionary);
    assert_eq!(receipt.generation, 2);
    assert!(path.join("MANIFEST.0000000000000002.v2").is_file());
    assert_eq!(
        engine.inspect_view().unwrap().catalog_format,
        CatalogFormat::Dictionary
    );
}

#[test]
fn interrupted_current_publication_reopens_at_the_old_generation_and_finishes() {
    let d = Dir::new();
    let path = d.store();
    let engine = Engine::create(&path, conf()).unwrap();
    engine.append_batch(vec![row(-1, 1)]).unwrap();
    engine.flush().unwrap();
    engine
        .apply_tick(engine.plan_tick(60_000).unwrap())
        .unwrap();
    drop(engine);
    // Install the fault only for the upgrade, after the setup publication.
    let engine = Engine::open_with(
        &path,
        Arc::new(SystemClock),
        Arc::new(FailAt::new(FaultPoint::BeforeCurrent)),
    )
    .unwrap();
    let before = engine.inspect_view().unwrap();
    assert_eq!(before.view.generation, 2);
    assert_eq!(before.catalog_format, CatalogFormat::Plain);
    let plan = engine.prepare_upgrade().unwrap();
    assert_eq!(
        engine.publish_upgrade(plan).map(|_| ()),
        Err(Error::Injected("before_current"))
    );
    drop(engine);

    let engine = Engine::open(&path).unwrap();
    let reopened = engine.inspect_view().unwrap();
    assert_eq!(reopened.view.generation, 2);
    assert_eq!(reopened.catalog_format, CatalogFormat::Plain);
    assert!(reopened
        .staged
        .iter()
        .any(|item| item.kind == ArtifactKind::UnpublishedManifest));
    assert_eq!(
        engine
            .run_window(span(-10_000, 0), &QueryOptions::default())
            .unwrap()
            .windows[0]
            .coverage,
        Coverage::Rollup
    );

    let receipt = engine.upgrade_catalog().unwrap();
    assert_eq!(receipt.format, CatalogFormat::Dictionary);
    assert_eq!(receipt.generation, 3);
    drop(engine);

    let engine = Engine::open(&path).unwrap();
    assert_eq!(
        engine.inspect_view().unwrap().catalog_format,
        CatalogFormat::Dictionary
    );
    assert_eq!(
        engine
            .run_window(span(-10_000, 0), &QueryOptions::default())
            .unwrap()
            .windows[0]
            .stats
            .unwrap()
            .sum,
        1
    );
}

#[test]
fn upgraded_store_accepts_both_tiers_and_new_appends() {
    let d = Dir::new();
    let path = d.store();
    let engine = Engine::create(&path, conf()).unwrap();
    engine.append_batch(vec![row(-1, 3), row(5, 9)]).unwrap();
    engine.flush().unwrap();
    engine
        .apply_tick(engine.plan_tick(60_000).unwrap())
        .unwrap();
    // Two tiers are now active: a rollup cover and the newer raw block.
    let before = engine.inspect_view().unwrap();
    assert!(before
        .view
        .active
        .iter()
        .any(|block| block.kind == stratats::blocks::Kind::Rollup));
    assert!(before
        .view
        .active
        .iter()
        .any(|block| block.kind == stratats::blocks::Kind::Raw));
    let windows = engine
        .run_window(span(-10_000, 6), &QueryOptions::default())
        .unwrap();

    engine.upgrade_catalog().unwrap();
    let after = engine
        .run_window(span(-10_000, 6), &QueryOptions::default())
        .unwrap();
    assert_eq!(after.windows, windows.windows);
    assert_eq!(after.series, windows.series);
    // A late raw write and a fresh append remain visible after migration.
    engine.append_batch(vec![row(7, 11)]).unwrap();
    engine
        .append_batch(vec![Input::new(key("reading", &[("site", "new")]), 8, 13)])
        .unwrap();
    engine.flush().unwrap();
    drop(engine);

    let engine = Engine::open(&path).unwrap();
    assert_eq!(
        engine.inspect_view().unwrap().catalog_format,
        CatalogFormat::Dictionary
    );
    let result = engine
        .run_window(span(-10_000, 10_000), &QueryOptions::default())
        .unwrap();
    let rollup_bucket = result
        .windows
        .iter()
        .find(|window| window.bucket_start == -10_000)
        .unwrap();
    assert_eq!(rollup_bucket.coverage, Coverage::Rollup);
    assert_eq!(rollup_bucket.stats.unwrap().sum, 3);
    let raw_bucket = result
        .windows
        .iter()
        .find(|window| window.bucket_start == 0)
        .unwrap();
    assert_eq!(raw_bucket.coverage, Coverage::Raw);
    assert_eq!(raw_bucket.stats.unwrap().sum, 9 + 11);
    let new_series = engine
        .scan_raw(span(0, 20), &QueryOptions::metric("reading"))
        .unwrap();
    assert_eq!(new_series.series.len(), 2);
    assert_eq!(
        new_series
            .rows
            .iter()
            .map(|sample| sample.value)
            .collect::<Vec<_>>(),
        [9, 11, 13]
    );
}

#[test]
fn abandoning_a_prepared_upgrade_removes_only_the_staged_candidate() {
    let d = Dir::new();
    let path = d.store();
    let engine = Engine::create(&path, conf()).unwrap();
    engine.append_batch(vec![row(1, 1)]).unwrap();
    engine.flush().unwrap();
    engine.prepare_upgrade().unwrap();
    assert!(path.join("MANIFEST.0000000000000002.v2").is_file());
    assert!(path.join("MANIFEST.0000000000000001.v1").is_file());
    assert!(engine.abandon_upgrade().unwrap());
    assert!(!path.join("MANIFEST.0000000000000002.v2").is_file());
    assert!(path.join("MANIFEST.0000000000000001.v1").is_file());
    assert!(!engine.abandon_upgrade().unwrap());
    // The store still opens at the published plain generation and can be
    // upgraded later.
    drop(engine);
    let engine = Engine::open(&path).unwrap();
    assert_eq!(
        engine.upgrade_catalog().unwrap().format,
        CatalogFormat::Dictionary
    );
}

#[test]
fn second_upgrade_on_a_dictionary_store_is_rejected_without_changing_it() {
    let d = Dir::new();
    let engine = Engine::create(d.store(), conf()).unwrap();
    engine.append_batch(vec![row(1, 1)]).unwrap();
    engine.upgrade_catalog().unwrap();
    let before = engine.inspect_view().unwrap();
    assert_eq!(
        engine.upgrade_catalog(),
        Err(Error::Invalid(
            "the series catalog is already dictionary encoded".to_owned()
        ))
    );
    assert_eq!(engine.inspect_view().unwrap().view, before.view);
}

#[test]
fn reopened_v1_fixtures_keep_their_ids_and_can_upgrade() {
    for name in ["tail", "overlap", "hybrid"] {
        let d = Dir::new();
        let path = d.store();
        common::copy_fixture(name, &path);
        let engine = Engine::open(&path).unwrap();
        let before = labels(&engine);
        let windows = engine
            .run_window(span(-20_000, -10_000), &QueryOptions::metric("reading"))
            .unwrap();
        assert_eq!(
            engine.inspect_view().unwrap().catalog_format,
            CatalogFormat::Plain
        );
        let receipt = engine.upgrade_catalog().unwrap();
        assert_eq!(receipt.format, CatalogFormat::Dictionary, "{name}");
        assert_eq!(labels(&engine), before, "{name}");
        let after = engine
            .run_window(span(-20_000, -10_000), &QueryOptions::metric("reading"))
            .unwrap();
        assert_eq!(after.series, windows.series, "{name}");
        assert_eq!(after.windows, windows.windows, "{name}");
        drop(engine);
        let engine = Engine::open(&path).unwrap();
        assert_eq!(
            engine.inspect_view().unwrap().catalog_format,
            CatalogFormat::Dictionary
        );
        assert_eq!(labels(&engine), before, "{name}");
    }
}

/// Fails exactly once, at `point`, so setup operations that also cross that
/// publication boundary are unaffected afterwards.
struct FailAt {
    point: FaultPoint,
    fired: std::sync::atomic::AtomicBool,
}
impl FailAt {
    fn new(point: FaultPoint) -> Self {
        Self {
            point,
            fired: std::sync::atomic::AtomicBool::new(false),
        }
    }
}
impl FaultInjector for FailAt {
    fn hit(&self, point: FaultPoint) -> Result<()> {
        if point == self.point && !self.fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
            return Err(Error::Injected(point.name()));
        }
        Ok(())
    }
}
