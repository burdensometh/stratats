use std::{
    fs,
    hint::black_box,
    path::Path,
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use stratats::{Config, Engine, Input, Policy, Predicate, QueryOptions, SeriesKey, Span};

fn main() {
    let root = std::env::temp_dir().join(format!(
        "stratats-bench-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    ));
    fs::create_dir(&root).unwrap();
    let _cleanup = Cleanup(root.clone());
    labels(&root.join("labels"));
    overlays(&root.join("overlays"));
    compacted(&root.join("compacted"));
    rollup(&root.join("rollup"));
}

fn labels(path: &Path) {
    let engine = Engine::create(path, Config::default()).unwrap();
    let size = 24_000;
    for batch in 0..(size / 1000) {
        let rows = (batch * 1000..(batch + 1) * 1000)
            .map(|n| {
                Input::new(
                    SeriesKey::new(
                        "metric",
                        vec![
                            ("name".into(), n.to_string()),
                            ("region".into(), "east".into()),
                            (
                                "lane".into(),
                                if n % 3000 == 0 { "target" } else { "bulk" }.into(),
                            ),
                        ],
                    )
                    .unwrap(),
                    123,
                    n,
                )
            })
            .collect();
        engine.append_batch(rows).unwrap();
    }
    engine.flush().unwrap();
    let opt = QueryOptions::default()
        .with(Predicate::Equal("region".into(), "east".into()))
        .with(Predicate::Equal("lane".into(), "target".into()));
    let mut candidates = 0;
    let mut sum = 0;
    let timer = Instant::now();
    for _ in 0..16 {
        let view = engine
            .scan_raw(Span::new(0, 1000).unwrap(), black_box(&opt))
            .unwrap();
        assert_eq!(view.rows.len(), 8);
        candidates += view.evidence.examined_series;
        sum += view.rows.iter().map(|row| row.value).sum::<i64>();
    }
    assert_eq!(sum, 16 * 84_000);
    println!(
        "labels series={size} scans=16 candidates={candidates} sum={sum} us={}",
        timer.elapsed().as_micros()
    );
}

fn overlays(path: &Path) {
    let engine = Engine::create(path, Config::default()).unwrap();
    let key = SeriesKey::new("m", Vec::new()).unwrap();
    for version in 0..16i64 {
        let rows = (0..2000)
            .map(|time| Input::new(key.clone(), time, time + 100 * version))
            .collect();
        engine.append_batch(rows).unwrap();
        engine.flush().unwrap();
    }
    let opt = QueryOptions::metric("m");
    let mut pages = 0;
    let timer = Instant::now();
    for _ in 0..30 {
        let result = engine.scan_raw(Span::new(500, 700).unwrap(), &opt).unwrap();
        assert_eq!(result.rows.len(), 200);
        assert_eq!(result.rows[0].value, 2000);
        assert_eq!(result.rows[199].value, 2199);
        pages += result.evidence.pages;
    }
    println!(
        "merge layers=16 reads=30 hits=6000 pages={pages} us={}",
        timer.elapsed().as_micros()
    );
}

fn compacted(path: &Path) {
    let engine = Engine::create(path, Config::default()).unwrap();
    let key = SeriesKey::new("m", Vec::new()).unwrap();
    for version in 0..16i64 {
        let rows = (0..2000)
            .map(|time| Input::new(key.clone(), time, time + 100 * version))
            .collect();
        engine.append_batch(rows).unwrap();
        engine.flush().unwrap();
    }
    let timer = Instant::now();
    let plan = engine.plan_compact(None).unwrap();
    let groups = plan.groups().count();
    let receipt = engine.publish_compact(plan).unwrap();
    assert_eq!(groups, 1);
    assert_eq!(receipt.replacements.len(), 1);
    assert_eq!(receipt.retired.len(), 16);
    let opt = QueryOptions::metric("m");
    let mut pages = 0;
    for _ in 0..30 {
        let result = engine.scan_raw(Span::new(500, 700).unwrap(), &opt).unwrap();
        assert_eq!(result.rows.len(), 200);
        assert_eq!(result.rows[0].value, 2000);
        pages += result.evidence.pages;
    }
    println!(
        "compact layers=16 replaced=1 rows={} reads=30 pages={pages} us={}",
        receipt.replacements[0].rows,
        timer.elapsed().as_micros()
    );
}

fn rollup(path: &Path) {
    let config = Config {
        policy: Policy {
            raw_ttl_ms: 60_000,
            rollup_ttl_ms: 600_000,
        },
        ..Config::default()
    };
    let engine = Engine::create(path, config).unwrap();
    let key = SeriesKey::new("m", Vec::new()).unwrap();
    for batch in 0..16i64 {
        let rows = (0..4000)
            .map(|i| Input::new(key.clone(), batch * 60_000 + i, 1))
            .collect();
        engine.append_batch(rows).unwrap();
    }
    engine.flush().unwrap();
    let timer = Instant::now();
    let mut pages = 0;
    let mut written = 0;
    for tile in 1..=16 {
        let item = engine
            .apply_tick(engine.plan_tick(tile * 60_000 + 60_000).unwrap())
            .unwrap();
        pages += item.pages;
        written += item.buckets;
    }
    assert_eq!(written, 16);
    let final_result = engine
        .run_window(
            Span::new(900_000, 910_000).unwrap(),
            &QueryOptions::default(),
        )
        .unwrap();
    assert_eq!(final_result.windows[0].stats.unwrap().count, 4000);
    println!(
        "maintenance tiles=16 input_samples=64000 pages={pages} bucket_rows={written} us={}",
        timer.elapsed().as_micros()
    );
}

struct Cleanup(std::path::PathBuf);
impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
