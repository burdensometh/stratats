use std::{io::Read, path::Path};

use super::{integer, invalid, output};
use stratats::{
    Config, Coverage, Engine, Error, Input, Policy, Predicate, QueryOptions, Result, SeriesKey,
    Span,
};

pub fn read_batch(input: impl Read) -> Result<Vec<Input>> {
    let mut text = String::new();
    input
        .take(16 * 1024 * 1024 + 1)
        .read_to_string(&mut text)
        .map_err(|error| invalid(format!("cannot read batch input: {error}")))?;
    if text.len() > 16 * 1024 * 1024 {
        return Err(Error::Limit("TSV batch bytes"));
    }
    let mut rows = Vec::new();
    for (index, text) in text.lines().enumerate() {
        if text.trim().is_empty() || text.starts_with('#') {
            continue;
        }
        let mut fields = text.split('\t');
        let missing = || {
            invalid(format!(
                "batch line {}: expected time, value, metric and optional labels",
                index + 1
            ))
        };
        let time = integer(fields.next().ok_or_else(missing)?)?;
        let value = integer(fields.next().ok_or_else(missing)?)?;
        let metric = fields.next().ok_or_else(missing)?;
        let labels = fields
            .map(|field| {
                field
                    .split_once('=')
                    .map(|(name, value)| (name.to_owned(), value.to_owned()))
                    .ok_or_else(missing)
            })
            .collect::<Result<Vec<_>>>()?;
        let key = SeriesKey::new(metric, labels)?;
        if rows.len() == 65_536 {
            return Err(Error::Limit("TSV batch samples"));
        }
        rows.push(Input::new(key, time, value));
    }
    Ok(rows)
}

pub fn demo(path: &Path) -> Result<()> {
    let config = Config {
        history_start: -60_000,
        policy: Policy {
            raw_ttl_ms: 60_000,
            rollup_ttl_ms: 240_000,
        },
        ..Config::default()
    };
    let store = Engine::create(path, config)?;
    let north = SeriesKey::new("reading", vec![("site".into(), "north".into())])?;
    let south = SeriesKey::new("reading", vec![("site".into(), "south".into())])?;
    let choose =
        QueryOptions::metric("reading").with(Predicate::Equal("site".into(), "north".into()));
    let view_range = Span::new(-20_000, 20_000)?;
    output::appended(&store.append_batch(vec![
        Input::new(north.clone(), -15_000, 12),
        Input::new(south, -15_000, 100),
        Input::new(north.clone(), 1, 3),
    ])?);
    output::flushed(&store.flush()?);
    output::appended(&store.append_batch(vec![Input::new(north.clone(), -15_000, 41)])?);
    output::flushed(&store.flush()?);
    let snapshot = store.pin_view()?;
    let fixed = snapshot.scan_raw(view_range, &choose)?;
    output::raw(&fixed);
    assert_eq!(fixed.rows.first().map(|row| row.value), Some(41));

    let stale = store.plan_tick(60_000)?;
    output::appended(&store.append_batch(vec![Input::new(north, -15_000, 51)])?);
    if !matches!(store.apply_tick(stale), Err(Error::StalePlan)) {
        return Err(invalid("demo expected concurrent late-write exclusion"));
    }
    println!("stale_plan rejected");
    let committed = store.apply_tick(store.plan_tick(60_000)?)?;
    output::maintenance(&committed);
    let windows = store.run_window(view_range, &choose)?;
    let first = windows
        .windows
        .first()
        .ok_or_else(|| invalid("demo expected archived window"))?;
    assert_eq!(first.coverage, Coverage::Rollup);
    assert_eq!(first.stats.map(|stats| stats.sum), Some(51));
    output::windows(&windows);

    output::inspect(&store.inspect_view()?);
    assert_eq!(store.collect()?.len(), 0);
    assert_eq!(snapshot.scan_raw(view_range, &choose)?.rows, fixed.rows);
    drop(snapshot);
    println!("collected blocks={:?}", store.collect()?);
    drop(store);
    let store = Engine::open(path)?;
    assert_eq!(store.run_window(view_range, &choose)?, windows);
    println!("reopen matched windows");
    output::inspect(&store.inspect_view()?);
    Ok(())
}
