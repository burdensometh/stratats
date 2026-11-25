mod common;

use common::{conf, row, span, Dir};
use std::collections::BTreeMap;
use stratats::{blocks::Statistics, Coverage, Engine, QueryOptions, FRAME_MS};

#[test]
fn overlay_queries_and_tier_transitions_match_plain_map_reference() {
    for offset in [-28_000, -20_000, -7_000] {
        let d = Dir::new();
        let path = d.store();
        let store = Engine::create(&path, conf()).unwrap();
        let mut oracle = BTreeMap::new();
        let start = -30_000;
        let end = 30_000;
        for batch in 0..9i64 {
            let mut inputs = Vec::new();
            for n in 0..24 {
                let time = offset + ((batch * 17 + n * 13) % 110) * 500;
                let value = batch * 40 - n;
                oracle.insert(time, value);
                inputs.push(row(time, value));
            }
            store.append_batch(inputs).unwrap();
            if batch % 3 == 2 {
                store.flush().unwrap();
            }
            let answer = store
                .scan_raw(span(start, end), &QueryOptions::default())
                .unwrap();
            assert_eq!(
                answer
                    .rows
                    .iter()
                    .map(|p| (p.time, p.value))
                    .collect::<Vec<_>>(),
                oracle
                    .range(start..end)
                    .map(|(&time, &value)| (time, value))
                    .collect::<Vec<_>>()
            );
        }

        store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
        drop(store);
        let store = Engine::open(&path).unwrap();
        let result = store
            .run_window(span(start, end), &QueryOptions::default())
            .unwrap();
        for window in result.windows {
            let begin = window.span.start;
            let values: Vec<_> = oracle
                .range(begin..(begin + FRAME_MS))
                .map(|(_, &v)| v)
                .collect();
            let actual = window.stats.unwrap();
            assert_eq!(
                actual,
                Statistics {
                    count: values.len() as u64,
                    sum: values.iter().map(|&value| i128::from(value)).sum(),
                    min: values.iter().copied().min(),
                    max: values.iter().copied().max(),
                }
            );
            assert_eq!(
                window.coverage,
                if begin < 0 {
                    Coverage::Rollup
                } else {
                    Coverage::Raw
                }
            );
        }
    }
}
