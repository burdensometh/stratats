mod common;

use common::{conf, key, span, Dir};
use std::sync::{
    atomic::{AtomicI64, Ordering},
    Arc,
};
use stratats::{
    Clock, Config, Coverage, Engine, Error, FaultInjector, FaultPoint, Gap, Input, Paging,
    Predicate, QueryOptions, Result, Series, Window, WindowPage,
};

struct Fake(AtomicI64);
impl Clock for Fake {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

struct NoFault;
impl FaultInjector for NoFault {
    fn hit(&self, _: FaultPoint) -> Result<()> {
        Ok(())
    }
}

fn input(site: &str, time: i64, value: i64) -> Input {
    Input::new(key("reading", &[("site", site)]), time, value)
}

// Three series with one archived bucket each at -30_000 and one raw sample at
// 5_000. After the tick at 60_000 the store has rollup coverage for
// [-120_000, 0) and raw coverage from 0 on.
fn seed_with(store: &Engine) {
    store
        .append_batch(vec![
            input("north", -30_000, 1),
            input("south", -30_000, 2),
            input("east", -30_000, 3),
        ])
        .unwrap();
    store.flush().unwrap();
    store.apply_tick(store.plan_tick(60_000).unwrap()).unwrap();
    store
        .append_batch(vec![
            input("north", 5_000, 10),
            input("south", 5_000, 20),
            input("east", 5_000, 30),
        ])
        .unwrap();
}

fn read_all(store: &Engine, first: WindowPage) -> Vec<WindowPage> {
    let mut pages = vec![first];
    while let Some(next) = pages.last().unwrap().next {
        pages.push(store.window_page(&next).unwrap());
    }
    pages
}

fn windows_of(pages: &[WindowPage]) -> Vec<Window> {
    pages
        .iter()
        .flat_map(|page| page.windows.clone())
        .collect()
}

#[test]
fn pages_stitch_into_the_same_fixed_view_result() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    seed_with(&store);
    let options = QueryOptions::default();
    let area = span(-150_000, 20_000);
    let full = store.run_window(area, &options).unwrap();
    assert_eq!(full.windows.len(), 51);

    let first = store
        .start_window_pages(area, &options, Paging::new(4, 60_000))
        .unwrap();
    let pages = read_all(&store, first);
    assert_eq!(pages.len(), 13);
    for page in &pages[..pages.len() - 1] {
        assert_eq!(page.windows.len(), 4);
    }
    assert_eq!(pages.last().unwrap().windows.len(), 3);

    let stitched = windows_of(&pages);
    assert_eq!(stitched, full.windows);
    let mut by_position = stitched.clone();
    by_position.sort_by_key(|window| (window.series, window.bucket_start));
    assert_eq!(stitched, by_position);

    let mut series: Vec<Series> = Vec::new();
    for page in &pages {
        for item in &page.series {
            if series.last() != Some(item) {
                series.push(item.clone());
            }
        }
    }
    assert_eq!(series, full.series);

    let first_window = stitched[0];
    assert_eq!(first_window.coverage, Coverage::Uncovered);
    assert_eq!(first_window.gap, Some(Gap::BeforeHistory));
    assert!(first_window.stats.is_none());

    let archived = stitched
        .iter()
        .find(|window| window.series == 1 && window.bucket_start == -30_000)
        .unwrap();
    assert_eq!(archived.coverage, Coverage::Rollup);
    assert_eq!(archived.stats.unwrap().sum, 1);
    assert!(archived.rollup_block.is_some());

    let live = stitched
        .iter()
        .find(|window| window.series == 2 && window.bucket_start == 0)
        .unwrap();
    assert_eq!(live.coverage, Coverage::Raw);
    assert_eq!(live.stats.unwrap().sum, 20);

    let empty = stitched
        .iter()
        .find(|window| window.series == 3 && window.bucket_start == 10_000)
        .unwrap();
    assert_eq!(empty.stats.unwrap().count, 0);
}

#[test]
fn replayed_tokens_return_the_same_page_after_writes_and_retention() {
    let d = Dir::new();
    let clock = Arc::new(Fake(AtomicI64::new(1_000_000)));
    let store = Engine::create_with(d.store(), conf(), clock, Arc::new(NoFault)).unwrap();
    seed_with(&store);
    store.append_batch(vec![input("north", 15_000, 99)]).unwrap();
    store.flush().unwrap();

    let options = QueryOptions::default();
    let area = span(-150_000, 20_000);
    let full = store.run_window(area, &options).unwrap();
    let first = store
        .start_window_pages(area, &options, Paging::new(4, 300_000))
        .unwrap();
    let second = store.window_page(&first.next.unwrap()).unwrap();
    let pinned_gen = first.evidence.view_gen;

    // A retention generation retires the raw block the session is reading.
    store.apply_tick(store.plan_tick(120_000).unwrap()).unwrap();
    assert_eq!(
        store.inspect_view().unwrap().pinned_old_generations,
        [pinned_gen]
    );

    assert_eq!(store.window_page(&first.token).unwrap(), first);
    assert_eq!(store.window_page(&second.token).unwrap(), second);
    let pages = read_all(&store, first.clone());
    assert_eq!(windows_of(&pages), full.windows);
    assert!(pages.iter().all(|page| page.evidence.view_gen == pinned_gen
        && page.evidence.visible_sequence == full.evidence.visible_sequence));

    // A fresh read sees the new generation; the pinned pages do not.
    let fresh = store.run_window(area, &options).unwrap();
    assert_ne!(fresh.windows, windows_of(&pages));
    assert!(fresh
        .windows
        .iter()
        .any(|window| window.coverage == Coverage::Rollup && window.bucket_start == 0));
}

#[test]
fn the_last_page_replays_until_the_session_expires() {
    let d = Dir::new();
    let clock = Arc::new(Fake(AtomicI64::new(1_000_000)));
    let store = Engine::create_with(d.store(), conf(), clock.clone(), Arc::new(NoFault)).unwrap();
    seed_with(&store);
    let options = QueryOptions::default();
    let area = span(-150_000, 20_000);
    let first = store
        .start_window_pages(area, &options, Paging::new(50, 60_000))
        .unwrap();
    let last = store.window_page(&first.next.unwrap()).unwrap();
    assert!(last.next.is_none());
    assert_eq!(last.windows.len(), 1);
    assert_eq!(store.window_page(&last.token).unwrap(), last);

    clock.0.store(1_059_999, Ordering::SeqCst);
    assert_eq!(store.window_page(&last.token).unwrap(), last);
    clock.0.store(1_060_000, Ordering::SeqCst);
    assert!(matches!(
        store.window_page(&last.token),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store.window_page(&first.token),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store.release_window_pages(&last.token),
        Err(Error::Invalid(_))
    ));
    assert_eq!(store.inspect_view().unwrap().page_sessions, 0);
}

#[test]
fn release_and_expiry_make_pinned_blocks_collectable() {
    let d = Dir::new();
    let clock = Arc::new(Fake(AtomicI64::new(1_000_000)));
    let store = Engine::create_with(d.store(), conf(), clock.clone(), Arc::new(NoFault)).unwrap();
    seed_with(&store);
    assert_eq!(store.collect().unwrap().len(), 1);
    store.append_batch(vec![input("north", 15_000, 99)]).unwrap();
    store.flush().unwrap();

    let options = QueryOptions::default();
    let area = span(-150_000, 20_000);
    let first = store
        .start_window_pages(area, &options, Paging::new(4, 300_000))
        .unwrap();
    let pinned_gen = first.evidence.view_gen;
    store.apply_tick(store.plan_tick(120_000).unwrap()).unwrap();
    let status = store.inspect_view().unwrap();
    assert_eq!(status.page_sessions, 1);
    assert_eq!(status.pinned_old_generations, [pinned_gen]);
    assert!(store.collect().unwrap().is_empty());

    store.release_window_pages(&first.token).unwrap();
    let status = store.inspect_view().unwrap();
    assert_eq!(status.page_sessions, 0);
    assert!(status.pinned_old_generations.is_empty());
    assert_eq!(store.collect().unwrap().len(), 1);
    assert!(store.collect().unwrap().is_empty());

    // Expiry frees the session the same way: the next tick retires rollup
    // blocks that are still active in the pinned generation.
    let second = store
        .start_window_pages(area, &options, Paging::new(4, 60_000))
        .unwrap();
    store.apply_tick(store.plan_tick(300_000).unwrap()).unwrap();
    let status = store.inspect_view().unwrap();
    assert_eq!(status.page_sessions, 1);
    assert_eq!(status.pinned_old_generations.len(), 1);
    assert!(store.collect().unwrap().is_empty());

    clock.0.store(1_060_000, Ordering::SeqCst);
    let status = store.inspect_view().unwrap();
    assert_eq!(status.page_sessions, 0);
    assert!(status.pinned_old_generations.is_empty());
    assert!(matches!(
        store.window_page(&second.token),
        Err(Error::Invalid(_))
    ));
    assert_eq!(store.collect().unwrap().len(), 2);
}

#[test]
fn forged_or_stale_tokens_are_rejected() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    seed_with(&store);
    let options = QueryOptions::default();
    let area = span(-150_000, 20_000);
    let first = store
        .start_window_pages(area, &options, Paging::new(10, 60_000))
        .unwrap();
    let token = first.token;

    let mut forged = token;
    forged.session += 100;
    assert!(matches!(
        store.window_page(&forged),
        Err(Error::Invalid(_))
    ));

    let mut forged = token;
    forged.page = 6;
    assert!(matches!(
        store.window_page(&forged),
        Err(Error::Invalid(_))
    ));

    let mut forged = token;
    forged.view_gen += 1;
    assert!(matches!(
        store.window_page(&forged),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store.release_window_pages(&forged),
        Err(Error::Invalid(_))
    ));
    assert_eq!(store.window_page(&token).unwrap(), first);

    // Sessions are in-memory and do not survive a reopen.
    drop(store);
    let store = Engine::open(d.store()).unwrap();
    assert!(matches!(
        store.window_page(&token),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store.release_window_pages(&token),
        Err(Error::Invalid(_))
    ));
}

#[test]
fn paging_limits_match_the_whole_query_limits() {
    let d = Dir::new();
    let config = Config {
        max_result: 40,
        ..conf()
    };
    let store = Engine::create(d.store(), config).unwrap();
    seed_with(&store);
    let options = QueryOptions::default();
    let area = span(-150_000, 20_000);
    assert!(matches!(
        store.run_window(area, &options),
        Err(Error::Limit(_))
    ));
    assert!(matches!(
        store.start_window_pages(area, &options, Paging::new(4, 60_000)),
        Err(Error::Limit(_))
    ));
    assert_eq!(store.inspect_view().unwrap().page_sessions, 0);
    assert!(matches!(
        store.start_window_pages(area, &options, Paging::new(0, 60_000)),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store.start_window_pages(area, &options, Paging::new(4, 0)),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store.start_window_pages(area, &options, Paging::new(4, -1)),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        store.start_window_pages(span(0, 20_000), &options, Paging::new(41, 60_000)),
        Err(Error::Limit(_))
    ));
}

#[test]
fn an_empty_match_is_one_terminal_page() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    seed_with(&store);
    let options = QueryOptions::metric("absent");
    let first = store
        .start_window_pages(span(-150_000, 20_000), &options, Paging::new(4, 60_000))
        .unwrap();
    assert!(first.windows.is_empty());
    assert!(first.series.is_empty());
    assert!(first.next.is_none());
    assert_eq!(store.window_page(&first.token).unwrap(), first);
    store.release_window_pages(&first.token).unwrap();
    assert_eq!(store.inspect_view().unwrap().page_sessions, 0);
}

#[test]
fn independent_sessions_and_out_of_order_fetches_agree() {
    let d = Dir::new();
    let store = Engine::create(d.store(), conf()).unwrap();
    seed_with(&store);
    let area = span(-150_000, 20_000);
    let north = QueryOptions::metric("reading").with(Predicate::Equal(
        "site".to_owned(),
        "north".to_owned(),
    ));
    let full = store.run_window(area, &north).unwrap();
    assert_eq!(full.windows.len(), 17);

    let a = store
        .start_window_pages(area, &north, Paging::new(6, 60_000))
        .unwrap();
    let b = store
        .start_window_pages(area, &QueryOptions::default(), Paging::new(6, 60_000))
        .unwrap();
    assert_ne!(a.token.session, b.token.session);
    assert_eq!(store.inspect_view().unwrap().page_sessions, 2);

    let a1 = store.window_page(&a.next.unwrap()).unwrap();
    let a2 = store.window_page(&a1.next.unwrap()).unwrap();
    assert!(a2.next.is_none());
    let a0 = store.window_page(&a.token).unwrap();
    let stitched: Vec<Window> = [&a0, &a1, &a2]
        .into_iter()
        .flat_map(|page| page.windows.clone())
        .collect();
    assert_eq!(stitched, full.windows);
    assert!(a0.series == a1.series && a1.series == a2.series);

    store.release_window_pages(&b.token).unwrap();
    assert_eq!(store.window_page(&a2.token).unwrap(), a2);
    assert_eq!(store.inspect_view().unwrap().page_sessions, 1);
}
