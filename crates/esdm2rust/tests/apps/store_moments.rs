//! A cursor and the event store it comes from, the size of the window and the memory a feed needs.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashSet;
use std::sync::atomic::{AtomicIsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mongodb::bson::{Document, doc};
use serde_json::json;

use crate::failure::{Failure, pauses};
use crate::feeds::Follower;
use crate::kit::{App, Proxy, eventually, fact, ran, store_fact};
use crate::registry::{Registry, Slot};
use crate::store::{Event, Store};
use crate::subscription::{self, Subscription};

const OTHER_STORE: &str = "the event store is not the one this read store has read";

async fn three(store: &Store) {
    for n in 1..=3 {
        store_fact(store, &format!("/row/{n}"), fact("test.row.a", json!({})), Vec::new()).await.expect("stored");
    }
}

// blueprint-test: R11-4.event-store-of-another-moment-ends-the-boot
#[tokio::test]
async fn event_store_of_another_moment_ends_the_boot() {
    let app = App::ready().await;
    three(&app.state.store).await;
    let rows = app.state.db.collection::<Document>("subscriptions");
    for stored in [doc! { "position": 99_i64 }, doc! { "position": 2_i64, "last": { "id": "2", "hash": "f".repeat(64) } }] {
        rows.update_one(doc! { "_id": "readers_1" }, doc! { "$set": stored }).await.expect("a cursor");
        let worker = tokio::time::timeout(Duration::from_secs(30), ran(&app.settings, &[], &[("APP_ROLE", "worker")])).await.expect("the worker ends");
        assert!(worker.code == 78 && worker.err.contains(OTHER_STORE), "{} {}", worker.code, worker.err);
    }
}

// blueprint-test: R11-4.cursor-of-an-older-release-goes-on
#[tokio::test]
async fn cursor_of_an_older_release_goes_on() {
    let app = App::starting().await;
    three(&app.state.store).await;
    let newest = app.state.store.head().await.expect("a head").expect("events");
    let last = async |position: i64| doc! { "id": position.to_string(), "hash": crate::kit_store::hash_of(&app, position).await };
    let cursors = [("older_1", doc! { "position": newest - 1 }), ("newer_1", doc! { "position": newest - 1, "last": last(newest - 2).await })];
    for (id, stored) in cursors {
        let feed = Follower::stored(id, &app.state.store, &app.state.db, stored).await;
        feed.until("running", Some(newest)).await;
        assert_eq!(feed.seen(), [newest], "{id}");
        assert_eq!(feed.row().await.get_document("last"), Ok(&last(newest).await), "{id}");
    }
}

// blueprint-test: R12-3.worker-beside-a-busy-one-boots
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worker_beside_a_busy_one_boots() {
    const ID: &str = "readers_1";
    let app = App::ready().await;
    three(&app.state.store).await;
    let newest = async |state: &crate::AppState| {
        let at = state.store.head().await.expect("a head").expect("events");
        (at, crate::cursor::Last { id: at.to_string(), hash: state.store.hash_at(&at.to_string()).await.expect("a hash").expect("an event") })
    };
    let (third, last) = newest(&app.state).await;
    crate::cursor::save(&app.state.db, ID, third, Some(&last), &[]).await.expect("a cursor");
    let other = crate::stores(&app.settings).await.expect("the stores");
    let busy = tokio::spawn(async move {
        loop {
            store_fact(&other.store, "/row/1", fact("test.row.a", json!({})), Vec::new()).await.expect("stored");
            let (at, last) = newest(&other).await;
            crate::cursor::save(&other.db, ID, at, Some(&last), &[]).await.expect("a cursor");
        }
    });
    let at = async || crate::cursor::load(&app.state.db, ID).await.expect("a cursor");
    eventually("the other one writes", || async { at().await > Some(third + 10) }).await;
    let before = at().await;
    let mut failed = Vec::new();
    // Each read of the cursor is held back, so the other one moves between the two reads of a check.
    let store = crate::kit::Watched::on(&app.settings).await;
    store.delay(&["find"], 300, 10).await;
    let booting = crate::AppState { db: store.db.clone(), ..app.state.clone() };
    for _ in 0..300 {
        failed.extend(crate::cursor::check_store(&booting, ID).await.err().map(|failure| failure.message));
    }
    let after = at().await;
    assert!(failed.is_empty() && after > before, "{} of 300 failed, {before:?} {after:?}: {:?}", failed.len(), failed.first());
    eventually("the other one still writes", || async { at().await > after }).await;
    assert!(!busy.is_finished());
    busy.abort();
}

/// Handles the events of one type or of all, fails on the one it is told and waits for a permit at another one.
struct Kind {
    store: Store,
    ty: &'static str,
    broken: Arc<Mutex<Option<i64>>>,
    waits: Option<(i64, Arc<tokio::sync::Semaphore>)>,
    handled: Arc<Mutex<Vec<i64>>>,
}

impl Subscription for Kind {
    type Event = Event;

    fn place(event: &Event) -> (i64, Slot) {
        crate::projection::place(event)
    }

    async fn same_store(&self, after: Option<i64>, last: Option<&crate::cursor::Last>) -> Result<(), Failure> {
        crate::cursor::same_store(&self.store, after, last).await
    }

    async fn feed(&self, after: Option<i64>) -> Result<crate::store::Feed, Failure> {
        self.store.observe(after).await
    }

    fn key(&self, event: &Event) -> Result<Option<String>, Failure> {
        Ok(event.ty().starts_with(self.ty).then(|| "row".to_owned()))
    }

    async fn handle(&self, event: &Event) -> Result<(), Failure> {
        let n = crate::projection::payload(event)["n"].as_i64().expect("a number");
        if *self.broken.lock().expect("a number") == Some(n) {
            return Err(Failure::fatal("broken"));
        }
        if let Some((_, gate)) = self.waits.as_ref().filter(|(at, _)| *at == n) {
            drop(gate.acquire().await);
        }
        self.handled.lock().expect("the events").push(n);
        Ok(())
    }
}

const PAIR: [&str; 2] = ["rows_1", "others_1"];

/// The registry of one worker with two subscriptions, each at its cursor.
async fn pair(app: &App, cursors: [Option<i64>; 2]) -> Registry {
    for (id, cursor) in PAIR.iter().zip(cursors) {
        let mut row = crate::registry::running();
        row.extend(doc! { "_id": *id, "position": cursor });
        app.state.db.collection::<Document>("subscriptions").insert_one(row).await.expect("a document");
    }
    Registry::new(app.state.db.clone(), PAIR.map(str::to_owned).to_vec(), Vec::new())
}

// blueprint-test: R12-4.subscription-far-behind-loses-nothing
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subscription_far_behind_loses_nothing() {
    let app = App::starting().await;
    let put = async |numbers: std::ops::Range<i64>| {
        for n in numbers {
            store_fact(&app.state.store, "/row/1", fact("test.row.a", json!({ "n": n })), Vec::new()).await.expect("stored");
        }
        app.state.store.head().await.expect("a head")
    };
    let head = put(0..350).await;
    let registry = pair(&app, [head, None]).await;
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let handled = [Arc::<Mutex<Vec<i64>>>::default(), Arc::default()];
    let waits = [None, Some((20, gate.clone()))];
    let runs: Vec<_> = PAIR
        .iter()
        .zip(waits.into_iter().zip(&handled))
        .map(|(id, (waits, handled))| {
            let all = Kind { store: app.state.store.clone(), ty: "test.row.", broken: Arc::default(), waits, handled: handled.clone() };
            tokio::spawn(subscription::run(registry.clone(), (*id).to_owned(), Arc::default(), Arc::new(all)))
        })
        .collect();
    let count = |of: usize| handled[of].lock().expect("the events").len();
    eventually("the second one is on its way", || async { count(1) == 20 }).await;
    let head = put(350..400).await;
    eventually("the first one has the new events", || async { count(0) == 50 }).await;
    assert_eq!(count(1), 20);
    gate.add_permits(1);
    let at = async |id: &str| crate::cursor::load(&app.state.db, id).await.expect("a cursor");
    eventually("both are at the end", || async { at(PAIR[0]).await == head && at(PAIR[1]).await == head }).await;
    for (handled, expected) in handled.iter().zip([350..400, 0..400]) {
        assert_eq!(*handled.lock().expect("the events"), expected.collect::<Vec<i64>>());
    }
    runs.iter().for_each(|run| run.abort());
}

// blueprint-test: R12-4.restarted-subscription-takes-no-page-of-another
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restarted_subscription_takes_no_page_of_another() {
    pauses::record();
    let app = App::starting().await;
    let turns = async |numbers: std::ops::Range<i64>| {
        for n in numbers {
            for kind in ["a", "b"] {
                store_fact(&app.state.store, &format!("/row/{kind}"), fact(&format!("test.row.{kind}"), json!({ "n": n })), Vec::new()).await.expect("stored");
            }
        }
        app.state.store.head().await.expect("a head").expect("events")
    };
    let middle = turns(0..30).await;
    let mut settings = app.settings.clone();
    let (proxy, url) = Proxy::before(crate::kit_store::event_store_url(&mut settings)).await;
    *crate::kit_store::event_store_url(&mut settings) = url;
    let store = crate::stores(&settings).await.expect("the stores").store;
    let ids = PAIR;
    let registry = pair(&app, [None, None]).await;
    let broken = Arc::new(Mutex::new(Some(10)));
    let handled = [Arc::<Mutex<Vec<i64>>>::default(), Arc::default()];
    let kind = |of: usize| Arc::new(Kind { store: store.clone(), ty: ["test.row.a", "test.row.b"][of], broken: if of == 0 { broken.clone() } else { Arc::default() }, waits: None, handled: handled[of].clone() });
    let run = |of: usize| tokio::spawn(subscription::run(registry.clone(), ids[of].to_owned(), Arc::default(), kind(of)));
    let at = async |id: &str| crate::cursor::load(&app.state.db, id).await.expect("a cursor");
    let first = run(0);
    eventually("the first one halts", || registry.is_halted(ids[0])).await;
    let second = run(1);
    eventually("the second one is at the end", || async { at(ids[1]).await == Some(middle) }).await;
    // The next answer with an event is the one to the second subscription, from the end on.
    let held = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = held.clone();
    proxy.rule(move |app, bytes| {
        let page = !app && bytes.windows(9).any(|w| w == b"test.row.");
        if page && !seen.swap(true, Ordering::SeqCst) { crate::kit::Act::Stall } else { crate::kit::Act::Pass }
    });
    let end = turns(30..50).await;
    eventually("a page is held back", || async { held.load(Ordering::SeqCst) }).await;
    *broken.lock().expect("a number") = None;
    registry.retry(ids[0]).await.expect("a repair");
    eventually("the first one goes on", || async { !registry.is_halted(ids[0]).await }).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!((at(ids[1]).await, handled[1].lock().expect("the events").len()), (Some(middle), 30), "the page was not under way");
    proxy.open();
    eventually("both are at the end", || async { at(ids[0]).await == Some(end) && at(ids[1]).await == Some(end) }).await;
    for handled in &handled {
        assert_eq!(*handled.lock().expect("the events"), (0..50).collect::<Vec<_>>());
    }
    first.abort();
    second.abort();
}

// blueprint-test: R11-4.restore-under-a-running-worker-halts
#[tokio::test]
async fn restore_under_a_running_worker_halts() {
    pauses::record();
    let app = App::starting().await;
    three(&app.state.store).await;
    let newest = app.state.store.head().await.expect("a head").expect("events");
    let mut settings = app.settings.clone();
    let (proxy, url) = Proxy::before(crate::kit_store::event_store_url(&mut settings)).await;
    *crate::kit_store::event_store_url(&mut settings) = url;
    let behind = crate::stores(&settings).await.expect("the stores");
    let feed = Follower::start(&behind.store, &app.state.db).await;
    feed.until("running", Some(newest)).await;
    let _older = crate::kit_store::restored(&app, &proxy).await;
    proxy.cut();
    tokio::time::sleep(Duration::from_millis(100)).await;
    proxy.open();
    let status = feed.until("halted", None).await;
    assert_eq!((&status["event"], &status["attempts"]), (&json!({ "id": newest.to_string(), "type": "read-after" }), &json!(3)), "{status}");
    assert!(status["error"].as_str().is_some_and(|e| e.contains(OTHER_STORE)), "{status}");
    assert_eq!(crate::cursor::load(&app.state.db, crate::feeds::ID).await.expect("a cursor"), Some(newest));
}

/// A subscription with one lane per subject, whose first event waits until it is released.
struct Held {
    store: Store,
    ty: String,
    gate: tokio::sync::Semaphore,
    handled: Mutex<HashSet<i64>>,
    started: AtomicIsize,
}

impl Subscription for Held {
    type Event = Event;

    fn place(event: &Event) -> (i64, Slot) {
        crate::projection::place(event)
    }

    async fn feed(&self, after: Option<i64>) -> Result<crate::store::Feed, Failure> {
        self.store.observe(after).await
    }

    fn mark(event: &Event) -> (Option<String>, usize) {
        crate::projection::mark(event)
    }

    fn key(&self, event: &Event) -> Result<Option<String>, Failure> {
        Ok((event.ty() == self.ty).then(|| event.subject().to_owned()))
    }

    async fn handle(&self, event: &Event) -> Result<(), Failure> {
        let (position, _) = Self::place(event);
        self.started.fetch_add(1, Ordering::SeqCst);
        if event.subject().ends_with("/0") {
            drop(self.gate.acquire().await);
        } else {
            self.handled.lock().expect("the events").insert(position);
        }
        Ok(())
    }
}

async fn run_held(app: &App, store: &Store, id: &str, ty: &str) -> (Arc<Held>, tokio::task::JoinHandle<()>) {
    let mut row = crate::registry::running();
    row.extend(doc! { "_id": id, "position": null });
    app.state.db.collection::<Document>("subscriptions").insert_one(row).await.expect("a document");
    let held = Arc::new(Held { store: store.clone(), ty: ty.to_owned(), gate: tokio::sync::Semaphore::new(0), handled: Mutex::default(), started: AtomicIsize::new(0) });
    let registry = Registry::new(app.state.db.clone(), vec![id.to_owned()], Vec::new());
    let task = tokio::spawn(subscription::run(registry, id.to_owned(), Arc::default(), held.clone()));
    (held, task)
}

// blueprint-test: R11-16.window-ends-at-its-size
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn window_ends_at_its_size() {
    let app = App::starting().await;
    let sizes = |first: usize, others: usize, count: usize| std::iter::once(first).chain(std::iter::repeat_n(others, count - 1)).collect::<Vec<_>>();
    let cases = [("test.row.a", sizes(1_048_576, 1_048_576, 80), 63, 79), ("test.row.b", sizes(68_157_440, 0, 4), 0, 3)];
    let store = crate::kit_store::with_large(&app, &cases.clone().map(|(ty, sizes, ..)| (ty, sizes))).await;
    for (ty, _, before, after) in cases {
        let (held, task) = run_held(&app, &store, &format!("{ty}_1"), ty).await;
        let handled = || held.handled.lock().expect("the events").len();
        eventually("the window is full", || async { held.started.load(Ordering::SeqCst) > 0 && handled() >= before }).await;
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(handled(), before, "{ty}");
        held.gate.add_permits(1);
        eventually("all are handled", || async { handled() == after }).await;
        task.abort();
    }
}

struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);

// SAFETY: every call goes to the allocator of the system as it is.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static MEMORY: Counting = Counting;

// blueprint-test: R11-6.memory-does-not-grow-with-the-events
#[tokio::test]
#[ignore = "full tier"]
async fn memory_does_not_grow_with_the_events() {
    let app = App::starting().await;
    let feed = Follower::start(&app.state.store, &app.state.db).await;
    let text = "x".repeat(8_192);
    let mut live = Vec::new();
    for count in [1_000, 4_000] {
        for n in 0..count / 50 {
            let put = |i: usize| store_fact(&app.state.store, "/row/1", fact("test.row.a", json!({ "n": n * 50 + i, "text": text })), Vec::new());
            futures::future::try_join_all((0..50).map(put)).await.expect("stored");
        }
        let head = app.state.store.head().await.expect("a head");
        feed.until("running", head).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        live.push(LIVE.load(Ordering::SeqCst));
    }
    assert!(live[1] - live[0] < 8_000_000, "{live:?}");
}
