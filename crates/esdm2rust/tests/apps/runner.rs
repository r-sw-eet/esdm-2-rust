use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use mongodb::bson::{Bson, Document, doc};
use serde_json::{Value, json};

use crate::failure::{Failure, pauses};
use crate::kit::{App, Watched, eventually, recorded};
use crate::registry::{Registry, Slot};
use crate::subscription::{self, Lanes, Subscription};

/// An event of a test feed: its position is its id.
#[derive(Debug, Clone)]
struct Fake {
    position: i64,
    subject: &'static str,
}

fn feed3() -> Vec<Fake> {
    (1..=3).map(|position| Fake { position, subject: "a" }).collect()
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Does {
    Passes,
    Fails,
    Outage,
    Panics,
    /// The handler waits for a task something else cancelled.
    Cancelled,
    Takes(u64),
    FailsAfter(u64),
    AwayAfter(u64),
    /// The handler waits until `release`.
    Held,
}

/// What happens on each run of an event, in turn; the last entry stays.
#[derive(Default)]
struct Plan {
    handles: HashMap<i64, Vec<Does>>,
    keys: HashMap<i64, Vec<Does>>,
}

struct Scripted {
    events: Arc<Mutex<Vec<Fake>>>,
    plan: Mutex<Plan>,
    /// Every run of the handler: the position when it starts, and again negative when it ends.
    runs: Mutex<Vec<i64>>,
    gate: tokio::sync::Semaphore,
}

impl Scripted {
    fn new(events: Vec<Fake>, handles: &[(i64, &[Does])]) -> Arc<Self> {
        let handles = handles.iter().map(|(position, does)| (*position, does.to_vec())).collect();
        Arc::new(Self { events: Arc::new(Mutex::new(events)), plan: Mutex::new(Plan { handles, keys: HashMap::new() }), runs: Mutex::default(), gate: tokio::sync::Semaphore::new(0) })
    }

    fn runs_of(&self, position: i64) -> usize {
        self.runs.lock().expect("runs").iter().filter(|p| **p == position).count()
    }

    fn started(&self) -> Vec<i64> {
        self.runs.lock().expect("runs").iter().copied().filter(|p| *p >= 0).collect()
    }

    fn next(plan: &mut HashMap<i64, Vec<Does>>, position: i64) -> Does {
        match plan.get_mut(&position) {
            None => Does::Passes,
            Some(left) if left.len() > 1 => left.remove(0),
            Some(left) => left[0],
        }
    }

    fn store(&self, position: i64, subject: &'static str) {
        self.events.lock().expect("events").push(Fake { position, subject });
    }

    fn release(&self) {
        self.gate.add_permits(1000);
    }

    fn ended(&self, position: i64) -> bool {
        self.runs.lock().expect("runs").contains(&-position)
    }

    fn fixed(&self, position: i64) {
        self.plan.lock().expect("a plan").handles.remove(&position);
    }
}

impl Subscription for Scripted {
    type Event = Fake;

    fn place(event: &Fake) -> (i64, Slot) {
        (event.position, Slot::event(&event.position.to_string(), "test.row.a"))
    }

    fn settles(&self) -> Duration {
        Duration::ZERO
    }

    async fn feed(&self, after: Option<i64>) -> Result<futures::stream::BoxStream<'static, Result<Fake, Failure>>, Failure> {
        let events = self.events.clone();
        let feed = futures::stream::unfold(after.unwrap_or(-1), move |after| {
            let events = events.clone();
            async move {
                loop {
                    let next = events.lock().expect("events").iter().find(|e| e.position > after).cloned();
                    match next {
                        Some(event) => return Some((Ok(event.clone()), event.position)),
                        None => tokio::time::sleep(Duration::from_millis(5)).await,
                    }
                }
            }
        });
        Ok(feed.boxed())
    }

    fn key(&self, event: &Fake) -> Result<Option<String>, Failure> {
        let does = Self::next(&mut self.plan.lock().expect("a plan").keys, event.position);
        match does {
            Does::Panics => panic!("no key"),
            Does::Fails => Err(Failure::fatal("no key")),
            _ => Ok(Some(event.subject.to_owned())),
        }
    }

    async fn handle(&self, event: &Fake) -> Result<(), Failure> {
        self.runs.lock().expect("runs").push(event.position);
        let does = Self::next(&mut self.plan.lock().expect("a plan").handles, event.position);
        match does {
            Does::Passes => {}
            Does::Fails => return Err(Failure::fatal("boom")),
            Does::Outage => return Err(Failure::transient("away")),
            Does::Panics => panic!("boom"),
            Does::Cancelled => {
                let task = tokio::spawn(std::future::pending::<()>());
                task.abort();
                task.await?;
            }
            Does::Takes(millis) => tokio::time::sleep(Duration::from_millis(millis)).await,
            Does::Held => drop(self.gate.acquire().await),
            Does::FailsAfter(millis) => {
                tokio::time::sleep(Duration::from_millis(millis)).await;
                return Err(Failure::fatal("boom"));
            }
            Does::AwayAfter(millis) => {
                tokio::time::sleep(Duration::from_millis(millis)).await;
                return Err(Failure::transient("away"));
            }
        }
        self.runs.lock().expect("runs").push(-event.position);
        Ok(())
    }
}

const ID: &str = "test_1";

/// A subscription on the read store of an app, and what the store says of it.
struct Run {
    app: App,
    registry: Registry,
    task: tokio::task::JoinHandle<()>,
    store: Watched,
}

impl Run {
    async fn of(subscription: &Arc<Scripted>) -> Self {
        Self::with(subscription, doc! {}).await
    }

    /// The subscription with a stored document that has these fields.
    async fn with(subscription: &Arc<Scripted>, stored: Document) -> Self {
        let app = App::starting().await;
        let store = Watched::on(&app.settings).await;
        Self::on(app, store, subscription, stored).await
    }

    async fn on(app: App, store: Watched, subscription: &Arc<Scripted>, stored: Document) -> Self {
        let mut row = crate::registry::running();
        row.extend(doc! { "_id": ID, "position": Bson::Null });
        row.extend(stored);
        app.state.db.collection::<Document>("subscriptions").insert_one(row).await.expect("a document");
        let registry = Registry::new(store.db.clone(), vec![ID.to_owned()], Vec::new());
        let task = tokio::spawn(subscription::run(registry.clone(), ID.to_owned(), Arc::<Lanes>::default(), subscription.clone()));
        Self { app, registry, task, store }
    }

    /// A new worker on the same stores.
    fn again(&mut self, subscription: &Arc<Scripted>) {
        self.task.abort();
        self.registry = Registry::new(self.store.db.clone(), vec![ID.to_owned()], Vec::new());
        self.task = tokio::spawn(subscription::run(self.registry.clone(), ID.to_owned(), Arc::default(), subscription.clone()));
    }

    async fn row(&self) -> Document {
        self.app.state.db.collection::<Document>("subscriptions").find_one(doc! { "_id": ID }).await.expect("the read store").expect("a document")
    }

    async fn status(&self) -> Value {
        self.registry.all().await.expect("the status")[0].entry()
    }

    async fn cursor(&self) -> Option<i64> {
        crate::cursor::load(&self.app.state.db, ID).await.expect("the cursor")
    }

    async fn until_cursor(&self, position: i64) {
        eventually("the cursor", || async { self.cursor().await == Some(position) }).await;
    }

    async fn until(&self, state: &str) -> Value {
        eventually(state, || async { self.status().await["state"] == state }).await;
        self.status().await
    }

    /// The halt with its attempts and event, and the cursor once the older events are done.
    async fn halted_at(&self, event: &str, cursor: Option<i64>) {
        eventually("the halt at the event", || async { let s = self.status().await; s["state"] == "halted" && s["event"]["id"] == event }).await;
        assert_eq!(self.status().await["attempts"], 3);
        eventually("the saved cursor", || async { self.cursor().await == cursor }).await;
    }
}

// blueprint-test: R6-4.any-throw-halts-at-three
#[tokio::test]
async fn any_throw_halts_at_three() {
    pauses::record();
    let subscription = Scripted::new(feed3(), &[(2, &[Does::Panics])]);
    let run = Run::of(&subscription).await;
    run.halted_at("2", Some(1)).await;
    assert_eq!(subscription.runs_of(2), 3);
    assert_eq!(subscription.runs_of(3), 0);
}

// blueprint-test: R6-4.escaped-failure-closes-its-event
#[tokio::test]
async fn escaped_failure_closes_its_event() {
    pauses::record();
    let subscription = Scripted::new(feed3(), &[(2, &[Does::Fails])]);
    let broken = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let once = broken.clone();
    // The failure rule itself panics when it writes the halt.
    let tell = move |command: &str, sent: &Document| {
        let written = || sent.get_array("updates").ok()?.first()?.as_document()?.get_document("u").ok()?.get_document("$set").ok()?.get_str("state").ok();
        let halts = command == "update" && written() == Some("halted");
        assert!(!halts || once.swap(true, std::sync::atomic::Ordering::SeqCst), "the halt cannot be built");
    };
    let app = App::starting().await;
    let store = Watched::at(&app.settings.mongo_url, &app.settings.mongo_db, tell).await;
    let run = Run::on(app, store, &subscription, doc! {}).await;
    run.halted_at("2", Some(1)).await;
    assert!(broken.load(std::sync::atomic::Ordering::SeqCst));
    assert_eq!((subscription.runs_of(2), subscription.runs_of(3)), (3, 0));
    assert!(!run.task.is_finished());
}

// blueprint-test: R6-4.stray-interrupt-is-transient
#[tokio::test]
async fn stray_interrupt_is_transient() {
    pauses::record();
    let subscription = Scripted::new(feed3(), &[(2, &[Does::Cancelled, Does::Cancelled, Does::Cancelled, Does::Passes])]);
    let run = Run::of(&subscription).await;
    run.until_cursor(3).await;
    assert_eq!(subscription.started(), [1, 2, 2, 2, 2, 3]);
    let status = run.until("running").await;
    assert_eq!(status["attempts"], 0);
}

// blueprint-test: R6-4.own-stop-ends-the-lane
#[tokio::test]
async fn own_stop_ends_the_lane() {
    let subscription = Scripted::new(feed3(), &[(2, &[Does::Takes(600_000), Does::Passes])]);
    let mut run = Run::of(&subscription).await;
    eventually("event 2 runs", || async { subscription.runs_of(2) == 1 }).await;
    run.until_cursor(1).await;
    run.again(&subscription);
    run.until_cursor(3).await;
    assert_eq!(subscription.started(), [1, 2, 2, 3]);
    let row = run.row().await;
    assert_eq!((row.get_str("state"), row.get("failures")), (Ok("running"), None));
}

// blueprint-test: P1002-1.transient-is-retried-for-ever
#[tokio::test]
async fn transient_is_retried_for_ever() {
    pauses::record();
    let mut does = vec![Does::Outage; 10];
    does.push(Does::Passes);
    let subscription = Scripted::new(feed3(), &[(2, &does)]);
    let run = Run::of(&subscription).await;
    run.until_cursor(3).await;
    assert_eq!(subscription.runs_of(2), 11);
    let pauses: Vec<u128> = pauses::taken().iter().map(Duration::as_millis).collect();
    assert_eq!(pauses, [500, 1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000, 30000]);
    assert_eq!(run.until("running").await["attempts"], 0);
    assert!(run.row().await.get_document("failures").map_or(true, Document::is_empty));
}

// blueprint-test: P1002-2.lane-key-runs-under-the-rule
#[tokio::test]
async fn lane_key_runs_under_the_rule() {
    pauses::record();
    let subscription = Scripted::new(feed3(), &[]);
    subscription.plan.lock().expect("a plan").keys.insert(2, vec![Does::Panics]);
    let run = Run::of(&subscription).await;
    run.halted_at("2", Some(1)).await;
    assert_eq!(subscription.started(), [1]);
}

// blueprint-test: P1002-2.outages-between-neither-count-nor-clear
#[tokio::test]
async fn outages_between_neither_count_nor_clear() {
    use Does::{Fails, Outage};
    pauses::record();
    let subscription = Scripted::new(feed3(), &[(2, &[Fails, Outage, Fails, Outage, Outage, Fails])]);
    let run = Run::of(&subscription).await;
    run.halted_at("2", Some(1)).await;
    assert_eq!(subscription.runs_of(2), 6);
}

// blueprint-test: P1002-12.passed-earlier-step-keeps-the-count
#[tokio::test]
async fn passed_earlier_step_keeps_the_count() {
    pauses::record();
    let subscription = Scripted::new(feed3(), &[(2, &[Does::Fails])]);
    subscription.plan.lock().expect("a plan").keys.insert(2, vec![Does::Fails, Does::Passes]);
    let run = Run::with(&subscription, doc! { "position": 1_i64, "failures": { "2": 1_i64 } }).await;
    run.halted_at("2", Some(1)).await;
    assert_eq!(subscription.runs_of(2), 1);
}

// blueprint-test: P1002-9.keys-run-side-by-side-one-key-in-order
#[tokio::test]
async fn keys_run_side_by_side_one_key_in_order() {
    let subjects = ["s1", "s2", "s3", "s4"];
    let events: Vec<Fake> = (0..20).map(|n| Fake { position: n + 1, subject: subjects[n as usize % 4] }).collect();
    let subscription = Scripted::new(events, &[(1, &[Does::Takes(500)])]);
    let run = Run::of(&subscription).await;
    eventually("the first event ends", || async { subscription.runs.lock().expect("runs").contains(&-1) }).await;
    let before: Vec<i64> = subscription.runs.lock().expect("runs").iter().copied().take_while(|p| *p != -1).filter(|p| *p < 0).collect();
    assert_eq!(before.len(), 15, "{before:?}");
    run.until_cursor(20).await;
    let ended = subscription.started();
    for subject in 0..4 {
        let of: Vec<i64> = ended.iter().copied().filter(|p| (p - 1) % 4 == subject).collect();
        assert!(of.is_sorted() && of.len() == 5, "{of:?}");
    }
}

// blueprint-test: P1002-9.halt-stops-its-key
#[tokio::test]
async fn halt_stops_its_key() {
    pauses::record();
    let subscription = Scripted::new(feed3(), &[(2, &[Does::Fails])]);
    let run = Run::of(&subscription).await;
    run.halted_at("2", Some(1)).await;
    assert_eq!(subscription.runs_of(3), 0);
    subscription.fixed(2);
    run.registry.retry(ID).await.expect("a halt to lift");
    run.until_cursor(3).await;
    assert_eq!(subscription.started(), [1, 2, 2, 2, 2, 3]);
}

// blueprint-test: P1002-9.older-events-of-other-keys-finish
#[tokio::test]
async fn older_events_of_other_keys_finish() {
    pauses::record();
    let events = vec![Fake { position: 1, subject: "a" }, Fake { position: 2, subject: "b" }];
    let subscription = Scripted::new(events, &[(1, &[Does::Takes(300)]), (2, &[Does::Fails])]);
    let run = Run::of(&subscription).await;
    run.halted_at("2", Some(1)).await;
    assert!(subscription.runs.lock().expect("runs").contains(&-1));
}

// blueprint-test: P1002-9.repair-while-another-lane-writes
#[tokio::test]
async fn repair_while_another_lane_writes() {
    pauses::record();
    let events = vec![Fake { position: 1, subject: "a" }, Fake { position: 2, subject: "b" }];
    let subscription = Scripted::new(events, &[(1, &[Does::Takes(1500)]), (2, &[Does::Fails])]);
    let run = Run::of(&subscription).await;
    run.until("halted").await;
    subscription.fixed(2);
    run.registry.retry(ID).await.expect("a halt to lift");
    subscription.store(3, "c");
    run.until_cursor(3).await;
    assert_eq!((subscription.runs_of(1), subscription.runs_of(3)), (1, 1));
    assert_eq!(run.until("running").await["attempts"], 0);
}

// blueprint-test: S3-registry.halt-and-skip-log-critical
#[tokio::test]
async fn halt_and_skip_log_critical() {
    let log = recorded();
    pauses::record();
    let subscription = Scripted::new(feed3(), &[(2, &[Does::Fails])]);
    let run = Run::of(&subscription).await;
    run.halted_at("2", Some(1)).await;
    let critical = |part: &str| log.lines().iter().filter(|l| l.contains("critical=true") && l.contains(part)).count();
    assert_eq!(critical("ops retry test_1"), 1, "{:?}", log.lines());
    let refused = run.registry.skip(ID, "3").await.expect_err("another event");
    assert_eq!((refused.code, refused.exit()), ("WRONG_EVENT", 1));
    run.registry.skip(ID, "2").await.expect("a halt to pass over");
    assert_eq!(critical("test_1 skips event 2"), 1, "{:?}", log.lines());
    run.until_cursor(3).await;
    assert_eq!(subscription.runs_of(2), 3);
}

fn two_keys() -> Vec<Fake> {
    vec![Fake { position: 1, subject: "a" }, Fake { position: 2, subject: "b" }]
}

// blueprint-test: S3-registry.status-names-the-oldest-stuck-event
#[tokio::test]
async fn status_names_the_oldest_stuck_event() {
    pauses::record();
    let subscription = Scripted::new(two_keys(), &[(1, &[Does::Outage]), (2, &[Does::Outage])]);
    let run = Run::of(&subscription).await;
    let shows = |id: &'static str| { let run = &run; async move { run.status().await["event"]["id"] == id } };
    eventually("both fail", || async { subscription.runs_of(1) > 3 && subscription.runs_of(2) > 3 && shows("1").await }).await;
    subscription.fixed(2);
    eventually("2 passes", || async { subscription.runs.lock().expect("runs").contains(&-2) }).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(shows("1").await);
    subscription.fixed(1);
    run.until("running").await;
    run.until_cursor(2).await;
}

// blueprint-test: S3-registry.status-names-the-oldest-stuck-event
#[tokio::test]
async fn first_of_two_halts_stays() {
    pauses::record();
    let subscription = Scripted::new(two_keys(), &[(1, &[Does::FailsAfter(1_500)]), (2, &[Does::Fails])]);
    let run = Run::with(&subscription, doc! { "failures": { "1": 2_i64 } }).await;
    run.halted_at("2", None).await;
    assert_eq!(subscription.runs_of(1), 1);
    tokio::time::sleep(Duration::from_secs(2)).await;
    run.halted_at("2", None).await;
    assert_eq!(subscription.runs_of(1), 1);
}

// blueprint-test: R11-2.skip-loses-no-older-event
#[tokio::test]
async fn skip_loses_no_older_event() {
    let subscription = Scripted::new(own_keys(), &[(1, &[Does::Outage]), (2, &[Does::Fails])]);
    let run = Run::of(&subscription).await;
    run.until("halted").await;
    let tried = subscription.runs_of(1);
    tokio::time::sleep(Duration::from_millis(3_700)).await;
    assert_eq!(subscription.runs_of(1), tried, "tried again behind the halt");
    run.registry.skip(ID, "2").await.expect("a halt to pass over");
    let row = run.row().await;
    assert_eq!((row.get("position"), row.get_array("skipped")), (Some(&Bson::Null), Ok(&vec![Bson::from("2")])));
    subscription.fixed(1);
    run.until_cursor(3).await;
    assert!(subscription.ended(1) && subscription.ended(3));
    assert_eq!(subscription.runs_of(2), 3);
    let row = run.row().await;
    assert!(row.get_array("skipped").is_ok_and(Vec::is_empty), "{row}");
    run.until("running").await;
}

// blueprint-test: R11-2.skipped-event-survives-a-restart
#[tokio::test]
async fn skipped_event_survives_a_restart() {
    pauses::record();
    let subscription = Scripted::new(own_keys(), &[]);
    subscription.plan.lock().expect("a plan").keys.insert(2, vec![Does::Fails]);
    let run = Run::with(&subscription, doc! { "skipped": ["2"] }).await;
    run.until_cursor(3).await;
    assert_eq!(subscription.started(), [1, 3]);
    let row = run.row().await;
    assert!(row.get_array("skipped").is_ok_and(Vec::is_empty) && row.get_str("state") == Ok("running"), "{row}");
}

// blueprint-test: R11-2.halt-behind-the-cursor-of-another-worker
#[tokio::test]
async fn halt_behind_the_cursor_of_another_worker() {
    let log = recorded();
    pauses::each_lasts(Duration::from_millis(400));
    let subscription = Scripted::new(own_keys(), &[(1, &[Does::Fails])]);
    let run = Run::of(&subscription).await;
    eventually("event 1 fails", || async { subscription.runs_of(1) == 1 }).await;
    run.app.state.db.collection::<Document>("subscriptions").update_one(doc! { "_id": ID }, doc! { "$set": { "position": 1_i64 } }).await.expect("the other worker");
    run.until_cursor(3).await;
    assert_eq!((subscription.runs_of(1), subscription.ended(2) && subscription.ended(3)), (3, true));
    let row = run.row().await;
    assert!(row.get_str("state") == Ok("running") && row.get_document("failures").map_or(true, Document::is_empty), "{row}");
    let told: Vec<String> = log.lines().into_iter().filter(|l| l.contains(" WARN ") && l.contains("the stored cursor is past it")).collect();
    assert_eq!(told.len(), 1, "{:?}", log.lines());
}

// blueprint-test: R11-2.halt-without-a-record-is-not-lost
#[tokio::test]
async fn halt_without_a_record_is_not_lost() {
    pauses::each_lasts(Duration::from_millis(400));
    let subscription = Scripted::new(feed3(), &[(2, &[Does::Fails])]);
    let run = Run::of(&subscription).await;
    eventually("event 2 fails", || async { subscription.runs_of(2) == 1 }).await;
    run.app.state.db.collection::<Document>("subscriptions").delete_one(doc! { "_id": ID }).await.expect("no document");
    eventually("the feed ends", || async { run.task.is_finished() }).await;
    assert_eq!(subscription.started(), [1, 2, 2, 2]);
}

// blueprint-test: R11-15.one-blocked-key-does-not-stop-the-feed
#[tokio::test]
async fn one_blocked_key_does_not_stop_the_feed() {
    let others = (41..=70).map(|position| Fake { position, subject: &*format!("k{position}").leak() });
    let events = (1..=40).map(|position| Fake { position, subject: "blocked" }).chain(others).collect();
    let (held, short) = ([Does::Held], [Does::Takes(50)]);
    let plan: Vec<(i64, &[Does])> = (1..=70).map(|position| (position, if position <= 40 { &held[..] } else { &short[..] })).collect();
    let subscription = Scripted::new(events, &plan);
    let run = Run::of(&subscription).await;
    eventually("the 30 others", || async { (41..=70).all(|position| subscription.ended(position)) }).await;
    assert_eq!(subscription.started().iter().filter(|p| **p <= 40).collect::<Vec<_>>(), [&1]);
    subscription.release();
    run.until_cursor(70).await;
    let runs = subscription.runs.lock().expect("runs").clone();
    let blocked: Vec<i64> = runs.iter().copied().filter(|p| (1..=40).contains(p)).collect();
    assert_eq!(blocked, (1..=40).collect::<Vec<_>>());
    let most = runs.iter().scan(0, |now, p| { *now += if *p > 0 { 1 } else { -1 }; Some(*now) }).max();
    assert!(most <= Some(16), "{most:?} at once");
}

// blueprint-test: S3-registry.one-outage-writes-one-status
#[tokio::test]
async fn one_outage_writes_one_status() {
    pauses::record();
    let mut does = vec![Does::Outage; 10];
    does.push(Does::Passes);
    let subscription = Scripted::new(feed3(), &[(2, &does), (4, &does)]);
    let run = Run::of(&subscription).await;
    run.until_cursor(3).await;
    let states = |writes: Vec<Document>| -> Vec<String> {
        let sets = writes.iter().filter_map(|c| c.get_array("updates").ok()?[0].as_document()?.get_document("u").ok()?.get_document("$set").ok());
        sets.filter_map(|set| set.get_str("state").ok().map(str::to_owned)).collect()
    };
    assert_eq!(states(run.store.taken("update")), ["retrying", "running"]);
    subscription.store(4, "a");
    run.until_cursor(4).await;
    assert_eq!(states(run.store.taken("update")), ["retrying", "running"]);
}

// blueprint-test: S3-registry.first-pass-clears-an-older-count
#[tokio::test]
async fn first_pass_clears_an_older_count() {
    pauses::record();
    let subscription = Scripted::new(feed3(), &[(2, &[Does::Passes, Does::Fails, Does::Outage])]);
    let mut run = Run::with(&subscription, doc! { "position": 1_i64, "failures": { "2": 2_i64 } }).await;
    run.until_cursor(3).await;
    assert!(run.row().await.get_document("failures").expect("the counts").is_empty());
    run.task.abort();
    let rows = run.app.state.db.collection::<Document>("subscriptions");
    rows.update_one(doc! { "_id": ID }, doc! { "$set": { "position": 1_i64 } }).await.expect("a moved cursor");
    run.again(&subscription);
    eventually("event 2 is away", || async { subscription.runs_of(2) > 3 }).await;
    let row = run.row().await;
    assert_eq!((row.get_str("state"), row.get_document("failures").expect("the counts")), (Ok("retrying"), &doc! { "2": 1_i64 }));
}

// blueprint-test: S3-registry.retry-clears-every-count
#[tokio::test]
async fn retry_clears_every_count() {
    pauses::record();
    let events = ["a", "b", "c"].into_iter().enumerate().map(|(n, subject)| Fake { position: n as i64 + 1, subject }).collect();
    let subscription = Scripted::new(events, &[(2, &[Does::Fails, Does::Outage]), (3, &[Does::Fails, Does::Outage])]);
    let halt = doc! { "state": "halted", "event_id": "1", "event_type": "test.row.a", "error": "boom", "attempts": 3_i64, "failures": { "1": 3_i64, "2": 2_i64, "3": 2_i64 } };
    let run = Run::with(&subscription, halt).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(subscription.started(), Vec::<i64>::new());
    run.registry.retry(ID).await.expect("a halt to lift");
    eventually("both are away", || async { subscription.runs_of(2) > 3 && subscription.runs_of(3) > 3 }).await;
    let row = run.row().await;
    assert_eq!((row.get_str("state"), row.get_document("failures").expect("the counts").len()), (Ok("retrying"), 2));
    assert!(row.get_document("failures").expect("the counts").values().all(|count| count == &Bson::Int64(1)), "{row}");
}

// blueprint-test: S3-registry.retrying-left-by-a-stopped-worker-ends
#[tokio::test]
async fn retrying_left_by_a_stopped_worker_ends() {
    let subscription = Scripted::new(feed3(), &[]);
    let left = doc! { "position": 3_i64, "state": "retrying", "event_id": "3", "event_type": "read-after", "error": "away" };
    let run = Run::with(&subscription, left).await;
    run.until("running").await;
    assert_eq!(subscription.started(), Vec::<i64>::new());
}

// blueprint-test: R5-3.subscription-count-survives-a-status-outage
#[tokio::test]
async fn subscription_count_survives_a_status_outage() {
    pauses::record();
    let subscription = Scripted::new(Vec::new(), &[(1, &[Does::Fails])]);
    let run = Run::of(&subscription).await;
    // Two losses: the driver itself repeats a write once.
    run.store.lose(&["update"], 2).await;
    subscription.store(1, "a");
    run.halted_at("1", None).await;
    assert_eq!(subscription.runs_of(1), 3);
    assert!(pauses::taken().len() > 2, "the lost write was not repeated by the rule: {:?}", pauses::taken());
}

// blueprint-test: S3-cursor.saved-while-running-and-again-after-a-failure
#[tokio::test]
async fn saved_while_running_and_again_after_a_failure() {
    let subscription = Scripted::new(feed3(), &[]);
    let run = Run::of(&subscription).await;
    run.until_cursor(3).await;
    // Two losses: the driver itself repeats a write once.
    run.store.lose(&["update"], 2).await;
    for position in 4..=6 {
        subscription.store(position, "a");
    }
    run.until_cursor(6).await;
    assert_eq!(subscription.started(), [1, 2, 3, 4, 5, 6]);
}

// blueprint-test: S3-cursor.save-never-moves-back
#[tokio::test]
async fn save_never_moves_back() {
    let run = Run::with(&Scripted::new(Vec::new(), &[]), doc! { "position": 9_i64 }).await;
    let db = &run.app.state.db;
    crate::cursor::save(db, ID, 7, None, &[]).await.expect("a save");
    assert_eq!(run.cursor().await, Some(9));
}

// blueprint-test: S4.cursor-is-saved-in-bursts
#[tokio::test]
async fn cursor_is_saved_in_bursts() {
    let subscription = Scripted::new((1..=200).map(|position| Fake { position, subject: "a" }).collect(), &[]);
    let run = Run::of(&subscription).await;
    run.until_cursor(200).await;
    assert!(run.store.taken("update").len() < 50);
}

// blueprint-test: S4.in-flight-and-window-are-bounded
#[tokio::test]
async fn in_flight_and_window_are_bounded() {
    let names: Vec<&'static str> = (0..1201).map(|n| &*format!("k{n}").leak()).collect();
    let events = |count: usize| names[..count].iter().enumerate().map(|(n, subject)| Fake { position: n as i64 + 1, subject }).collect();
    let waits = [Does::Takes(600_000)];
    let plan: Vec<(i64, &[Does])> = (1..=40).map(|position| (position, &waits[..])).collect();
    let many = Scripted::new(events(40), &plan);
    let _run = Run::of(&many).await;
    eventually("16 handlers", || async { many.started().len() == 16 }).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(many.started().len(), 16);

    let behind = Scripted::new(events(1201), &[(1, &[Does::Takes(3_000)])]);
    let run = Run::of(&behind).await;
    eventually("the window is full", || async { behind.started().len() >= 1024 }).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!((behind.started().len(), run.cursor().await), (1025, None));
    run.until_cursor(1201).await;
    assert_eq!(behind.started().len(), 1201);
}

/// The clock of the app jumps ahead; what is under way on the network goes on.
async fn passes(time: Duration) {
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
}

fn own_keys() -> Vec<Fake> {
    ["a", "b", "c"].into_iter().enumerate().map(|(n, subject)| Fake { position: n as i64 + 1, subject }).collect()
}

// blueprint-test: R8-15.event-without-an-answer-shows-as-retrying
#[tokio::test]
async fn event_without_an_answer_shows_as_retrying() {
    let subscription = Scripted::new(own_keys(), &[(2, &[Does::Takes(50_000)])]);
    let run = Run::of(&subscription).await;
    eventually("event 3 ends", || async { subscription.runs.lock().expect("runs").contains(&-3) }).await;
    let began = chrono::Utc::now();
    assert_eq!(run.status().await["state"], "running");
    passes(crate::subscription::STANDSTILL).await;
    let status = run.until("retrying").await;
    assert_eq!((&status["event"]["id"], &status["error"], &status["attempts"]), (&json!("2"), &json!("no progress for 30 s"), &json!(0)));
    let since: chrono::DateTime<chrono::Utc> = status["since"].as_str().expect("a time").parse().expect("a time");
    assert!((since - began).num_milliseconds().abs() < 2000, "{since} {began}");
    assert_eq!(run.row().await.get("failures"), None);
    let rows = run.registry.all().await.expect("the status");
    assert_eq!(crate::registry::degraded(&rows, since + chrono::TimeDelta::seconds(299)).len(), 0);
    assert_eq!(crate::registry::degraded(&rows, since + chrono::TimeDelta::seconds(301))[0]["id"], ID);
    passes(Duration::from_secs(20)).await;
    run.until("running").await;
    run.until_cursor(3).await;
    assert_eq!(subscription.started().len(), 3);
}

// blueprint-test: R8-15.standstill-ends-in-the-real-failure
#[tokio::test]
async fn standstill_ends_in_the_real_failure() {
    pauses::record();
    for (fails, state, attempts, error, runs) in [(true, "halted", 3, "boom", 3), (false, "retrying", 0, "away", 2)] {
        let late = if fails { Does::FailsAfter(40_000) } else { Does::AwayAfter(40_000) };
        let subscription = Scripted::new(own_keys(), &[(2, &[late])]);
        let run = Run::of(&subscription).await;
        for n in 1..=runs {
            eventually("event 2 runs", || async { subscription.runs_of(2) == n }).await;
            passes(crate::subscription::STANDSTILL).await;
            if n == 1 {
                assert_eq!(run.until("retrying").await["error"], "no progress for 30 s");
            }
            passes(Duration::from_secs(11)).await;
        }
        eventually("the real failure shows", || async { run.status().await["error"] == error }).await;
        let status = run.until(state).await;
        assert_eq!((&status["attempts"], &status["event"]["id"]), (&json!(attempts), &json!("2")), "{status}");
        if fails {
            assert_eq!(subscription.runs_of(2), 3);
        }
        run.task.abort();
    }
}

// blueprint-test: R5-2.mongo-bounds-are-set
#[tokio::test]
async fn mongo_bounds_are_set() {
    let options = crate::app::bounded(mongodb::options::ClientOptions::parse("mongodb://127.0.0.1").await.expect("options"));
    assert_eq!(options.max_pool_size, Some(100));
    assert_eq!(options.server_selection_timeout, Some(Duration::from_secs(5)));
    assert_eq!(options.max_idle_time, Some(Duration::from_secs(30)));
    assert_eq!(options.connect_timeout, Some(Duration::from_secs(10)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_read_store_ends_the_call() {
    let app = App::starting().await;
    let (proxy, url) = crate::kit::Proxy::before(&app.settings.mongo_url).await;
    let mut settings = app.settings.clone();
    settings.mongo_url = url;
    let db = crate::app::read_store(&settings).await.expect("a client");
    crate::cursor::save(&db, "silent", 1, None, &[]).await.expect("an open connection");
    proxy.hold();
    let (kind, took) = crate::kit::judged(async { Ok(crate::cursor::save(&db, "silent", 2, None, &[]).await?) }).await;
    proxy.open();
    assert!(kind == "transient" && (9.9..=12.0).contains(&took.as_secs_f64()), "{kind} after {took:?}");
}
