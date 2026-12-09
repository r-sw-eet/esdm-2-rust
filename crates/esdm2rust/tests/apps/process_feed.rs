//! Due timers and the feed of their manager: what is stored already comes first.

use std::time::Duration;

use futures::StreamExt;
use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use crate::failure::Failure;
use crate::kit::{App, eventually, fact, recorded, store_fact};
use crate::process;
use crate::registry::Slot;
use crate::stage::{Acts, Does, NAME, PM, Stage, base, due, opened, renewed, returned};
use crate::store::Event;
use crate::subscription::Subscription;

const PAST: &str = "2020-01-01T00:00:00.000Z";
const FAR: &str = "2099-01-01T00:00:00.000Z";

fn loan(id: &str) -> Value {
    json!({ "id": id, "copyId": format!("copy-{id}"), "readerId": "r1", "email": "a@b.example", "title": "T", "remindAt": PAST, "dueAt": FAR, "status": "on-loan" })
}

async fn put(app: &App, name: &str, id: &str, data: Value) {
    store_fact(&app.state.store, &format!("/loan/{id}"), fact(&format!("library.loan.{name}"), data), Vec::new()).await.expect("stored");
}

async fn give_back(app: &App, id: &str) {
    put(app, "loan-returned", id, json!({ "id": id, "copyId": format!("copy-{id}"), "returnedOn": "2026-01-01", "status": "returned" })).await;
}

/// The commands that were sent, each with one field of its data.
fn sent(acts: &Acts, field: &str) -> Vec<(String, String)> {
    acts.sent.lock().expect("the sends").iter().map(|(_, command, data)| (command.clone(), data[field].as_str().unwrap_or_default().to_owned())).collect()
}

/// The feed of loan-watch, which takes 2.5 s with a return before the return has its place in the lane of its loan.
struct Late(process::Manager<Acts>);

impl Subscription for Late {
    type Event = Event;

    fn place(event: &Event) -> (i64, Slot) {
        process::Manager::<Acts>::place(event)
    }

    async fn feed(&self, after: Option<i64>) -> Result<crate::store::Feed, Failure> {
        let late = |event: Result<Event, Failure>| async {
            if event.as_ref().is_ok_and(|e| e.ty().ends_with("loan-returned")) {
                tokio::time::sleep(Duration::from_millis(2_500)).await;
            }
            event
        };
        Ok(self.0.feed(after).await?.then(late).boxed())
    }

    fn key(&self, event: &Event) -> Result<Option<String>, Failure> {
        self.0.key(event)
    }

    async fn handle(&self, event: &Event) -> Result<(), Failure> {
        self.0.handle(event).await
    }
}

// blueprint-test: R11-1.stored-event-comes-before-a-due-timer
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stored_event_comes_before_a_due_timer() {
    let app = App::ready().await;
    put(&app, "loan-opened", "l1", loan("l1")).await;
    put(&app, "loan-opened", "l2", loan("l2")).await;
    give_back(&app, "l1").await;
    let acts = Acts::new();
    let engine = process::Engine::new(app.state.clone(), acts.clone(), std::sync::Arc::new(tokio::sync::Semaphore::new(8)));
    let feed = crate::subscription::run(app.state.subscriptions.clone(), PM.to_owned(), engine.lanes.clone(), std::sync::Arc::new(Late(process::Manager(engine.clone()))));
    let running = tokio::spawn(async move { tokio::join!(feed, engine.clock()) });
    eventually("both commands", || async { sent(&acts, "id").len() >= 2 }).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    running.abort();
    let mut commands: Vec<(String, String)> = acts.sent.lock().expect("the sends").iter().map(|(_, command, data)| (command.clone(), data["id"].as_str().unwrap_or_default().to_owned())).collect();
    commands.sort();
    assert_eq!(commands, [("remind-borrower".to_owned(), "l2".to_owned()), ("shelve-copy".to_owned(), "copy-l1".to_owned())]);
}

// blueprint-test: R11-1.replay-fires-nothing-early
#[tokio::test(flavor = "multi_thread", worker_threads = 40)]
async fn replay_fires_nothing_early() {
    let app = App::ready().await;
    let ids: Vec<String> = (0..300).map(|n| format!("l{n}")).collect();
    for chunk in ids.chunks(50) {
        futures::future::join_all(chunk.iter().map(|id| put(&app, "loan-opened", id, loan(id)))).await;
    }
    for chunk in ids.chunks(50) {
        futures::future::join_all(chunk.iter().map(|id| give_back(&app, id))).await;
    }
    let mut acts = Acts::new();
    // Long enough for a few ticks before the last loan is back, on fewer threads than there are.
    acts.slow = Some(("library.loan.loan-returned", Duration::from_millis(100)));
    let running = tokio::spawn(process::run(app.state.clone(), acts.clone()));
    let shelved = || sent(&acts, "id").into_iter().filter(|(command, _)| command == "shelve-copy").map(|(_, copy)| copy).collect::<std::collections::HashSet<_>>().len();
    eventually("300 copies", || async { shelved() == 300 }).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    running.abort();
    let commands = sent(&acts, "id");
    assert_eq!((commands.iter().filter(|(command, _)| command != "shelve-copy").count(), commands.len()), (0, 300));
}

// blueprint-test: R11-1.repaired-instance-applies-its-inbox-first
#[tokio::test]
async fn repaired_instance_applies_its_inbox_first() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "state": { "id": "l1", "copyId": "c1" }, "timers": { "remind": due() }, "nextDue": PAST, "parked": true }))).await;
    let event = returned(2);
    let entry = json!({ "_id": "l1:2", "instance": "l1", "position": 2, "event": event });
    stage.inbox().insert_one(mongodb::bson::to_document(&entry).expect("a document")).await.expect("an entry");
    for _ in 0..4 {
        stage.tick().await;
    }
    let record = stage.read().await;
    assert_eq!(sent(&stage.acts, "id").iter().map(|(command, _)| command.as_str()).collect::<Vec<_>>(), ["shelve-copy"]);
    assert_eq!((&record["retired"], &record["timers"]), (&json!(true), &json!({})), "{record}");
}

// blueprint-test: R11-3.random-arming-id-stays-valid
#[tokio::test]
async fn random_arming_id_stays_valid() {
    let stage = Stage::new().await;
    let timer = json!({ "armingId": "6f9619ff-8b86-4d01-b42d-00cf4fc964ff", "due": PAST });
    stage.put(&base(json!({ "timers": { "remind": timer }, "nextDue": PAST }))).await;
    for _ in 0..3 {
        stage.tick().await;
    }
    assert_eq!((sent(&stage.acts, "id").len(), &stage.read().await["timers"]), (1, &json!({})));
}

// blueprint-test: R11-3.older-read-store-repeats-no-firing
#[tokio::test]
async fn older_read_store_repeats_no_firing() {
    let mut acts = Acts::new();
    acts.really = true;
    let stage = Stage::with(acts).await;
    let app = &stage.app;
    let answer = app.post("/circulation/open-loan", &json!({ "copyId": "c1", "readerId": "r1", "email": "a@b.example", "title": "T", "remindAt": PAST, "dueAt": FAR })).await;
    assert_eq!(answer.status, 200, "{}", answer.text);
    let id = answer.json()["id"].as_str().expect("an id").to_owned();
    let stored = app.events().await.pop().expect("an event");
    let event = process::FeedEvent { id: stored.id.clone(), position: stored.position(), ty: stored.ty.clone(), time: FAR.to_owned(), data: stored.data.clone() };
    let reminded = async || app.events().await.iter().filter(|e| e.ty.ends_with("borrower-reminded")).count();
    stage.feed(event.clone()).await.expect("handled");
    stage.quiet().await;
    assert_eq!(reminded().await, 1);
    stage.rows().delete_one(doc! { "_id": &id }).await.expect("an older read store");
    let answer = app.post("/circulation/renew-loan", &json!({ "id": id, "remindAt": FAR, "dueAt": FAR })).await;
    assert_eq!(answer.status, 200, "{}", answer.text);
    stage.feed(event).await.expect("handled");
    stage.quiet().await;
    assert_eq!((stage.acts.ids().len(), reminded().await), (2, 1));
}

// blueprint-test: R11-9.event-without-the-correlation-field-is-passed-over
#[tokio::test]
async fn event_without_the_correlation_field_is_passed_over() {
    let log = recorded();
    let app = App::ready().await;
    let dates = json!({ "remindAt": FAR, "dueAt": FAR });
    for id in [None, Some(Value::Null), Some(json!(""))] {
        let mut data = dates.clone();
        if let Some(id) = id {
            data["id"] = id;
        }
        app.state.store.append("/loan/x", &[crate::kit::Older(fact("library.loan.loan-renewed", data))], Vec::new(), "corr", None).await.expect("stored");
    }
    put(&app, "loan-opened", "l1", loan("l1")).await;
    let rows = app.state.db.collection::<Document>("pm_loan_watch");
    let nameless = doc! { "_id": "", "state": { "id": "" }, "position": -1_i64, "retired": false, "timers": {}, "nextDue": null, "outbox": [], "halted": null };
    rows.insert_one(&nameless).await.expect("an instance");
    let running = tokio::spawn(process::run(app.state.clone(), Acts::new()));
    let head = app.state.store.head().await.expect("a head");
    eventually("the cursor", || async { crate::cursor::load(&app.state.db, PM).await.expect("a cursor") == head }).await;
    running.abort();
    let shown = app.state.subscriptions.all().await.expect("the status").iter().map(|s| s.entry()).find(|s| s["id"] == PM).expect("the feed");
    assert_eq!((&shown["state"], &shown["attempts"]), (&json!("running"), &json!(0)), "{shown}");
    let told = log.lines().iter().filter(|l| l.contains(" WARN ") && l.contains("correlation")).count();
    assert_eq!((told, log.lines().iter().filter(|l| l.contains("retrying")).count()), (3, 0), "{:?}", log.lines());
    assert!(rows.find_one(doc! { "_id": "l1" }).await.expect("the read store").is_some());
    assert_eq!(rows.find_one(doc! { "_id": "" }).await.expect("the read store"), Some(nameless));
}

// blueprint-test: R11-13.skipped-start-is-no-start
#[tokio::test]
async fn skipped_start_is_no_start() {
    crate::failure::pauses::record();
    let stage = Stage::new().await;
    stage.acts.steps.set([], Does::boom());
    stage.feed(opened(1)).await.expect("parked");
    assert_eq!(stage.halts().await.len(), 1);
    process::skip_instance(&stage.app.state.db, NAME, "l1", "1").await.expect("a repair");
    stage.acts.steps.set([], Does::Works);
    stage.quiet().await;
    let mut late = renewed(2);
    late.data["remindAt"] = json!(PAST);
    stage.feed(late).await.expect("handled");
    stage.quiet().await;
    let record = stage.read().await;
    assert_eq!((&record["timers"], &record["outbox"], stage.acts.ids().len()), (&json!({}), &json!([]), 0), "{record}");
    stage.feed(opened(3)).await.expect("handled");
    let record = stage.read().await;
    assert!(record["timers"]["remind"].is_object() && record["position"] == 3, "{record}");
}

// blueprint-test: R11-13.null-position-is-an-older-record
#[tokio::test]
async fn null_position_is_an_older_record() {
    let stage = Stage::new().await;
    let third = json!({ "_id": "l3", "state": { "id": "l3" }, "position": -1 });
    for record in [json!({ "_id": "l1", "state": { "id": "l1" } }), json!({ "_id": "l2", "state": { "id": "l2" }, "position": null }), third.clone()] {
        stage.put(&record).await;
    }
    for id in ["l1", "l2", "l3"] {
        stage.feed(crate::stage::of(id, renewed(5))).await.expect("handled");
    }
    for id in ["l1", "l2"] {
        let record = stage.record(id).await;
        assert!(record["timers"]["remind"].is_object() && record["position"] == 5, "{record}");
    }
    assert_eq!(stage.record("l3").await, third);
}

// blueprint-test: R11-13.timer-keeps-a-missing-position
#[tokio::test]
async fn timer_keeps_a_missing_position() {
    let stage = Stage::new().await;
    let timed = json!({ "timers": { "remind": due() }, "nextDue": due()["due"] });
    for (id, position) in [("l1", None), ("l2", Some(Value::Null))] {
        let mut record = json!({ "_id": id, "state": { "id": id }, "timers": timed["timers"], "nextDue": timed["nextDue"] });
        if let Some(position) = &position {
            record["position"] = position.clone();
        }
        stage.put(&record).await;
        for _ in 0..4 {
            stage.tick().await;
        }
        let fired = stage.record(id).await;
        assert_eq!((fired["timers"].get("remind"), fired.get("position")), (None, position.as_ref()), "{fired}");
        stage.feed(crate::stage::of(id, renewed(5))).await.expect("handled");
        let record = stage.record(id).await;
        assert!(record["timers"]["remind"]["due"].as_str().is_some_and(|due| due.starts_with("2099")) && record["position"] == 5, "{record}");
    }
    assert_eq!(sent(&stage.acts, "id").iter().filter(|(command, _)| command == "remind-borrower").count(), 2);
}

/// A halt that comes while its command waited for a turn.
#[tokio::test]
async fn halted_instance_sends_nothing() {
    let stage = Stage::new().await;
    let turns = std::sync::Arc::new(tokio::sync::Semaphore::new(0));
    let engine = process::Engine::new(stage.app.state.clone(), stage.acts.clone(), turns.clone());
    let record = base(json!({ "state": { "id": "l1", "copyId": "c1" } }));
    stage.put(&record).await;
    crate::stage::feed(&engine, returned(2)).await.expect("handled");
    stage.rows().update_one(doc! { "_id": "l1" }, doc! { "$set": { "halted": { "error": "x" } } }).await.expect("a halt");
    turns.add_permits(1);
    eventually("the turn is over", || async { !engine.is_busy() }).await;
    assert_eq!((stage.acts.ids().len(), stage.read().await["outbox"].as_array().map(Vec::len)), (0, Some(1)));
}

/// A stage with one due timer and a log that answers as the test says.
async fn at_the_log(reached: i64) -> Stage {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "timers": { "remind": due() }, "nextDue": due()["due"] }))).await;
    stage.app.state.subscriptions.set_reached(PM, Some(reached));
    stage
}

async fn ticks(stage: &Stage, count: usize) -> usize {
    for _ in 0..count {
        stage.tick().await;
    }
    stage.acts.ids().len()
}

// blueprint-test: R11-1.timer-fires-under-steady-traffic
#[tokio::test]
async fn timer_fires_under_steady_traffic() {
    let stage = at_the_log(0).await;
    let newest = std::sync::Arc::new(std::sync::atomic::AtomicI64::new(90));
    let log = newest.clone();
    stage.acts.newest.is(move || Ok(Some(log.load(std::sync::atomic::Ordering::SeqCst))));
    let mut sent = Vec::new();
    for _ in 0..6 {
        let now = newest.fetch_add(10, std::sync::atomic::Ordering::SeqCst) + 10;
        stage.app.state.subscriptions.set_reached(PM, Some(now - 15));
        sent.push(ticks(&stage, 1).await);
    }
    assert_eq!((sent[..2].to_vec(), sent[5], stage.acts.newest.asked()), (vec![0, 0], 1, 1));
    assert_eq!(stage.read().await["timers"], json!({}));
}

// blueprint-test: R11-1.halted-feed-fires-no-timer
#[tokio::test]
async fn halted_feed_fires_no_timer() {
    let stage = at_the_log(8).await;
    stage.put(&base(json!({ "_id": "l2", "outbox": [crate::stage::charge()] }))).await;
    stage.acts.newest.is(|| Ok(Some(9)));
    ticks(&stage, 4).await;
    let commands = || stage.acts.sent.lock().expect("the sends").iter().map(|(_, command, _)| command.clone()).collect::<Vec<_>>();
    assert_eq!(commands(), ["charge-fine"]);
    stage.app.state.subscriptions.set_reached(PM, Some(9));
    ticks(&stage, 2).await;
    assert_eq!(commands(), ["charge-fine", "remind-borrower"]);
    stage.put(&base(json!({ "timers": { "remind": due() }, "nextDue": due()["due"] }))).await;
    stage.acts.newest.is(|| Err(crate::failure::Failure::transient("away")));
    ticks(&stage, 1).await;
    assert_eq!(commands().len(), 2);
}

// blueprint-test: R11-1.restored-event-store-fires-no-timer
#[tokio::test]
async fn restored_event_store_fires_no_timer() {
    crate::failure::pauses::record();
    let stage = at_the_log(7).await;
    let registry = &stage.app.state.subscriptions;
    for newest in [Some(1), None] {
        stage.acts.newest.is(move || Ok(newest));
        assert_eq!(ticks(&stage, 4).await, 0, "{newest:?}");
    }
    stage.acts.newest.is(|| Ok(Some(7)));
    let slot = crate::registry::Slot::event("8", "t");
    registry.retrying(PM, &slot, "away", 0).await;
    assert_eq!(ticks(&stage, 4).await, 0, "retrying");
    registry.halt(PM, &slot, "x", 3).await;
    assert_eq!(ticks(&stage, 4).await, 0, "halted");
    registry.retry(PM).await.expect("a repair");
    registry.register(PM).await;
    registry.set_reached(PM, Some(7));
    assert_eq!(ticks(&stage, 4).await, 1);
}

// blueprint-test: R11-1.event-between-the-two-reads-is-no-restore
#[tokio::test]
async fn event_between_the_two_reads_is_no_restore() {
    let stage = at_the_log(7).await;
    let registry = stage.app.state.subscriptions.clone();
    stage.acts.newest.is(move || {
        registry.set_reached(PM, Some(8));
        Ok(Some(7))
    });
    assert_eq!(ticks(&stage, 2).await, 1);
}
