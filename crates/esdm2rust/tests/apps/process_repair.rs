use std::time::Duration;

use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use crate::failure::pauses;
use crate::process::{halted_instances, retry_instance, skip_instance};
use crate::registry::Refused;
use crate::stage::{Does, NAME, Stage, base, charge, charge_as, due, feed, halt, halt_on, has, held, outbox_ids, overdue, renewed};

async fn skip(stage: &Stage, id: &str) -> Result<Value, Refused> {
    skip_instance(&stage.store.db, NAME, "l1", id).await
}

async fn park(stage: &Stage, events: &[crate::process::FeedEvent]) {
    for event in events {
        let entry = json!({ "_id": format!("l1:{}", event.id), "instance": "l1", "position": event.position, "event": event });
        stage.inbox().insert_one(mongodb::bson::to_document(&entry).expect("a document")).await.expect("an entry");
    }
}

// blueprint-test: R3-10.older-halt-shapes-are-halts
#[tokio::test]
async fn older_halt_shapes_are_halts() {
    let stage = Stage::new().await;
    for (halted, error) in [(json!(true), "unknown"), (json!("boom"), "boom")] {
        stage.put(&base(json!({ "outbox": [charge()], "halted": halted }))).await;
        let halts = stage.halts().await;
        assert_eq!(halts.len(), 1);
        assert_eq!((&halts[0]["command"], &halts[0]["attempts"]), (&json!({ "id": "loan-watch:l1:1:0", "type": "charge-fine" }), &json!(3)));
        assert_eq!(halts[0]["error"], error);
        stage.tick().await;
    }
    assert!(stage.acts.ids().is_empty());
}

fn halted_timer(arming: &str) -> Value {
    let timers = json!({ "remind": { "armingId": arming, "due": "2020-01-01T00:00:00.000Z" }, "overdue": { "armingId": "a2", "due": "2099-02-01T00:00:00.000Z" } });
    let halted = halt_on("event", "a1", "timer:remind");
    base(json!({ "timers": timers, "nextDue": "2020-01-01T00:00:00.000Z", "halted": halted, "stepFailures": 3, "failingStep": "timer:remind:a1" }))
}

fn lifted(record: &Value) {
    assert!(record["halted"].is_null() && !has(record, "stepFailures") && !has(record, "failingStep") && !has(record, "failures"), "{record}");
}

// blueprint-test: R3-11.skip-of-a-timer-halt-drops-the-arming
#[tokio::test]
async fn skip_of_a_timer_halt_drops_the_arming() {
    let stage = Stage::new().await;
    stage.put(&halted_timer("a1")).await;
    skip(&stage, "a1").await.expect("a skip");
    let record = stage.read().await;
    lifted(&record);
    assert_eq!(record["timers"], json!({ "overdue": { "armingId": "a2", "due": "2099-02-01T00:00:00.000Z" } }));
    assert_eq!(record["nextDue"], "2099-02-01T00:00:00.000Z");
    stage.tick().await;
    assert!(stage.acts.ids().is_empty() && outbox_ids(&stage.read().await).is_empty());
}

// blueprint-test: R3-11.skip-keeps-a-newer-arming
#[tokio::test]
async fn skip_keeps_a_newer_arming() {
    let stage = Stage::new().await;
    stage.put(&halted_timer("a9")).await;
    skip(&stage, "a1").await.expect("a skip");
    let record = stage.read().await;
    lifted(&record);
    assert_eq!(record["timers"]["remind"]["armingId"], "a9");
}

// blueprint-test: R3-11.skip-of-an-event-halt-drops-the-parked-event
#[tokio::test]
async fn skip_of_an_event_halt_drops_the_parked_event() {
    let stage = Stage::new().await;
    let halted = halt_on("event", "2", "library.loan.loan-overdue");
    stage.put(&base(json!({ "halted": halted, "stepFailures": 3, "failingStep": "event:2", "parked": true }))).await;
    park(&stage, &[overdue(2), held(3)]).await;
    skip(&stage, "2").await.expect("a skip");
    let record = stage.read().await;
    lifted(&record);
    assert_eq!((&record["parked"], stage.parked().await), (&json!(true), vec!["l1:3".to_owned()]));
    stage.quiet().await;
    let record = stage.read().await;
    assert!(record["position"] == 3 && !has(&record, "parked") && stage.parked().await.is_empty(), "{record}");
    assert!(stage.acts.ids().is_empty() && outbox_ids(&record).is_empty());
}

// blueprint-test: R3-11.timer-step-halts-naming-its-arming
#[tokio::test]
async fn timer_step_halts_naming_its_arming() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "timers": { "remind": due() }, "nextDue": "2020-01-01T00:00:00.000Z" }))).await;
    stage.acts.steps.set([], Does::boom());
    stage.quiet().await;
    let record = stage.read().await;
    assert_eq!(stage.acts.stepped(), 3);
    assert_eq!((&record["halted"]["event"], &record["halted"]["command"], &record["halted"]["attempts"]), (&json!({ "id": "a1", "type": "timer:remind" }), &Value::Null, &json!(3)));
    assert_eq!((&record["failingStep"], &record["stepFailures"]), (&json!("timer:remind:a1"), &json!(3)));
}

// blueprint-test: R6-3.park-and-repair-keep-each-other
#[tokio::test]
async fn park_and_repair_keep_each_other() {
    for repair_is_slow in [false, true] {
        let stage = Stage::new().await;
        stage.put(&base(json!({ "halted": halt() }))).await;
        let (engine, db) = (stage.engine.clone(), stage.store.db.clone());
        // The client behind both writes late, so the other one lands between its read and its write.
        stage.store.delay(&["update"], 1, 400).await;
        if repair_is_slow {
            let repair = tokio::spawn(async move { retry_instance(&db, NAME, "l1").await });
            tokio::time::sleep(Duration::from_millis(150)).await;
            feed(&engine, renewed(12)).await.expect("the event is parked");
            repair.await.expect("the repair").expect("a retry");
        } else {
            let parking = tokio::spawn(async move { feed(&engine, renewed(12)).await });
            tokio::time::sleep(Duration::from_millis(150)).await;
            retry_instance(&stage.app.state.db, NAME, "l1").await.expect("a retry");
            parking.await.expect("the lane").expect("the event is parked");
        }
        let record = stage.read().await;
        assert_eq!((&record["halted"], &record["parked"], stage.parked().await), (&Value::Null, &json!(true), vec!["l1:12".to_owned()]), "{repair_is_slow}");
        stage.quiet().await;
        assert_eq!(stage.read().await["position"], 12);
    }
}

// blueprint-test: R6-3.drain-keeps-a-late-park
#[tokio::test]
async fn drain_keeps_a_late_park() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "parked": true }))).await;
    stage.store.delay(&["update"], 1, 400).await;
    stage.engine.tick().await.expect("a tick");
    tokio::time::sleep(Duration::from_millis(150)).await;
    park(&stage, &[renewed(2)]).await;
    stage.rows().update_one(doc! { "_id": "l1" }, doc! { "$set": { "parked": true } }).await.expect("the other worker parks");
    stage.quiet().await;
    let record = stage.read().await;
    assert!(record["position"] == 2 && !has(&record, "parked") && stage.parked().await.is_empty(), "{record}");
}

// blueprint-test: R6-3.skip-keeps-a-late-park
#[tokio::test]
async fn skip_keeps_a_late_park() {
    let stage = Stage::new().await;
    let halted = halt_on("event", "2", "library.loan.loan-renewed");
    stage.put(&base(json!({ "halted": halted, "stepFailures": 3, "failingStep": "event:2", "parked": true }))).await;
    park(&stage, &[renewed(2)]).await;
    stage.store.delay(&["update"], 1, 400).await;
    let db = stage.store.db.clone();
    let skipping = tokio::spawn(async move { skip_instance(&db, NAME, "l1", "2").await });
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(stage.parked().await.is_empty(), "the skip has dropped its event");
    park(&stage, &[held(3)]).await;
    stage.rows().update_one(doc! { "_id": "l1" }, doc! { "$set": { "parked": true } }).await.expect("the worker parks");
    skipping.await.expect("the skip").expect("a skip");
    let record = stage.read().await;
    assert_eq!((&record["halted"], &record["parked"], stage.parked().await), (&Value::Null, &json!(true), vec!["l1:3".to_owned()]));
    stage.quiet().await;
    let record = stage.read().await;
    assert!(record["position"] == 3 && record["timers"] == json!({}) && !has(&record, "parked") && stage.parked().await.is_empty(), "{record}");
}

// blueprint-test: R6-3.skip-removes-only-the-named-command
#[tokio::test]
async fn skip_removes_only_the_named_command() {
    let stage = Stage::new().await;
    let halted = halt_on("command", "loan-watch:l1:1:0", "charge-fine");
    stage.put(&base(json!({ "outbox": [charge(), charge_as("loan-watch:l1:1:1")], "halted": halted, "failures": 3 }))).await;
    stage.store.delay(&["update"], 1, 400).await;
    let db = stage.store.db.clone();
    let skipping = tokio::spawn(async move { skip_instance(&db, NAME, "l1", "loan-watch:l1:1:0").await });
    tokio::time::sleep(Duration::from_millis(150)).await;
    let late = mongodb::bson::to_bson(&charge_as("loan-watch:l1:2:0")).expect("bson");
    stage.rows().update_one(doc! { "_id": "l1" }, doc! { "$push": { "outbox": late } }).await.expect("another writer");
    let answer = skipping.await.expect("the skip").expect("a skip");
    assert_eq!((&answer["skipped"], &answer["command"]["id"], &answer["inbox"]), (&json!("pm_loan_watch_1"), &json!("loan-watch:l1:1:0"), &json!(0)));
    let record = stage.read().await;
    lifted(&record);
    assert_eq!(outbox_ids(&record), ["loan-watch:l1:1:1", "loan-watch:l1:2:0"]);
}

// blueprint-test: P1002-13.skip-instance-refuses-another-id
#[tokio::test]
async fn skip_instance_refuses_another_id() {
    let stage = Stage::new().await;
    for halted in [halt_on("command", "loan-watch:l1:1:0", "charge-fine"), halt_on("event", "7", "library.loan.loan-renewed")] {
        stage.put(&base(json!({ "outbox": [charge()], "halted": halted }))).await;
        let before = stage.read().await;
        let refused = skip(&stage, "wrong").await.expect_err("another id");
        assert_eq!((refused.code, refused.exit()), ("WRONG_EVENT", 1));
        assert_eq!(stage.read().await, before);
    }
}

// blueprint-test: R6-3.no-lane-writes-the-whole-record
#[tokio::test]
async fn no_lane_writes_the_whole_record() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()], "probe": 1 }))).await;
    let probe = || async { assert_eq!(stage.read().await["probe"], 1) };
    // A counted send, a step, a sent command.
    stage.acts.sends.set([Does::boom()], Does::Works);
    stage.tick().await;
    assert_eq!(stage.read().await["failures"], 1);
    probe().await;
    stage.feed(held(2)).await.expect("an event step");
    stage.quiet().await;
    assert_eq!((stage.read().await["position"].clone(), stage.acts.ids()), (json!(2), vec!["loan-watch:l1:1:0".to_owned(); 2]));
    probe().await;
    let armed = doc! { "$set": { "timers": { "remind": { "armingId": "a1", "due": "2020-01-01T00:00:00.000Z" } }, "nextDue": "2020-01-01T00:00:00.000Z" } };
    stage.rows().update_one(doc! { "_id": "l1" }, armed).await.expect("a due timer");
    stage.quiet().await;
    assert_eq!(stage.acts.ids().last().map(String::as_str), Some("loan-watch:l1:a1:0"));
    probe().await;
    // Counted steps up to the halt; a second worker that failed too does not replace it.
    let rival = crate::stage::engine(&stage.app, &stage.store, &stage.acts);
    let failing = |text: &str| Does::Fails(crate::failure::Failure::fatal(text));
    stage.acts.steps.set([failing("first"), failing("first"), failing("first"), failing("second")], Does::Works);
    stage.feed(renewed(3)).await.expect("the instance halts");
    let halted = stage.read().await["halted"].clone();
    assert_eq!((&halted["error"], &halted["attempts"]), (&json!("first"), &json!(3)));
    probe().await;
    feed(&rival, renewed(4)).await.expect("the event is parked");
    assert_eq!(stage.read().await["halted"], halted);
    probe().await;
    stage.retry().await;
    probe().await;
}

// blueprint-test: R6-3.no-lane-writes-the-whole-record
#[tokio::test]
async fn of_two_halts_the_first_stays() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "probe": 1, "stepFailures": 2, "failingStep": "event:3" }))).await;
    let settings = stage.app.settings.clone();
    *stage.acts.in_step.lock().expect("a hook") = Some(Box::new(move || {
        crate::kit::aside(&settings, |db| async move {
            let halted = doc! { "$set": { "halted": mongodb::bson::to_bson(&halt()).expect("bson") } };
            db.collection::<Document>("pm_loan_watch").update_one(doc! { "_id": "l1" }, halted).await.expect("a halt");
        });
    }));
    stage.acts.steps.set([], Does::boom());
    stage.feed(renewed(3)).await.expect("the event is parked");
    let record = stage.read().await;
    assert_eq!((&record["halted"], &record["probe"]), (&halt(), &json!(1)));
    assert_eq!(halted_instances(&stage.app.state.db, NAME, Some(100)).await.expect("the halts")[0]["error"], "x");
}
