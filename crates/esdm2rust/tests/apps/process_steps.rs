use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use mongodb::bson::{Bson, doc};
use serde_json::{Value, json};

use crate::failure::{Failure, pauses};
use crate::kit::aside;
use crate::process::{Guard, commit_step};
use crate::stage::{Acts, Does, NAME, Stage, base, base_without, charge, charge_as, due, halt, has, held, of, opened, outbox_ids, overdue, renewed, returned, step};

const DEADLINE: &str = "2099-02-01T00:00:00.000Z";

fn event_guard(position: i64) -> Guard {
    Guard::Event { position }
}

/// The firing of `remind`, computed from the record as it is stored now.
async fn firing(stage: &Stage, arming: &str) -> (crate::process::Step, Guard) {
    let instance = stage.instance().await.expect("an instance");
    let step = crate::process::on_timer(&stage.acts, &instance, "remind", arming).expect("a step").expect("a firing");
    (step, Guard::Timer { position: instance.position, timer: "remind".to_owned(), arming_id: arming.to_owned() })
}

fn counted(record: &Value) -> bool {
    has(record, "stepFailures") || has(record, "failingStep")
}

// blueprint-test: R3-2.failed-first-event-zero-is-applied-on-retry
#[tokio::test]
async fn failed_first_event_zero_is_applied_on_retry() {
    pauses::record();
    let stage = Stage::new().await;
    stage.acts.steps.set([Does::boom()], Does::Works);
    stage.feed(opened(0)).await.expect("the event is handled");
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["state"]["deadline"], stage.acts.stepped()), (&json!(0), &json!(DEADLINE), 2));
    assert!(!counted(&record), "{record}");
}

// blueprint-test: R3-2.halted-first-event-zero-keeps-no-position
#[tokio::test]
async fn halted_first_event_zero_keeps_no_position() {
    pauses::record();
    let stage = Stage::new().await;
    stage.acts.steps.set([Does::boom(), Does::boom(), Does::boom()], Does::Works);
    stage.feed(opened(0)).await.expect("the event is handled");
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["halted"]["attempts"]), (&json!(-1), &json!(3)));
    stage.retry().await;
    stage.quiet().await;
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["state"]["deadline"], &record["halted"]), (&json!(0), &json!(DEADLINE), &Value::Null));
    assert!(!has(&record, "parked") && stage.parked().await.is_empty(), "{record}");
}

// blueprint-test: R3-2.missing-position-reads-as-minus-one
#[tokio::test]
async fn missing_position_reads_as_minus_one() {
    let stage = Stage::new().await;
    stage.put(&base_without(&["position"], json!({}))).await;
    stage.feed(renewed(0)).await.expect("the event is handled");
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["timers"]["remind"]["due"]), (&json!(0), &json!("2099-01-01T00:00:00.000Z")));
}

// blueprint-test: R3-12.another-step-starts-at-one
#[tokio::test]
async fn another_step_starts_at_one() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "stepFailures": 2, "failingStep": "timer:remind:a1" }))).await;
    stage.acts.steps.set([Does::boom(), Does::boom()], Does::Works);
    stage.feed(renewed(7)).await.expect("the event is handled");
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["halted"], stage.acts.stepped()), (&json!(7), &Value::Null, 3));
    assert!(!counted(&record), "{record}");
}

// blueprint-test: R6-1.stale-step-keeps-queued-command
#[tokio::test]
async fn stale_step_keeps_queued_command() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "position": 10 }))).await;
    let read = stage.instance().await;
    let (first, second) = (step(&stage.acts, read.as_ref(), &overdue(11)), step(&stage.acts, read.as_ref(), &renewed(12)));
    assert!(commit_step(&stage.rows(), &first, &event_guard(11)).await.expect("a commit"));
    assert!(commit_step(&stage.rows(), &second, &event_guard(12)).await.expect("a commit"));
    let record = stage.read().await;
    assert_eq!((&record["position"], outbox_ids(&record)), (&json!(12), vec!["loan-watch:l1:11:0"]));
}

// blueprint-test: R6-1.stale-step-resends-nothing
#[tokio::test]
async fn stale_step_resends_nothing() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    let stale = step(&stage.acts, stage.instance().await.as_ref(), &renewed(13));
    stage.tick().await;
    assert_eq!(stage.acts.ids(), ["loan-watch:l1:1:0"]);
    assert!(commit_step(&stage.rows(), &stale, &event_guard(13)).await.expect("a commit"));
    let record = stage.read().await;
    assert_eq!((&record["position"], outbox_ids(&record).len()), (&json!(13), 0));
}

// blueprint-test: R6-1.applied-step-is-refused
#[tokio::test]
async fn applied_step_is_refused() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "position": 10 }))).await;
    let stale = step(&stage.acts, stage.instance().await.as_ref(), &overdue(12));
    for position in [12, 13] {
        stage.put(&base(json!({ "position": position }))).await;
        let before = stage.read().await;
        assert!(!commit_step(&stage.rows(), &stale, &event_guard(12)).await.expect("a miss"));
        assert_eq!(stage.read().await, before);
    }
}

// blueprint-test: R6-1.stale-timer-step-fires-nothing
#[tokio::test]
async fn stale_timer_step_fires_nothing() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "position": 10, "timers": { "remind": due() } }))).await;
    let (stale, guard) = firing(&stage, "a1").await;
    stage.feed(held(11)).await.expect("the event is handled");
    assert!(!commit_step(&stage.rows(), &stale, &guard).await.expect("a miss"));
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["state"]["heldFor"], &record["timers"]["remind"]["armingId"]), (&json!(11), &json!("r2"), &json!("a1")));
    assert_eq!(outbox_ids(&record).len(), 0);
}

// blueprint-test: R6-1.steps-are-guarded-on-the-real-store
#[tokio::test]
async fn steps_are_guarded_on_the_real_store() {
    let stage = Stage::new().await;
    stage.put(&base(json!({}))).await;
    let from_base = step(&stage.acts, stage.instance().await.as_ref(), &renewed(2));
    stage.rows().update_one(doc! { "_id": "l1" }, doc! { "$push": { "outbox": mongodb::bson::to_bson(&charge()).expect("bson") } }).await.expect("another writer");
    assert!(commit_step(&stage.rows(), &from_base, &event_guard(2)).await.expect("a commit"));
    assert_eq!(outbox_ids(&stage.read().await), ["loan-watch:l1:1:0"]);

    for moved in [json!({ "position": 5 }), json!({ "halted": halt() })] {
        stage.put(&base(moved)).await;
        let before = stage.read().await;
        assert!(!commit_step(&stage.rows(), &from_base, &event_guard(2)).await.expect("a miss"));
        assert_eq!(stage.read().await, before);
    }

    stage.put(&base(json!({ "timers": { "remind": due() } }))).await;
    let (stale, guard) = firing(&stage, "a1").await;
    stage.put(&base(json!({ "timers": { "remind": { "armingId": "a9", "due": "2020-01-01T00:00:00.000Z" } } }))).await;
    let before = stage.read().await;
    assert!(!commit_step(&stage.rows(), &stale, &guard).await.expect("a miss"));
    assert_eq!(stage.read().await, before);
}

// blueprint-test: R6-1.rival-first-step-is-kept
#[tokio::test]
async fn rival_first_step_is_kept() {
    let stage = Stage::new().await;
    let (first, second) = (step(&stage.acts, None, &opened(1)), step(&stage.acts, None, &opened(1)));
    assert!(commit_step(&stage.rows(), &first, &event_guard(1)).await.expect("a commit"));
    assert!(!commit_step(&stage.rows(), &second, &event_guard(1)).await.expect("a miss"));
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["timers"]["remind"]["armingId"]), (&json!(1), &json!(first.instance.timers["remind"].arming_id)));
    assert_eq!(stage.rows().count_documents(doc! {}).await.expect("a count"), 1);
}

// blueprint-test: R6-2a.event-on-a-halted-instance-is-parked
#[tokio::test]
async fn event_on_a_halted_instance_is_parked() {
    let stage = Stage::new().await;
    stage.put(&base(json!({}))).await;
    halts_in_the_step(&stage);
    stage.feed(renewed(2)).await.expect("the event is handled");
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["halted"], &record["parked"]), (&json!(1), &halt(), &json!(true)));
    let entry = stage.inbox().find_one(doc! {}).await.expect("the inbox").expect("an entry");
    let entry: Value = mongodb::bson::from_document(entry).expect("an entry");
    assert_eq!(entry, json!({ "_id": "l1:2", "instance": "l1", "position": 2, "event": renewed(2) }));
    stage.feed(renewed(3)).await.expect("the event is handled");
    assert_eq!(stage.parked().await, ["l1:2", "l1:3"]);
}

/// Another worker halts the instance after this one has read it and before it commits.
fn halts_in_the_step(stage: &Stage) {
    let settings = stage.app.settings.clone();
    *stage.acts.in_step.lock().expect("a hook") = Some(Box::new(move || {
        aside(&settings, |db| async move {
            let halted = doc! { "$set": { "halted": mongodb::bson::to_bson(&halt()).expect("bson") } };
            db.collection::<mongodb::bson::Document>("pm_loan_watch").update_one(doc! { "_id": "l1" }, halted).await.expect("a halt");
        });
    }));
}

// blueprint-test: R6-2a.timer-on-a-halted-instance-fires-nothing
#[tokio::test]
async fn timer_on_a_halted_instance_fires_nothing() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "timers": { "remind": due() }, "nextDue": "2020-01-01T00:00:00.000Z" }))).await;
    halts_in_the_step(&stage);
    stage.tick().await;
    let record = stage.read().await;
    assert_eq!(stage.acts.stepped(), 1);
    assert_eq!((&record["timers"]["remind"]["armingId"], &record["halted"], outbox_ids(&record).len()), (&json!("a1"), &halt(), 0));
}

// blueprint-test: R6-2b.two-workers-fire-one-arming-once
#[tokio::test]
async fn two_workers_fire_one_arming_once() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "timers": { "remind": due() } }))).await;
    let ((first, guard), (second, _)) = (firing(&stage, "a1").await, firing(&stage, "a1").await);
    assert!(commit_step(&stage.rows(), &first, &guard).await.expect("a commit"));
    assert!(!commit_step(&stage.rows(), &second, &guard).await.expect("a miss"));
    assert_eq!(outbox_ids(&stage.read().await), ["loan-watch:l1:a1:0"]);
}

// blueprint-test: R6-2c.lost-races-end-transient
#[tokio::test]
async fn lost_races_end_transient() {
    let stage = Stage::new().await;
    stage.put(&base(json!({}))).await;
    // The record of a rival holds position 2 under a unique index, so every commit of this step loses.
    stage.put(&base(json!({ "_id": "rival", "position": 2 }))).await;
    let unique = mongodb::options::IndexOptions::builder().unique(true).build();
    stage.rows().create_index(mongodb::IndexModel::builder().keys(doc! { "position": 1 }).options(unique).build()).await.expect("an index");
    stage.store.taken("update");
    let failure = stage.feed(renewed(2)).await.expect_err("lost races");
    assert!(failure.is_transient(), "{failure}");
    assert_eq!(stage.store.taken("update").len(), 16);
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["halted"]), (&json!(1), &Value::Null));
    assert!(!counted(&record), "{record}");
}

// blueprint-test: R6-2d.new-record-has-halted-and-outbox
#[tokio::test]
async fn new_record_has_halted_and_outbox() {
    let stage = Stage::new().await;
    stage.feed(opened(1)).await.expect("the event is handled");
    let record = stage.read().await;
    assert!(has(&record, "halted") && record["halted"].is_null(), "{record}");
    assert_eq!((&record["outbox"], &record["position"]), (&json!([]), &json!(1)));
}

// blueprint-test: R6-2e.legacy-halted-false-stays-as-stored
#[tokio::test]
async fn legacy_halted_false_stays_as_stored() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "halted": false }))).await;
    stage.feed(renewed(2)).await.expect("the event is handled");
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["halted"]), (&json!(2), &json!(false)));
}

// blueprint-test: R6-2e.revived-instance-keeps-unsent-commands
#[tokio::test]
async fn revived_instance_keeps_unsent_commands() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "retired": true, "retiredAt": 1, "outbox": [charge()], "failures": 2 }))).await;
    let revived = step(&stage.acts, stage.instance().await.as_ref(), &opened(2));
    assert!(commit_step(&stage.rows(), &revived, &event_guard(2)).await.expect("a commit"));
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["retired"], &record["outbox"], &record["failures"]), (&json!(2), &json!(false), &json!([charge()]), &json!(2)));
}

// blueprint-test: R6-2f.timer-fires-on-record-without-position
#[tokio::test]
async fn timer_fires_on_record_without_position() {
    let stage = Stage::new().await;
    stage.put(&base_without(&["position"], json!({ "timers": { "remind": due() } }))).await;
    let (first, guard) = firing(&stage, "a1").await;
    assert!(commit_step(&stage.rows(), &first, &guard).await.expect("a commit"));
    assert_eq!(outbox_ids(&stage.read().await), ["loan-watch:l1:a1:0"]);
    stage.tick().await;
    assert_eq!(stage.acts.ids(), ["loan-watch:l1:a1:0"]);
    assert!(!commit_step(&stage.rows(), &first, &guard).await.expect("a miss"));
}

// blueprint-test: R6-3.step-forgives-only-its-own-count
#[tokio::test]
async fn step_forgives_only_its_own_count() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "stepFailures": 2, "failingStep": "timer:remind:a1" }))).await;
    stage.feed(renewed(2)).await.expect("the event is handled");
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["stepFailures"], &record["failingStep"]), (&json!(2), &json!(2), &json!("timer:remind:a1")));
    stage.put(&base(json!({ "stepFailures": 1, "failingStep": "event:2" }))).await;
    stage.feed(renewed(2)).await.expect("the event is handled");
    let record = stage.read().await;
    assert!(record["position"] == 2 && !counted(&record), "{record}");
}

// blueprint-test: R6-3.failed-step-keeps-a-queued-command
#[tokio::test]
async fn failed_step_keeps_a_queued_command() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({}))).await;
    stage.acts.steps.set([Does::boom()], Does::Works);
    let (settings, runs, after_the_failure) = (stage.app.settings.clone(), AtomicUsize::new(0), Arc::<std::sync::Mutex<Value>>::default());
    let seen = after_the_failure.clone();
    *stage.acts.in_step.lock().expect("a hook") = Some(Box::new(move || {
        let (run, seen) = (runs.fetch_add(1, Ordering::SeqCst), seen.clone());
        aside(&settings, move |db| async move {
            let rows = db.collection::<mongodb::bson::Document>("pm_loan_watch");
            if run == 0 {
                rows.update_one(doc! { "_id": "l1" }, doc! { "$push": { "outbox": mongodb::bson::to_bson(&charge()).expect("bson") } }).await.expect("a command");
            } else {
                let record = rows.find_one(doc! { "_id": "l1" }).await.expect("a read").expect("a record");
                *seen.lock().expect("the record") = mongodb::bson::from_document(record).expect("a record");
            }
        });
    }));
    stage.acts.sends.set([], Does::away());
    stage.feed(renewed(2)).await.expect("the event is handled");
    let failed = after_the_failure.lock().expect("the record").clone();
    assert_eq!((&failed["stepFailures"], outbox_ids(&failed)), (&json!(1), vec!["loan-watch:l1:1:0"]));
    let record = stage.read().await;
    assert_eq!((&record["position"], outbox_ids(&record)), (&json!(2), vec!["loan-watch:l1:1:0"]));
    assert!(!counted(&record), "{record}");
}

// blueprint-test: R5-3.step-count-survives-a-store-outage
#[tokio::test]
async fn step_count_survives_a_store_outage() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({}))).await;
    stage.acts.steps.set([], Does::boom());
    // Two losses: the driver itself repeats a write once.
    stage.store.lose(&["update"], 2).await;
    stage.feed(renewed(2)).await.expect("the event is handled");
    let record = stage.read().await;
    assert_eq!((&record["stepFailures"], &record["halted"]["attempts"], stage.acts.stepped()), (&json!(3), &json!(3), 3));
}

// blueprint-test: R6-6.step-throw-counts-on-instance
#[tokio::test]
async fn step_throw_counts_on_instance() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({}))).await;
    stage.acts.steps.set([], Does::Panics);
    stage.feed(renewed(2)).await.expect("the handler returns normally");
    let record = stage.read().await;
    assert_eq!((&record["stepFailures"], &record["failingStep"], &record["position"]), (&json!(3), &json!("event:2"), &json!(1)));
    assert_eq!((&record["halted"]["attempts"], &record["halted"]["event"]["id"]), (&json!(3), &json!("2")));
    assert!(record["halted"]["error"].as_str().expect("an error").contains("boom"), "{record}");
    assert_eq!(stage.parked().await, ["l1:2"]);
}

// blueprint-test: R6-6.stop-in-a-step-is-not-counted
#[tokio::test]
async fn stop_in_a_step_is_not_counted() {
    pauses::record();
    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let stop = Failure::from(task.await.expect_err("a stop"));
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.acts.steps.set([Does::Fails(stop.clone())], Does::Works);
    let failure = stage.feed(renewed(2)).await.expect_err("the stop passes to the lane");
    assert!(failure.is_transient());
    let untouched = |record: &Value| !counted(record) && !has(record, "failures") && record["halted"].is_null();
    assert!(untouched(&stage.read().await));
    stage.acts.sends.set([Does::Fails(stop)], Does::Works);
    stage.tick().await;
    assert!(untouched(&stage.read().await) && outbox_ids(&stage.read().await).len() == 1);
    stage.quiet().await;
    assert_eq!((stage.acts.ids().len(), outbox_ids(&stage.read().await).len()), (2, 0));
}

// blueprint-test: R6-6.unreadable-error-has-the-fixed-text
#[tokio::test]
async fn unreadable_error_has_the_fixed_text() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({}))).await;
    stage.acts.steps.set([], Does::Unreadable);
    stage.feed(renewed(2)).await.expect("the event is handled");
    stage.put(&base(json!({ "_id": "l2", "outbox": [charge()] }))).await;
    stage.acts.sends.set([], Does::Unreadable);
    stage.quiet().await;
    for instance in ["l1", "l2"] {
        let record = stage.record(instance).await;
        assert_eq!((&record["halted"]["attempts"], &record["halted"]["error"]), (&json!(3), &json!("unreadable error")), "{instance}");
    }
}

/// The read store refuses this document; everything else it takes.
async fn refuses(stage: &Stage, rule: mongodb::bson::Document) {
    let names = stage.app.state.db.list_collection_names().await.expect("the names");
    if !names.iter().any(|name| name == "pm_loan_watch") {
        stage.app.state.db.create_collection("pm_loan_watch").await.expect("a collection");
    }
    stage.app.state.db.run_command(doc! { "collMod": "pm_loan_watch", "validator": rule }).await.expect("a validator");
}

// blueprint-test: R6-6.refused-commit-counts-on-instance
#[tokio::test]
async fn refused_commit_counts_on_instance() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({}))).await;
    refuses(&stage, doc! { "position": { "$ne": 2_i64 } }).await;
    stage.feed(renewed(2)).await.expect("the handling ends normally");
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["stepFailures"], &record["failingStep"]), (&json!(1), &json!(3), &json!("event:2")));
    assert_eq!((&record["halted"]["attempts"], &record["halted"]["event"]["id"], stage.parked().await), (&json!(3), &json!("2"), vec!["l1:2".to_owned()]));

    refuses(&stage, doc! { "$or": [{ "_id": { "$ne": "t1" } }, { "timers.remind": { "$exists": true } }] }).await;
    for id in ["t1", "t2"] {
        stage.put(&base(json!({ "_id": id, "state": { "id": id }, "timers": { "remind": due() }, "nextDue": "2020-01-01T00:00:00.000Z" }))).await;
    }
    for _ in 0..4 {
        stage.tick().await;
    }
    let refused = stage.record("t1").await;
    assert_eq!((&refused["halted"]["attempts"], &refused["halted"]["event"]["type"]), (&json!(3), &json!("timer:remind")));
    assert_eq!(refused["timers"]["remind"]["armingId"], "a1");
    assert_eq!(stage.acts.ids(), ["loan-watch:t2:a1:0"]);
}

// blueprint-test: R6-6.refused-count-goes-to-the-subscription
#[tokio::test]
async fn refused_count_goes_to_the_subscription() {
    pauses::record();
    let stage = Stage::new().await;
    refuses(&stage, doc! { "_id": { "$ne": "l1" } }).await;
    let failure = stage.feed(opened(1)).await.expect_err("the failure leaves the instance");
    assert!(!failure.is_transient(), "{failure}");
    assert_eq!(stage.read().await, Value::Null);
}

// blueprint-test: R6-6.unreadable-record-holds-up-nobody
#[tokio::test]
async fn unreadable_record_holds_up_nobody() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base_without(&["nextDue"], json!({ "_id": "bad", "timers": { "remind": null } }))).await;
    stage.put(&base(json!({ "_id": "owes", "outbox": [charge()] }))).await;
    stage.put(&base(json!({ "_id": "late", "state": { "id": "late" }, "timers": { "remind": due() }, "nextDue": "2020-01-01T00:00:00.000Z" }))).await;
    crate::process::prepare(&stage.app.state, NAME).await.expect("the engine starts");
    stage.quiet().await;
    let mut sent = stage.acts.ids();
    sent.sort();
    assert_eq!(sent, ["loan-watch:l1:1:0", "loan-watch:late:a1:0"]);
    let halts = stage.halts().await;
    assert_eq!((halts.len(), &halts[0]["instance"], &halts[0]["attempts"]), (1, &json!("bad"), &json!(3)));
}

// blueprint-test: P0006-4.replayed-feed-changes-nothing
#[tokio::test]
async fn replayed_feed_changes_nothing() {
    let stage = Stage::new().await;
    for event in [opened(1), overdue(2), returned(3)] {
        stage.feed(event).await.expect("the event is handled");
    }
    stage.quiet().await;
    let (before, sent) = (stage.read().await, stage.acts.ids());
    assert_eq!((&before["retired"], sent.len()), (&json!(true), 2));
    for event in [opened(1), overdue(2), returned(3)] {
        stage.feed(event).await.expect("the event is handled");
    }
    stage.quiet().await;
    assert_eq!((stage.read().await, stage.acts.ids()), (before, sent));
}

// blueprint-test: R7-16.null-date-cancels-the-arming
#[tokio::test]
async fn null_date_cancels_the_arming() {
    let log = crate::kit::recorded();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "timers": { "remind": due() }, "nextDue": "2020-01-01T00:00:00.000Z" }))).await;
    let mut event = renewed(2);
    event.data["remindAt"] = Value::Null;
    stage.feed(event).await.expect("the event is handled");
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["timers"], &record["nextDue"]), (&json!(2), &json!({}), &Value::Null));
    assert_eq!(log.lines().iter().filter(|l| l.contains("WARN") && l.contains("remind")).count(), 1, "{:?}", log.lines());
    stage.tick().await;
    assert!(stage.acts.ids().is_empty());
}

// blueprint-test: S7.tick-loads-only-due-instances
#[tokio::test]
async fn tick_loads_only_due_instances() {
    let stage = Stage::new().await;
    crate::process::prepare(&stage.app.state, NAME).await.expect("the indexes");
    let far = |n: usize| base(json!({ "_id": format!("far{n}"), "timers": { "remind": { "armingId": "f", "due": "2099-01-01T00:00:00.000Z" } }, "nextDue": "2099-01-01T00:00:00.000Z" }));
    let many: Vec<_> = (0..500).map(|n| mongodb::bson::to_document(&far(n)).expect("a document")).collect();
    stage.rows().insert_many(many).await.expect("the records");
    stage.put(&base(json!({ "timers": { "remind": due() }, "nextDue": "2020-01-01T00:00:00.000Z" }))).await;
    stage.app.state.db.run_command(doc! { "profile": 2 }).await.expect("the profiler");
    stage.tick().await;
    stage.app.state.db.run_command(doc! { "profile": 0 }).await.expect("the profiler");
    let profile = stage.app.state.db.collection::<mongodb::bson::Document>("system.profile");
    let reads: Vec<_> = futures::TryStreamExt::try_collect(profile.find(doc! { "op": "query", "ns": { "$regex": "pm_loan_watch$" } }).await.expect("the profile")).await.expect("the profile");
    let loaded = reads.iter().filter(|r| !r.get_document("command").is_ok_and(|c| c.contains_key("projection")));
    let returned: i64 = loaded.map(|r| r.get("nreturned").and_then(|n| n.as_i32().map(i64::from).or(n.as_i64())).unwrap_or_default()).sum();
    let examined: Vec<_> = reads.iter().map(|r| r.get("docsExamined").cloned().unwrap_or(Bson::Null)).collect();
    assert!(returned <= 2, "{reads:?}");
    assert!(examined.iter().filter(|n| n.as_i32().is_some_and(|n| n > 10)).count() <= 1, "{examined:?}");
    assert_eq!(stage.acts.ids(), ["loan-watch:l1:a1:0"]);
}

// blueprint-test: P1002-12.send-count-survives-a-restart
#[tokio::test]
async fn send_count_survives_a_restart() {
    pauses::record();
    let acts = Acts::new();
    let stage = Stage::with(acts.clone()).await;
    stage.put(&base(json!({ "outbox": [charge()], "failures": 2 }))).await;
    acts.sends.set([], Does::boom());
    stage.quiet().await;
    let again = Stage { engine: crate::stage::engine(&stage.app, &stage.store, &acts), ..stage };
    again.quiet().await;
    let record = again.read().await;
    assert_eq!((acts.ids().len(), &record["halted"]["attempts"], &record["halted"]["command"]["id"]), (1, &json!(3), &json!("loan-watch:l1:1:0")));
}

// blueprint-test: R7-9.waiting-instances-starve-nobody
#[tokio::test]
async fn waiting_instances_starve_nobody() {
    pauses::each_lasts(std::time::Duration::from_secs(600));
    let stage = Stage::new().await;
    let waiting = crate::process::TICK_PAGE;
    let many: Vec<_> = (0..waiting).map(|n| mongodb::bson::to_document(&base(json!({ "_id": format!("a{n:04}"), "outbox": [charge_as(&format!("w{n}"))] }))).expect("a document")).collect();
    stage.rows().insert_many(many).await.expect("the records");
    stage.acts.sends.set([], Does::away());
    stage.tick().await;
    assert_eq!(stage.acts.ids().len(), waiting);
    stage.acts.sends.set([], Does::Works);
    stage.put(&base(json!({ "_id": "z1", "outbox": [charge_as("z-last")] }))).await;
    stage.put(&base(json!({ "_id": "z2", "state": { "id": "z2" }, "timers": { "remind": due() }, "nextDue": "2020-01-01T00:00:00.000Z" }))).await;
    stage.acts.sent.lock().expect("the sends").clear();
    stage.tick().await;
    let mut sent = stage.acts.ids();
    sent.sort();
    assert_eq!(sent, ["loan-watch:z2:a1:0", "z-last"]);
    assert_eq!(stage.record("z2").await["timers"], json!({}));
}

// blueprint-test: R3-10.halted-false-is-live
#[tokio::test]
async fn halted_false_is_live() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "_id": "owes", "halted": false, "outbox": [charge()] }))).await;
    stage.put(&base(json!({ "_id": "idle", "halted": false }))).await;
    assert!(stage.halts().await.is_empty());
    stage.tick().await;
    stage.feed(of("idle", renewed(9))).await.expect("the event is handled");
    assert_eq!(stage.acts.sent.lock().expect("the sends").iter().map(|(_, c, _)| c.as_str()).collect::<Vec<_>>(), ["charge-fine"]);
    let idle = stage.record("idle").await;
    assert!(idle["position"] == 9 && !has(&idle, "parked"), "{idle}");
}
