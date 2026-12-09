use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use mongodb::bson::doc;
use serde_json::{Value, json};

use crate::error::ApiError;
use crate::failure::{Failure, pauses};
use crate::kit::{eventually, recorded};
use crate::stage::{Acts, Does, Stage, base, charge, charge_as, due, feed, has, held, meanwhile, of, outbox_ids, overdue, renewed};

const CHARGE: &str = "loan-watch:l1:1:0";
const NEXT: &str = "loan-watch:l1:1:1";

fn answers(error: ApiError) -> Does {
    Does::Fails(Failure::from(error))
}

// blueprint-test: R5-1.sent-command-is-pulled-alone
#[tokio::test]
async fn sent_command_is_pulled_alone() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "position": 10, "outbox": [charge()] }))).await;
    let (rows, sends) = (stage.rows(), Arc::new(AtomicUsize::new(0)));
    *stage.acts.in_send.lock().expect("a hook") = meanwhile(move || {
        let (rows, first) = (rows.clone(), sends.fetch_add(1, Ordering::SeqCst) == 0);
        async move {
            if first {
                let moved = doc! {
                    "$set": { "position": 25_i64, "timers.overdue": { "armingId": "a9", "due": "2099-02-01T00:00:00.000Z" } },
                    "$push": { "outbox": mongodb::bson::to_bson(&charge_as("loan-watch:l1:25:0")).expect("bson") },
                };
                rows.update_one(doc! { "_id": "l1" }, moved).await.expect("another writer");
            }
        }
    });
    stage.quiet().await;
    let record = stage.read().await;
    assert_eq!((&record["position"], &record["timers"]["overdue"]["armingId"], outbox_ids(&record).len()), (&json!(25), &json!("a9"), 0));
    assert_eq!(stage.acts.ids(), [CHARGE, "loan-watch:l1:25:0"]);
}

// blueprint-test: R5-1.sent-command-clears-only-its-count
#[tokio::test]
async fn sent_command_clears_only_its_count() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge(), charge_as(NEXT)], "failures": 2, "stepFailures": 1, "failingStep": "event:2" }))).await;
    stage.acts.sends.set([Does::Works], Does::away());
    stage.store.taken("update");
    stage.tick().await;
    let updates = stage.store.taken("update");
    assert_eq!(updates.len(), 1, "{updates:?}");
    let update = format!("{:?}", updates[0]);
    assert!(update.contains("$pull") && update.contains("$unset"), "{update}");
    let record = stage.read().await;
    assert_eq!(outbox_ids(&record), [NEXT]);
    assert!(!has(&record, "failures") && record["stepFailures"] == 1 && record["failingStep"] == "event:2", "{record}");
}

// blueprint-test: R5-3.send-count-survives-a-store-outage
#[tokio::test]
async fn send_count_survives_a_store_outage() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.acts.sends.set([], Does::boom());
    // Two losses: the driver itself repeats a write once.
    stage.store.lose(&["update"], 2).await;
    stage.quiet().await;
    let record = stage.read().await;
    assert_eq!((stage.acts.ids().len(), &record["failures"], &record["halted"]["attempts"]), (3, &json!(3), &json!(3)));
}

// blueprint-test: R6-1.step-keeps-the-send-count
#[tokio::test]
async fn step_keeps_the_send_count() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.acts.sends.set([], Does::boom());
    stage.tick().await;
    assert_eq!(stage.acts.ids().len(), 1);
    stage.feed(renewed(2)).await.expect("the event is handled");
    stage.quiet().await;
    let record = stage.read().await;
    assert_eq!((stage.acts.ids().len(), &record["failures"], &record["position"]), (3, &json!(3), &json!(2)));
    assert_eq!(record["halted"]["command"], json!({ "id": CHARGE, "type": "charge-fine" }));
}

// blueprint-test: R6-3.failed-send-keeps-a-queued-command
#[tokio::test]
async fn failed_send_keeps_a_queued_command() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    let rival = crate::stage::engine(&stage.app, &stage.store, &Acts::new());
    *stage.acts.in_send.lock().expect("a hook") = meanwhile(move || {
        let rival = rival.clone();
        async move {
            let step = crate::process::on_event(&Acts::new(), Some(&instance(&rival).await), &overdue(13)).expect("a step").expect("a step");
            assert!(crate::process::commit_step(&rows(&rival), &step, &crate::process::Guard::Event { position: 13 }).await.expect("a commit"));
        }
    });
    stage.acts.sends.set([], Does::boom());
    stage.tick().await;
    let record = stage.read().await;
    assert_eq!((outbox_ids(&record), &record["failures"], &record["position"]), (vec![CHARGE, "loan-watch:l1:13:0"], &json!(1), &json!(13)));
}

fn rows(engine: &Arc<crate::process::Engine<Acts>>) -> mongodb::Collection<mongodb::bson::Document> {
    engine.rows()
}

async fn instance(engine: &Arc<crate::process::Engine<Acts>>) -> crate::process::Instance {
    let found = rows(engine).find_one(doc! { "_id": "l1" }).await.expect("the read store").expect("a record");
    crate::process::stored(&Acts::new(), found).expect("an instance")
}

// blueprint-test: R6-6.send-throw-counts-on-instance
#[tokio::test]
async fn send_throw_counts_on_instance() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.acts.sends.set([], Does::Panics);
    stage.quiet().await;
    let record = stage.read().await;
    assert_eq!((stage.acts.ids().len(), &record["failures"], &record["halted"]["attempts"]), (3, &json!(3), &json!(3)));
    assert_eq!((&record["halted"]["command"]["id"], outbox_ids(&record)), (&json!(CHARGE), vec![CHARGE]));
    assert!(record["halted"]["error"].as_str().expect("an error").contains("boom"), "{record}");
}

// blueprint-test: P1002-2.third-failed-send-halts-the-instance
#[tokio::test]
async fn third_failed_send_halts_the_instance() {
    let log = recorded();
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge(), charge_as(NEXT)] }))).await;
    stage.acts.sends.set([Does::boom(), Does::away(), Does::boom(), Does::boom()], Does::Works);
    stage.quiet().await;
    stage.put(&base(json!({ "_id": "l2", "outbox": [charge_as("loan-watch:l2:1:0")] }))).await;
    stage.quiet().await;
    let record = stage.read().await;
    assert_eq!(stage.acts.ids(), [CHARGE, CHARGE, CHARGE, CHARGE, "loan-watch:l2:1:0"]);
    assert_eq!((&record["failures"], &record["halted"]["command"]["id"], &record["halted"]["attempts"]), (&json!(3), &json!(CHARGE), &json!(3)));
    assert_eq!(outbox_ids(&record), [CHARGE, NEXT]);
    assert_eq!(log.lines().iter().filter(|l| l.contains("critical=true")).count(), 1, "{:?}", log.lines());
}

// blueprint-test: P1002-6.wrong-command-counts
#[tokio::test]
async fn wrong_command_counts() {
    pauses::record();
    let stage = Stage::new().await;
    for error in [ApiError::invalid_id(), ApiError::invalid_input("amount")] {
        stage.put(&base(json!({ "outbox": [charge()] }))).await;
        stage.acts.sent.lock().expect("the sends").clear();
        stage.acts.sends.set([], answers(error));
        stage.quiet().await;
        let record = stage.read().await;
        assert_eq!((stage.acts.ids().len(), &record["halted"]["command"]["id"], &record["halted"]["attempts"]), (3, &json!(CHARGE), &json!(3)));
    }
}

// blueprint-test: R10-4.taken-subject-is-final-for-a-process-manager
#[tokio::test]
async fn taken_subject_is_final_for_a_process_manager() {
    pauses::record();
    let log = recorded();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.acts.sends.set([], answers(ApiError::subject_not_pristine("/fine/f1")));
    for _ in 0..3 {
        stage.quiet().await;
    }
    let record = stage.read().await;
    assert_eq!((stage.acts.ids().len(), outbox_ids(&record).len(), &record["halted"], has(&record, "failures")), (1, 0, &json!(null), false));
    let warned: Vec<_> = log.lines().into_iter().filter(|l| l.contains(" WARN ")).collect();
    assert!(warned.len() == 1 && warned[0].contains(CHARGE), "{warned:?}");
}

// blueprint-test: P1002-6.lost-race-of-a-reaction-is-retried
#[tokio::test]
async fn lost_race_of_a_process_is_retried() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    let mut turns = vec![answers(ApiError::concurrency_conflict("/fine/f1")); 5];
    turns.push(answers(ApiError::concurrent_write("charge-fine", "one-fine", 16)));
    stage.acts.sends.set(turns, Does::Works);
    stage.quiet().await;
    let record = stage.read().await;
    assert_eq!((stage.acts.ids().len(), outbox_ids(&record).len(), &record["halted"]), (7, 0, &Value::Null));
    assert!(!has(&record, "failures"), "{record}");
}

// blueprint-test: P1002-6.waiting-command-holds-back-the-next
#[tokio::test]
async fn waiting_command_holds_back_the_next() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge(), charge_as(NEXT)] }))).await;
    stage.acts.sends.set([Does::away(), Does::away()], Does::Works);
    stage.quiet().await;
    assert_eq!(stage.acts.ids(), [CHARGE, CHARGE, CHARGE, NEXT]);
}

// blueprint-test: S3-process.resend-waits-its-delay
#[tokio::test]
async fn resend_waits_its_delay() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.acts.sends.set([], answers(ApiError::concurrency_conflict("/fine/f1")));
    let mut times: Vec<Instant> = Vec::new();
    while times.len() < 5 {
        stage.tick().await;
        if stage.acts.ids().len() > times.len() {
            times.push(Instant::now());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    for (pair, at_least) in times.windows(2).zip([500, 1000, 2000, 4000]) {
        let waited = pair[1] - pair[0];
        assert!(waited >= Duration::from_millis(at_least - 25), "{waited:?} for {at_least}");
    }
    assert!(!has(&stage.read().await, "failures"));
}

// blueprint-test: S3-process.send-and-step-counts-are-apart
#[tokio::test]
async fn send_and_step_counts_are_apart() {
    pauses::record();
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()], "failures": 2 }))).await;
    stage.acts.steps.set([Does::boom(), Does::boom()], Does::Works);
    stage.acts.sends.set([Does::away()], Does::boom());
    stage.feed(renewed(2)).await.expect("the event is handled");
    let record = stage.read().await;
    assert_eq!((&record["halted"], &record["failures"], &record["position"]), (&Value::Null, &json!(2), &json!(2)));
    stage.quiet().await;
    let halted = &stage.read().await["halted"];
    assert_eq!((&halted["command"]["id"], &halted["attempts"]), (&json!(CHARGE), &json!(3)));
}

// blueprint-test: S3-process.instances-step-side-by-side
#[tokio::test]
async fn instances_step_side_by_side() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.put(&base(json!({ "_id": "l2", "state": { "id": "l2" }, "timers": { "remind": due() }, "nextDue": "2020-01-01T00:00:00.000Z" }))).await;
    let first = Arc::new(AtomicUsize::new(0));
    *stage.acts.in_send.lock().expect("a hook") = meanwhile(move || {
        let hangs = first.fetch_add(1, Ordering::SeqCst) == 0;
        async move {
            if hangs {
                std::future::pending::<()>().await;
            }
        }
    });
    stage.rows().update_one(doc! { "_id": "l2" }, doc! { "$set": { "halted": "wait" } }).await.expect("the second waits");
    stage.engine.tick().await.expect("a tick");
    eventually("the first send hangs", || async { stage.acts.ids() == [CHARGE] }).await;
    stage.rows().update_one(doc! { "_id": "l2" }, doc! { "$set": { "halted": null } }).await.expect("the second goes");
    stage.feed(of("l2", held(5))).await.expect("the event is handled");
    stage.engine.tick().await.expect("a tick");
    eventually("the timer of the second is sent", || async { stage.acts.ids().contains(&"loan-watch:l2:a1:0".to_owned()) }).await;
    let second = stage.record("l2").await;
    assert_eq!((&second["position"], &second["state"]["heldFor"], &second["timers"]), (&json!(5), &json!("r2"), &json!({})));
}

// blueprint-test: S4.eight-instances-send-at-once
#[tokio::test]
async fn eight_instances_send_at_once() {
    let stage = Stage::new().await;
    // Two managers of one worker share its slots.
    let (state, slots) = (stage.app.state.clone(), Arc::new(tokio::sync::Semaphore::new(crate::process::MAX_DISPATCHES)));
    let second_db = crate::AppState { db: stage.app.state.db.client().database(&format!("{}b", stage.app.settings.mongo_db)), ..state.clone() };
    let engines = [(state, 0), (second_db, 12)].map(|(state, from)| (crate::process::Engine::new(state.clone(), stage.acts.clone(), slots.clone()), state.db, from));
    let (at_once, most, open) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)), Arc::new(tokio::sync::Semaphore::new(0)));
    let (now, peak, door) = (at_once.clone(), most.clone(), open.clone());
    *stage.acts.in_send.lock().expect("a hook") = meanwhile(move || {
        let (now, peak, door) = (now.clone(), peak.clone(), door.clone());
        async move {
            peak.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            door.acquire().await.expect("the door").forget();
            now.fetch_sub(1, Ordering::SeqCst);
        }
    });
    for (engine, db, from) in &engines {
        let records = (*from..from + 12).map(|n| mongodb::bson::to_document(&base(json!({ "_id": format!("i{n}"), "outbox": [charge_as(&format!("c{n:02}"))] }))).expect("a document"));
        db.collection::<mongodb::bson::Document>("pm_loan_watch").insert_many(records).await.expect("the records");
        engine.tick().await.expect("a tick");
    }
    eventually("eight sends", || async { at_once.load(Ordering::SeqCst) == 8 }).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(at_once.load(Ordering::SeqCst), 8);
    open.add_permits(24);
    eventually("every send", || async { engines.iter().all(|(engine, _, _)| !engine.is_busy()) }).await;
    let mut sent = stage.acts.ids();
    sent.sort();
    assert_eq!((most.load(Ordering::SeqCst), sent), (8, (0..24).map(|n| format!("c{n:02}")).collect()));
}

// blueprint-test: P0006-6.sent-command-is-not-repeated-after-a-crash
#[tokio::test]
async fn sent_command_is_not_repeated_after_a_crash() {
    let stage = Stage::with(Acts { really: true, ..Acts::new() }).await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.quiet().await;
    let fines = || async { stage.app.events().await.into_iter().filter(|e| e.ty == "library.fine.fine-charged").collect::<Vec<_>>() };
    assert_eq!(fines().await.iter().map(|e| e.causation.clone()).collect::<Vec<_>>(), [json!(CHARGE)]);
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.quiet().await;
    let record = stage.read().await;
    assert_eq!((outbox_ids(&record).len(), fines().await.len(), stage.acts.ids().len()), (0, 1, 2));
    assert!(!has(&record, "failures") && record["halted"].is_null(), "{record}");

    let dates = json!({ "dueAt": "2099-02-01T00:00:00.000Z", "remindAt": "2099-01-29T00:00:00.000Z" });
    let loan = json!({ "copyId": "c1", "readerId": "r1", "email": "a@example.org", "title": "t", "dueAt": dates["dueAt"], "remindAt": dates["remindAt"] });
    let opened = crate::circulation::loan::run_open_loan(&stage.app.state, loan, "c", None).await.expect("a loan");
    for (id, stored) in [("loan-watch:l1:2:0", 1), ("loan-watch:l1:2:0", 1), ("loan-watch:l1:3:0", 2)] {
        let renew = json!({ "id": id, "command": "renew-loan", "type": "library.loan.renew-loan", "data": { "id": opened["id"], "dueAt": dates["dueAt"], "remindAt": dates["remindAt"] } });
        stage.put(&base(json!({ "outbox": [renew] }))).await;
        stage.quiet().await;
        let record = stage.read().await;
        let renewed = stage.app.events().await.iter().filter(|e| e.ty == "library.loan.loan-renewed").count();
        assert!(renewed == stored && outbox_ids(&record).is_empty() && !has(&record, "failures"), "{id}: {renewed} {record}");
    }
}

// blueprint-test: S3-process.ticks-do-not-overlap
#[tokio::test]
async fn ticks_do_not_overlap() {
    let stage = Stage::new().await;
    stage.put(&base(json!({ "timers": { "remind": due() }, "nextDue": "2020-01-01T00:00:00.000Z" }))).await;
    let reads = || stage.store.taken("find").iter().filter(|c| format!("{:?}", c.get("filter")).contains("$lte")).count();
    reads();
    // Every read of the tick takes three intervals.
    stage.store.delay(&["find"], 100, 750).await;
    let (engine, clock) = (stage.engine.clone(), tokio::spawn({ let engine = stage.engine.clone(); async move { engine.clock().await } }));
    tokio::time::sleep(crate::process::TICK * 10).await;
    clock.abort();
    assert!(reads() <= 2, "a tick began beside another");
    stage.store.delay(&["find"], 1, 0).await;
    eventually("the lanes are empty", || async { !engine.is_busy() }).await;
    stage.quiet().await;
    assert_eq!(stage.acts.ids(), ["loan-watch:l1:a1:0"]);
}

// blueprint-test: R8-4.far-timer-does-not-spin
#[tokio::test]
async fn far_timer_does_not_spin() {
    let stage = Stage::new().await;
    let mut reads = Vec::new();
    for far in [false, true] {
        if far {
            let due = crate::process::iso(chrono::Utc::now() + chrono::TimeDelta::days(30));
            stage.put(&base(json!({ "timers": { "remind": { "armingId": "a1", "due": due } }, "nextDue": due }))).await;
        }
        stage.store.taken("find");
        let engine = stage.engine.clone();
        let clock = tokio::spawn(async move { engine.clock().await });
        tokio::time::sleep(Duration::from_secs(3)).await;
        clock.abort();
        reads.push(stage.store.taken("find").len());
    }
    assert!(reads[1] < reads[0] * 2, "{reads:?}");
}

// blueprint-test: R8-5.failed-background-read-is-survived
#[tokio::test]
async fn failed_background_read_is_survived() {
    let log = recorded();
    for code in [None, Some(96)] {
        let stage = Stage::new().await;
        // Waits for the other tests that use the fail point, before the time counts.
        stage.store.heal().await;
        let engine = stage.engine.clone();
        let clock = tokio::spawn(async move { engine.clock().await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut event = crate::stage::opened(1);
        event.data["remindAt"] = json!(crate::process::iso(chrono::Utc::now() + chrono::TimeDelta::milliseconds(1200)));
        feed(&stage.engine, event).await.expect("the event is handled");
        let armed = Instant::now();
        match code {
            None => stage.store.lose(&["find"], 4).await,
            Some(code) => stage.store.refuse(&["find"], 2, code).await,
        }
        eventually("the timer fires", || async { !stage.acts.ids().is_empty() }).await;
        let fired = armed.elapsed();
        assert!(fired < Duration::from_secs(8) && !clock.is_finished(), "{code:?} {fired:?} {:?}", log.lines());
        assert!(log.lines().iter().any(|l| l.contains("the next timer was not read") || l.contains("the timer tick failed")), "{:?}", log.lines());
        clock.abort();
    }
}
