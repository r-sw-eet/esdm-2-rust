use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use mongodb::bson::doc;
use serde_json::{Value, json};

use crate::failure::pauses;
use crate::kit::{Proxy, Watched, check, load, value};
use crate::process::{Engine, FeedEvent, Guard, commit_step};
use crate::processes::LoanWatch;
use crate::schedule::{FaultStep, feed_event, pure_run, schedule, schedule_events};
use crate::stage::{Acts, Does, NAME, Stage, engine, feed};

/// An engine that is gone after so many writes: the next one does not reach the store, nor does anything behind it.
struct Mortal {
    engine: Arc<Engine<Acts>>,
    dead: Arc<AtomicBool>,
}

impl Mortal {
    async fn after(stage: &Stage, writes: u64) -> Self {
        let (proxy, url) = Proxy::before(&stage.app.settings.mongo_url).await;
        let (dead, count) = (Arc::<AtomicBool>::default(), AtomicU64::new(0));
        let dying = dead.clone();
        let store = Watched::at(&url, &stage.app.settings.mongo_db, move |command, _| {
            if ["update", "insert", "delete"].contains(&command) && count.fetch_add(1, Ordering::SeqCst) >= writes {
                proxy.cut();
                dying.store(true, Ordering::SeqCst);
            }
        });
        Self { engine: engine(&stage.app, &store.await, &stage.acts), dead }
    }

    async fn until_dead(&self) {
        while !self.dead.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// Gives the event until it is taken, as the feed does, and works until the instance is idle.
async fn whole_step(stage: &Stage, engine: &Arc<Engine<Acts>>, event: &FeedEvent) {
    while let Err(failure) = feed(engine, event.clone()).await {
        assert!(failure.is_transient(), "{failure}");
    }
    stage.quiet_of(engine).await;
}

async fn run(stage: &Stage, events: &Value, step: &FaultStep) {
    let event = feed_event(events, step.event, step.instance, step.at);
    let engine = &stage.engine;
    let sends = &stage.acts.sends;
    sends.set([], Does::Works);
    match step.fault {
        "again" => {
            feed(engine, event.clone()).await.expect("the event is handled");
            whole_step(stage, engine, &event).await;
        }
        "rival" => {
            let rival = crate::stage::engine(&stage.app, &stage.store, &stage.acts);
            tokio::join!(whole_step(stage, engine, &event), whole_step(stage, &rival, &event));
        }
        "kill" => {
            let mortal = Mortal::after(stage, step.after.expect("a number of writes")).await;
            let killed = tokio::select! {
                () = whole_step(stage, &mortal.engine, &event) => false,
                () = mortal.until_dead() => true,
            };
            if killed {
                whole_step(stage, engine, &event).await;
            }
        }
        "lost-send" => {
            sends.set([Does::away()], Does::Works);
            whole_step(stage, engine, &event).await;
        }
        "lost-answer" => {
            sends.set([Does::LosesTheAnswer], Does::Works);
            whole_step(stage, engine, &event).await;
        }
        "halt" => {
            sends.set([], Does::boom());
            whole_step(stage, engine, &event).await;
            let halted = stage.record(step.instance).await["halted"].clone();
            if halted.is_object() {
                assert_eq!(halted["attempts"], 3);
                whole_step(stage, engine, &event).await;
                assert_eq!(stage.record(step.instance).await["halted"], halted);
                sends.set([], Does::Works);
                let command = halted["command"]["id"].as_str().expect("a command");
                let db = &stage.app.state.db;
                match step.repair {
                    Some("retry") => crate::process::retry_instance(db, NAME, step.instance).await,
                    _ => crate::process::skip_instance(db, NAME, step.instance, command).await,
                }
                .expect("a repair");
                stage.quiet().await;
            }
        }
        _ => whole_step(stage, engine, &event).await,
    }
}

/// Every arming id by the order in which it appears, in the commands that took effect and then in the records.
fn in_order(mut run: Value) -> Value {
    let mut seen = Vec::<String>::new();
    let mut named = |id: &str| {
        let place = seen.iter().position(|s| s == id).unwrap_or_else(|| {
            seen.push(id.to_owned());
            seen.len() - 1
        });
        format!("t{place}")
    };
    for command in run["sent"].as_array_mut().expect("commands") {
        let mut parts: Vec<String> = command["id"].as_str().expect("an id").split(':').map(str::to_owned).collect();
        if parts[2].parse::<i64>().is_err() {
            parts[2] = named(&parts[2]);
        }
        command["id"] = parts.join(":").into();
    }
    for record in run["records"].as_array_mut().expect("records") {
        for timer in record["timers"].as_object_mut().expect("timers").values_mut() {
            timer["armingId"] = named(timer["armingId"].as_str().expect("an id")).into();
        }
    }
    run
}

async fn holds(events: &Value, seed: u64, expected: &Value) {
    let stage = Stage::new().await;
    let steps = schedule(seed);
    for step in &steps {
        let before = stage.record(step.instance).await["position"].as_i64().unwrap_or(-1);
        if step.fault == "older" && step.at > 1 {
            let older = &steps[(step.at / 2 - 1) as usize];
            stage.acts.sends.set([], Does::Works);
            whole_step(&stage, &stage.engine, &feed_event(events, older.event, older.instance, older.at)).await;
        }
        run(&stage, events, step).await;
        let record = stage.record(step.instance).await;
        assert!(record["position"].as_i64().unwrap_or(-1) >= before && record["halted"].is_null(), "seed {seed}, {step:?}: {record}");
    }
    let mut records = Vec::new();
    for instance in ["i1", "i2"] {
        let record = stage.record(instance).await;
        if !record.is_null() {
            records.push(record);
        }
    }
    let effects = stage.acts.effects.lock().expect("the effects").clone();
    let sent: Vec<Value> = effects.iter().map(|(id, command, data)| json!({ "id": id, "command": command, "data": data })).collect();
    let got = in_order(json!({ "records": records, "sent": sent }));
    let mut want = json!({ "records": expected["records"], "sent": expected["sent"] });
    for command in want["sent"].as_array_mut().expect("commands") {
        command.as_object_mut().expect("a command").remove("type");
    }
    let want = in_order(want);
    assert!(crate::kit::same(&got, &want), "seed {seed}: got {got}\nwant {want}");
}

// blueprint-test: P0006-5.faults-of-a-seed-change-nothing
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn faults_of_a_seed_change_nothing() {
    pauses::record();
    let suite = load("pm-schedule", &["seed"], &[]);
    let cases: Vec<_> = suite.cases.iter().filter(|c| c.input["seed"].as_u64().is_some_and(|s| s <= 20)).collect();
    assert_eq!(cases.len(), 20);
    for case in cases {
        holds(&suite.data["events"], case.input["seed"].as_u64().expect("a seed"), &case.expect["value"]).await;
    }
}

// blueprint-test: P0006-5.faults-of-many-seeds-change-nothing
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "full tier"]
async fn faults_of_many_seeds_change_nothing() {
    pauses::record();
    let events = schedule_events();
    for seed in 1..=200 {
        holds(&events, seed, &pure_run(&LoanWatch, &events, &schedule(seed))).await;
    }
}

// blueprint-test: V.pm-commit-guard
#[tokio::test]
async fn v_pm_commit_guard() {
    let suite = load("pm-commit-guard", &["stored", "guard"], &[]);
    let stage = Stage::new().await;
    let mut results = std::collections::HashMap::new();
    for case in &suite.cases {
        stage.rows().delete_many(doc! {}).await.expect("an empty store");
        if case.input["stored"].is_object() {
            stage.put(&case.input["stored"]).await;
        }
        let guard = &case.input["guard"];
        let position = guard["position"].as_i64().expect("a position");
        let text = |field: &str| guard[field].as_str().unwrap_or_default().to_owned();
        let guard = if guard["kind"] == "event" { Guard::Event { position } } else { Guard::Timer { position, timer: text("timer"), arming_id: text("armingId") } };
        let key = case.input["stored"]["_id"].as_str().unwrap_or("l1");
        let mut instance = crate::process::fresh(&LoanWatch, key);
        instance.position = position;
        instance.state["probe"] = json!("written");
        let step = crate::process::Step { instance, commands: Vec::new(), warnings: Vec::new() };
        let applied = commit_step(&stage.rows(), &step, &guard).await.expect("an answer");
        assert_eq!(stage.record(key).await["state"]["probe"] == "written", applied, "{}", case.id);
        results.insert(case.id.clone(), applied);
    }
    check("pm-commit-guard", &suite.cases, |case| value(results[&case.id]));
}

// blueprint-test: V.pm-schedule
#[test]
fn v_pm_schedule() {
    let suite = load("pm-schedule", &["seed"], &[]);
    check("pm-schedule", &suite.cases, |case| value(pure_run(&LoanWatch, &suite.data["events"], &schedule(case.input["seed"].as_u64().expect("a seed")))));
}
