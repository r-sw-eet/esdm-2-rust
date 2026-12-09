use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::kit::{Case, check, load, text, value};
use crate::process::{FeedEvent, Instance, Process, stored};
use crate::process_case::MANAGER;
use crate::schedule::{advance, feed_event, record};

fn mine(case: &&Case) -> bool {
    case.input["manager"] == MANAGER.name()
}

// blueprint-test: V.pm-step
#[test]
fn v_pm_step() {
    let suite = load("pm-step", &["manager", "record", "trigger"], &[]);
    check("pm-step", suite.cases.iter().filter(mine), |case| {
        let before = case.input["record"].as_object().map(|r| stored(&MANAGER, mongodb::bson::to_document(r).expect("a record")).expect("an instance"));
        let trigger = &case.input["trigger"];
        let event: Option<FeedEvent> = trigger["event"].as_object().map(|e| serde_json::from_value(Value::Object(e.clone())).expect("an event"));
        let trigger = event.as_ref().ok_or_else(|| (text(trigger, "timer"), text(trigger, "armingId")));
        let after = advance(&MANAGER, before.as_ref(), trigger);
        value(after.as_ref().map(record).unwrap_or_default())
    });
}

fn sequence(case: &Case, events: &Value) -> Value {
    let mut records = BTreeMap::<String, Instance>::new();
    let mut applied = Vec::new();
    for trigger in case.input["triggers"].as_array().expect("triggers") {
        let instance = text(trigger, "instance");
        let event = trigger["event"].as_str().map(|name| feed_event(&events[MANAGER.name()], name, instance, trigger["at"].as_i64().expect("a position")));
        let after = advance(&MANAGER, records.get(instance), event.as_ref().ok_or_else(|| (text(trigger, "timer"), text(trigger, "armingId"))));
        applied.push(after.is_some());
        if let Some(after) = after {
            records.insert(instance.to_owned(), after);
        }
    }
    value(json!({ "applied": applied, "records": records.values().map(record).collect::<Vec<_>>() }))
}

// blueprint-test: V.pm-sequence
#[test]
#[ignore = "full tier"]
fn v_pm_sequence() {
    let suite = load("pm-sequence", &["manager", "triggers"], &[]);
    check("pm-sequence", suite.cases.iter().filter(mine), |case| sequence(case, &suite.data["events"]));
}

// blueprint-test: V.pm-sequence-sample
#[test]
fn v_pm_sequence_sample() {
    let suite = load("pm-sequence", &["manager", "triggers"], &[]);
    let sample = suite.data["sample"].as_array().expect("a sample");
    check("pm-sequence", suite.cases.iter().filter(mine).filter(|c| sample.contains(&json!(c.id))), |case| sequence(case, &suite.data["events"]));
}
