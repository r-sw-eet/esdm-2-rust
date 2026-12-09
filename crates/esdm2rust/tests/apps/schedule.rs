//! The schedule of the fault tests (vectors/README.md, "The fault tests"), and the pure run of a manager over triggers.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::kit::{env, text};
use crate::process::{FeedEvent, Instance, Outgoing, Process, on_event, on_timer};

const EVENTS: [&str; 10] = ["opened", "opened-due", "renewed", "renewed-due", "renewed-due", "held", "reminded", "overdue", "overdue", "returned"];
const FAULTS: [&str; 8] = ["none", "again", "older", "rival", "kill", "lost-send", "lost-answer", "halt"];

#[derive(Debug, Clone)]
pub struct FaultStep {
    pub event: &'static str,
    pub instance: &'static str,
    pub at: i64,
    pub fault: &'static str,
    pub after: Option<u64>,
    pub repair: Option<&'static str>,
}

impl FaultStep {
    pub fn json(&self) -> Value {
        let mut step = json!({ "event": self.event, "instance": self.instance, "at": self.at, "fault": self.fault });
        if let Some(after) = self.after {
            step["after"] = after.into();
        }
        if let Some(repair) = self.repair {
            step["repair"] = repair.into();
        }
        step
    }
}

pub fn schedule(seed: u64) -> Vec<FaultStep> {
    let mut x = seed;
    let mut pick = |n: u64| {
        x = x * 48271 % 2_147_483_647;
        x % n
    };
    for _ in 0..10 {
        pick(1);
    }
    (1..=16)
        .map(|at| {
            let (instance, event, fault, k) = (["i1", "i2"][pick(2) as usize], EVENTS[pick(10) as usize], FAULTS[pick(8) as usize], pick(10));
            let repair = (fault == "halt").then_some(if k % 2 == 0 { "retry" } else { "skip" });
            FaultStep { event, instance, at, fault, after: (fault == "kill").then_some(k % 5), repair }
        })
        .collect()
}

pub fn feed_event(events: &Value, name: &str, instance: &str, at: i64) -> FeedEvent {
    let mut data = events[name]["data"].clone();
    data["id"] = instance.into();
    FeedEvent { id: at.to_string(), position: at, ty: text(&events[name], "type").to_owned(), time: format!("2026-01-01T00:00:{at:02}.000Z"), data }
}

pub fn schedule_events() -> Value {
    let file = format!("{}/vectors/pm-schedule.json", env("FAMILY_DIR"));
    let mut read: Value = serde_json::from_str(&std::fs::read_to_string(&file).expect(&file)).expect(&file);
    read["data"]["events"].take()
}

/// A record as the store would hold it after steps alone.
pub fn record(instance: &Instance) -> Value {
    let mut record = serde_json::to_value(instance).expect("a record");
    record["outbox"] = json!(instance.outbox);
    record["halted"] = Value::Null;
    record
}

/// One trigger against the record before it; the commands go to the end of the outbox that is there.
pub fn advance<P: Process>(process: &P, before: Option<&Instance>, trigger: Result<&FeedEvent, (&str, &str)>) -> Option<Instance> {
    let step = match (trigger, before) {
        (Ok(event), _) => on_event(process, before, event).expect("a step")?,
        (Err(_), None) => return None,
        (Err((timer, arming)), Some(instance)) => on_timer(process, instance, timer, arming).expect("a step")?,
    };
    let owed = before.map(|i| i.outbox.clone()).unwrap_or_default();
    Some(Instance { outbox: [owed, step.commands].concat(), ..step.instance })
}

/// A schedule without its faults: after each event the due timers fire and the commands are sent.
pub fn pure_run<P: Process>(process: &P, events: &Value, steps: &[FaultStep]) -> Value {
    let mut records = BTreeMap::<&str, Instance>::new();
    let (mut sent, mut skipped) = (Vec::<Outgoing>::new(), Vec::<String>::new());
    for step in steps {
        let event = feed_event(events, step.event, step.instance, step.at);
        let mut current = advance(process, records.get(step.instance), Ok(&event)).or_else(|| records.get(step.instance).cloned());
        while let Some(instance) = current.as_mut() {
            if !instance.outbox.is_empty() {
                let command = instance.outbox.remove(0);
                if step.repair == Some("skip") { skipped.push(command.id) } else { sent.push(command) }
                continue;
            }
            let now = crate::process::iso(chrono::Utc::now());
            let due = instance.timers.iter().find(|(_, t)| t.due <= now).map(|(name, t)| (name.clone(), t.arming_id.clone()));
            let Some((name, arming)) = due else { break };
            current = advance(process, Some(instance), Err((&name, &arming)));
        }
        if let Some(instance) = current {
            records.insert(step.instance, instance);
        }
    }
    json!({
        "steps": steps.iter().map(FaultStep::json).collect::<Vec<_>>(),
        "records": records.values().map(record).collect::<Vec<_>>(), "sent": sent, "skipped": skipped,
    })
}
