//! M11 `process`, its pure core (proposal 0006): what one event or one timer does to an instance,
//! with no store and no clock of its own. The engine (`process.rs`) loads, commits and sends.
#![allow(dead_code, reason = "every app carries the module; one without a process manager runs none")]

use std::future::Future;
use std::panic::AssertUnwindSafe;

use chrono::{DateTime, Months, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::AppState;
use crate::failure::{DETERMINISTIC_ATTEMPTS, Failure};

/// What fired a reaction.
pub enum Trigger<'a> {
    Event { ty: &'a str, data: &'a Value },
    Timer(&'a str),
}

/// What one reaction decided (section 2, steps 1 to 5).
pub struct Outcome {
    pub applies: bool,
    pub state: Value,
    pub cancel: Vec<&'static str>,
    /// Timers to arm with their due time; `None` is an `at` timer whose property is null.
    pub arm: Vec<(&'static str, Option<DateTime<Utc>>)>,
    /// `(command, payload)`; a null payload sends nothing.
    pub emit: Vec<(&'static str, Value)>,
}

/// One dispatch: accepted, refused for good by the domain, or failed; `transient` is a lost race or an outage.
pub enum Dispatch {
    Done,
    Rejected(String),
    Failed { why: String, transient: bool },
}

impl Dispatch {
    /// What the command's own answer means for the outbox: only a domain refusal is final.
    pub fn of(answer: Result<Value, crate::error::ApiError>) -> Self {
        match answer {
            Ok(_) => Self::Done,
            Err(error) if error.is_refusal() => Self::Rejected(error.halt_text()),
            Err(error) => Self::Failed { transient: error.is_transient(), why: error.halt_text() },
        }
    }
}

/// The generated part of one process manager.
pub trait Process: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    fn handles(&self, ty: &str) -> bool;
    fn starts(&self, ty: &str) -> bool;
    fn key(&self, data: &Value) -> Option<String>;
    fn initial(&self, key: &str) -> Value;
    /// `time` is the trigger's time: the event's recorded time or the timer's due time.
    fn react(&self, trigger: &Trigger, state: &Value, time: DateTime<Utc>) -> Result<Option<Outcome>, String>;
    fn ends(&self, state: &Value) -> bool;
    /// Sends one command; `id` is its deterministic id, which the write side records as the cause.
    fn dispatch(&self, app: &AppState, command: &str, id: &str, data: Value) -> impl Future<Output = Dispatch> + Send;
}

#[derive(Serialize, Deserialize, Clone, Default, Debug, PartialEq)]
pub struct Armed {
    pub name: String,
    pub arming: String,
    pub due: i64,
}

#[derive(Serialize, Deserialize, Clone, Default, Debug, PartialEq)]
pub struct Outgoing {
    pub id: String,
    pub command: String,
    pub data: Value,
}

/// An event or a command by id and type, as `/health` names what an instance halted on.
#[derive(Serialize, Deserialize, Clone, Default, Debug, PartialEq, Eq)]
pub struct Ref {
    pub id: String,
    #[serde(rename = "type")]
    pub ty: String,
}

/// Why and since when an instance is halted (1002 section 12): on a command it cannot send, or on
/// an event or a timer whose reaction keeps failing.
#[derive(Serialize, Deserialize, Clone, Default, Debug, PartialEq)]
#[serde(default)]
pub struct Halt {
    pub command: Option<Ref>,
    pub event: Option<Ref>,
    pub error: String,
    pub attempts: i64,
    pub since: String,
}

/// The strikes of the command at the head of the outbox.
#[derive(Serialize, Deserialize, Clone, Default, Debug, PartialEq, Eq)]
pub struct Strikes {
    pub command: String,
    pub count: i64,
}

/// One instance: state, position, armed timers, retirement, the commands still to send, and the
/// halt with its strikes, all in one record so one write commits a step. It is stored in the
/// family's instance document shape (`StoredInstance`).
#[derive(Serialize, Deserialize, Clone, Default, Debug, PartialEq)]
#[serde(from = "StoredInstance", into = "StoredInstance")]
pub struct Instance {
    #[serde(rename = "_id")]
    pub key: String,
    pub state: Value,
    pub position: i64,
    pub timers: Vec<Armed>,
    pub retired: bool,
    pub halted: bool,
    /// Failures of the step named by `failing_step` (`stepFailures` in the document).
    pub failures: usize,
    /// The step `failures` counts: `event:<id>` or `timer:<name>:<armingId>`; another step starts at one.
    pub failing_step: Option<String>,
    pub outbox: Vec<Outgoing>,
    pub halt: Option<Halt>,
    /// The halt as an earlier version wrote it: its error text only.
    pub halted_on: Option<String>,
    /// Events wait in the inbox: newer events of the instance go there too, behind them.
    pub parked: bool,
    /// Failures of the command at the head of the outbox (`failures` in the document).
    pub strikes: Option<Strikes>,
}

/// The ISO time a stored due time and `nextDue` carry, ordered as text.
pub fn iso(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms).unwrap_or_default().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

fn millis(iso: &str) -> i64 {
    DateTime::parse_from_rfc3339(iso).map_or(0, |t| t.timestamp_millis())
}

#[derive(Serialize, Deserialize, Clone, Default, Debug, PartialEq)]
pub struct StoredTimer {
    #[serde(rename = "armingId")]
    pub arming_id: String,
    pub due: String,
}

/// Timers by name; an earlier version of this generator stored a list.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(untagged)]
pub enum StoredTimers {
    ByName(std::collections::BTreeMap<String, StoredTimer>),
    Listed(Vec<Armed>),
}

impl Default for StoredTimers {
    fn default() -> Self {
        Self::ByName(std::collections::BTreeMap::new())
    }
}

/// `null` while live; the halt record, or an older shape: `true` or the error text alone.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(untagged)]
pub enum StoredHalt {
    Flag(bool),
    Text(String),
    Record(Halt),
}

#[derive(Serialize, Deserialize, Clone, Default, Debug, PartialEq)]
pub struct StoredOutgoing {
    pub id: String,
    pub command: String,
    #[serde(rename = "type", default)]
    pub ty: String,
    pub data: Value,
}

/// The position of an instance that applied no event: below every store position (EventSourcingDB numbers from 0).
pub const NO_POSITION: i64 = -1;

fn no_position() -> i64 {
    NO_POSITION
}

/// The family's instance document (1001 M11 `InstanceDoc`); a field an older release or a repair
/// left out reads as a fresh instance's.
#[derive(Serialize, Deserialize, Clone, Default, Debug, PartialEq)]
#[serde(default)]
pub struct StoredInstance {
    #[serde(rename = "_id")]
    pub key: String,
    pub state: Value,
    #[serde(default = "no_position")]
    pub position: i64,
    pub retired: bool,
    #[serde(rename = "retiredAt")]
    pub retired_at: Option<i64>,
    pub timers: StoredTimers,
    #[serde(rename = "nextDue")]
    pub next_due: Option<String>,
    pub outbox: Vec<StoredOutgoing>,
    pub halted: Option<StoredHalt>,
    /// Absent when none, like the step count, its step and the inbox flag.
    #[serde(skip_serializing_if = "is_zero")]
    pub failures: i64,
    #[serde(rename = "stepFailures", skip_serializing_if = "is_zero")]
    pub step_failures: i64,
    #[serde(rename = "failingStep", skip_serializing_if = "Option::is_none")]
    pub failing_step: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub parked: bool,
    /// Fields of this generator's earlier shape, read and never written again.
    #[serde(skip_serializing)]
    pub halt: Option<Halt>,
    #[serde(skip_serializing)]
    pub halted_on: Option<String>,
    #[serde(skip_serializing)]
    pub strikes: Option<Strikes>,
}

#[allow(clippy::trivially_copy_pass_by_ref, reason = "serde passes the field by reference")]
fn is_zero(n: &i64) -> bool {
    *n == 0
}

impl From<StoredInstance> for Instance {
    fn from(doc: StoredInstance) -> Self {
        let earlier = matches!(doc.timers, StoredTimers::Listed(_));
        let mut timers = match doc.timers {
            StoredTimers::Listed(list) => list,
            StoredTimers::ByName(named) => named.into_iter().map(|(name, t)| Armed { name, arming: t.arming_id, due: millis(&t.due) }).collect(),
        };
        timers.sort_by_key(|t| t.due);
        let outbox: Vec<Outgoing> = doc.outbox.into_iter().map(|o| Outgoing { id: o.id, command: o.command, data: o.data }).collect();
        let (halted, halt, halted_on) = match doc.halted {
            None | Some(StoredHalt::Flag(false)) => (false, None, None),
            Some(StoredHalt::Flag(true)) => (true, doc.halt, doc.halted_on),
            Some(StoredHalt::Text(text)) => (true, None, Some(text)),
            Some(StoredHalt::Record(record)) => (true, Some(record), None),
        };
        let (failures, strikes) = if earlier {
            (doc.failures.try_into().unwrap_or(0), doc.strikes)
        } else {
            let head = outbox.first().map(|o| o.id.clone());
            (doc.step_failures.try_into().unwrap_or(0), head.filter(|_| doc.failures > 0).map(|command| Strikes { command, count: doc.failures }))
        };
        let state = if doc.state.is_null() { json!({}) } else { doc.state };
        let failing_step = doc.failing_step.filter(|_| failures > 0);
        Self { key: doc.key, state, position: doc.position, timers, retired: doc.retired, halted, failures, failing_step, outbox, halt, halted_on, parked: doc.parked, strikes }
    }
}

impl From<Instance> for StoredInstance {
    fn from(i: Instance) -> Self {
        let head = i.outbox.first().map(|o| o.id.clone());
        let failures = i.strikes.as_ref().filter(|s| Some(&s.command) == head.as_ref()).map_or(0, |s| s.count);
        let halted = match (i.halted, i.halt, i.halted_on) {
            (false, ..) => None,
            (true, Some(halt), _) => Some(StoredHalt::Record(halt)),
            (true, None, Some(text)) => Some(StoredHalt::Text(text)),
            (true, None, None) => Some(StoredHalt::Flag(true)),
        };
        let next_due = i.timers.iter().map(|t| t.due).min().map(iso);
        let timers = i.timers.into_iter().map(|t| (t.name, StoredTimer { arming_id: t.arming, due: iso(t.due) })).collect();
        Self {
            key: i.key,
            state: i.state,
            position: i.position,
            retired: i.retired,
            retired_at: i.retired.then_some(i.position),
            timers: StoredTimers::ByName(timers),
            next_due,
            outbox: i.outbox.into_iter().map(|o| StoredOutgoing { id: o.id, ty: o.command.clone(), command: o.command, data: o.data }).collect(),
            halted,
            failures,
            step_failures: i64::try_from(i.failures).unwrap_or(i64::MAX),
            failing_step: i.failing_step.filter(|_| i.failures > 0),
            parked: i.parked,
            halt: None,
            halted_on: None,
            strikes: None,
        }
    }
}

impl Instance {
    /// The `/health` entry of a halted instance (1002 section 3).
    pub fn entry(&self, process: &str) -> Value {
        let id = crate::registry::process_id(process);
        let h = self.halt_or_older().unwrap_or_default();
        let mut entry = json!({ "id": id, "instance": self.key, "command": h.command, "error": h.error, "attempts": h.attempts, "since": h.since });
        if let Some(event) = &h.event {
            entry["event"] = json!(event);
        }
        entry
    }

    /// The halt as stored, or as an older record shows it (`halted: true`, at most its error text):
    /// then it halted on the command at the head of its outbox (1001 M11).
    pub fn halt_or_older(&self) -> Option<Halt> {
        if self.halt.is_some() || !self.halted {
            return self.halt.clone();
        }
        Some(Halt {
            command: self.outbox.first().map(|head| Ref { id: head.id.clone(), ty: head.command.clone() }),
            event: None,
            error: self.halted_on.clone().unwrap_or_else(|| "unknown".to_owned()),
            attempts: DETERMINISTIC_ATTEMPTS as i64,
            since: iso(Utc::now().timestamp_millis()),
        })
    }
}

/// One event of the feed as the core needs it.
pub struct Event<'a> {
    pub id: &'a str,
    pub ty: &'a str,
    pub data: &'a Value,
    pub position: i64,
    pub time: DateTime<Utc>,
}

/// What a step does to an instance; the engine carries it out.
#[derive(Debug)]
pub enum Step {
    /// Nothing to do: no instance and no start, or an event the instance already applied.
    Skip,
    /// The instance is halted or has events waiting: the event goes to its inbox (section 12).
    Park,
    /// One write: the instance as it is now and the commands to append to its outbox.
    Commit { instance: Box<Instance>, append: Vec<Outgoing> },
    /// The reaction failed; the instance carries the strike, and the halt from the third one.
    Fail { instance: Box<Instance>, error: String },
}

/// M11 `key`: the instance an event belongs to; `None` for a type the manager does not take.
pub fn key<P: Process>(process: &P, ty: &str, data: &Value) -> Option<String> {
    if process.handles(ty) { process.key(data) } else { None }
}

/// M11 `outbox_id`: a command's id, the same on every replay of its trigger, which the write side
/// records as the cause (1002 section 9).
pub fn outbox_id(process: &str, key: &str, trigger: &str, index: usize) -> String {
    format!("{process}:{key}:{trigger}:{index}")
}

/// The step a count belongs to (`failingStep`) when an event is applied.
pub fn event_step(event_id: &str) -> String {
    format!("event:{event_id}")
}

/// The step a count belongs to (`failingStep`) when a timer arming fires.
pub fn timer_step(name: &str, arming: &str) -> String {
    format!("timer:{name}:{arming}")
}

/// M11 `on_event`: one feed event against the instance as stored (`None` before its first).
pub fn on_event<P: Process>(process: &P, stored: Option<Instance>, key: &str, event: &Event) -> Step {
    let instance = match stored {
        Some(i) if i.halted || i.parked => return Step::Park,
        Some(i) if event.position <= i.position => return Step::Skip,
        Some(i) if !i.retired => i,
        // A retired or missing instance: only a start event begins one (section 3).
        _ if process.starts(event.ty) => Instance { key: key.to_owned(), state: process.initial(key), position: NO_POSITION, ..Default::default() },
        _ => return Step::Skip,
    };
    let trigger = Trigger::Event { ty: event.ty, data: event.data };
    let failed_on = Ref { id: event.id.to_owned(), ty: event.ty.to_owned() };
    react(process, instance, &trigger, event.id, event.time, event.position, None, failed_on)
}

/// M11 `on_timer`: a due timer of the instance fires; `None` once it is no longer armed.
pub fn on_timer<P: Process>(process: &P, instance: Instance, arming: &str) -> Option<Step> {
    if instance.retired || instance.halted {
        return None;
    }
    let timer = instance.timers.iter().find(|t| t.arming == arming)?.clone();
    let time = DateTime::from_timestamp_millis(timer.due).unwrap_or_else(Utc::now);
    let position = instance.position;
    let failed_on = Ref { id: timer.arming.clone(), ty: format!("timer:{}", timer.name) };
    Some(react(process, instance, &Trigger::Timer(&timer.name), &timer.arming, time, position, Some(&timer.arming), failed_on))
}

/// One reaction (sections 2 and 5): the state, timers and commands it decides, or the strike.
#[allow(clippy::too_many_arguments, reason = "one reaction needs its trigger, ids, time and position")]
fn react<P: Process>(process: &P, mut instance: Instance, trigger: &Trigger, trigger_id: &str, time: DateTime<Utc>, position: i64, fired: Option<&str>, failed_on: Ref) -> Step {
    // A panicking reaction fails like one that answers an error: it counts towards the instance's halt.
    let fits = match trigger {
        // A payload that breaks its schema counts like a failing reaction (D7).
        Trigger::Event { ty, data } => crate::conforms(ty, data),
        Trigger::Timer(_) => Ok(()),
    };
    let reacted = fits.and_then(|()| std::panic::catch_unwind(AssertUnwindSafe(|| process.react(trigger, &instance.state, time))).unwrap_or_else(|panic| Err(Failure::panicked(panic).message)));
    let outcome = match reacted {
        Ok(outcome) => outcome,
        Err(error) => {
            // The count belongs to one step: a failure of another step starts again at one.
            let step = match failed_on.ty.strip_prefix("timer:") {
                Some(name) => timer_step(name, &failed_on.id),
                None => event_step(&failed_on.id),
            };
            instance.failures = if instance.failing_step.as_deref() == Some(step.as_str()) { instance.failures + 1 } else { 1 };
            instance.failing_step = Some(step);
            if instance.failures >= DETERMINISTIC_ATTEMPTS {
                instance.halted = true;
                let since = iso(Utc::now().timestamp_millis());
                instance.halt = Some(Halt { command: None, event: Some(failed_on), error: error.clone(), attempts: instance.failures as i64, since });
            }
            return Step::Fail { instance: Box::new(instance), error };
        }
    };
    instance.failures = 0;
    instance.failing_step = None;
    instance.position = instance.position.max(position);
    // Removed in the same write as its reaction, so a firing applies once (section 7).
    if let Some(arming) = fired {
        instance.timers.retain(|t| t.arming != arming);
    }
    let mut append = Vec::new();
    if let Some(outcome) = outcome.filter(|o| o.applies) {
        instance.state = outcome.state;
        instance.timers.retain(|t| !outcome.cancel.contains(&t.name.as_str()));
        for (name, due) in outcome.arm {
            instance.timers.retain(|t| t.name != name);
            match due {
                Some(due) => instance.timers.push(Armed { name: name.to_owned(), arming: format!("{}:{trigger_id}:{name}", instance.key), due: due.timestamp_millis() }),
                None => tracing::warn!(process = process.name(), timer = name, "the timer's date-time is null, not armed"),
            }
        }
        for (index, (command, data)) in outcome.emit.into_iter().enumerate() {
            if !data.is_null() {
                append.push(Outgoing { id: outbox_id(process.name(), &instance.key, trigger_id, index), command: command.to_owned(), data });
            }
        }
        if process.ends(&instance.state) {
            instance.retired = true;
            instance.timers.clear();
        }
    }
    Step::Commit { instance: Box::new(instance), append }
}

/// A calendar delay added to `from` (section 7); an unknown unit adds nothing.
#[allow(dead_code, reason = "only `after` timers add a delay")]
pub fn after(from: DateTime<Utc>, value: i64, unit: &str) -> DateTime<Utc> {
    let span = |d: chrono::TimeDelta| from + d;
    match unit.trim_end_matches('s') {
        "second" => span(chrono::TimeDelta::seconds(value)),
        "minute" => span(chrono::TimeDelta::minutes(value)),
        "hour" => span(chrono::TimeDelta::hours(value)),
        "day" => span(chrono::TimeDelta::days(value)),
        "week" => span(chrono::TimeDelta::weeks(value)),
        "month" => from.checked_add_months(Months::new(value as u32)).unwrap_or(from),
        "year" => from.checked_add_months(Months::new(value as u32 * 12)).unwrap_or(from),
        _ => from,
    }
}

/// A date-time state property as a due time (`at` timers).
#[allow(dead_code, reason = "only `at` timers read a due time from the state")]
pub fn at(value: &Value) -> Option<DateTime<Utc>> {
    value.as_str().and_then(|t| DateTime::parse_from_rfc3339(t).ok()).map(|t| t.with_timezone(&Utc))
}
