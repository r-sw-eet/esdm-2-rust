//! M11 `process`, its pure core (proposal 0006): what one event or one timer does to an instance,
//! with no store and no clock of its own. The engine (`process.rs`) loads, commits and sends.
#![allow(dead_code, reason = "every app carries the module; one without a process manager runs none")]

use std::collections::BTreeMap;

use chrono::{DateTime, Months, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::AppState;
use crate::failure::Failure;

/// What fired a reaction.
pub enum Trigger<'a> {
    Event { ty: &'a str, data: &'a Value },
    Timer(&'a str),
}

/// What one reaction decided (section 2, steps 1 to 5).
pub struct Outcome {
    pub state: Value,
    pub cancel: Vec<&'static str>,
    /// Timers to arm with their due time; `None` is an `at` timer whose property is null.
    pub arm: Vec<(&'static str, Option<DateTime<Utc>>)>,
    pub emit: Vec<Emit>,
}

/// One command a reaction may send; a null payload sends nothing.
pub struct Emit {
    pub command: &'static str,
    pub ty: &'static str,
    /// The id field of a create, minted when the rule gives none.
    pub identity: Option<&'static str>,
    pub data: Value,
}

/// What the rules of a manager say to a trigger.
pub enum Reacted {
    /// No reaction is declared for it; a start event still starts and may end an instance.
    None,
    /// The condition does not hold: nothing but the position and a fired timer change.
    Unmet,
    Done(Outcome),
}

/// The generated part of one process manager.
pub trait Process: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    fn handles(&self, ty: &str) -> bool;
    fn starts(&self, ty: &str) -> bool;
    fn key(&self, data: &Value) -> Option<String>;
    fn initial(&self, key: &str) -> Value;
    /// `time` is the trigger's time: the event's recorded time or the timer's due time.
    fn react(&self, trigger: &Trigger, state: &Value, time: DateTime<Utc>) -> Result<Reacted, Failure>;
    fn ends(&self, state: &Value) -> bool;
    /// Sends one command; `id` is its deterministic id, which the write side records as the cause.
    fn dispatch(&self, app: &AppState, command: &str, id: &str, data: Value) -> impl Future<Output = Result<(), Failure>> + Send;
    /// The newest position of the log this manager follows.
    fn newest(&self, app: &AppState) -> impl Future<Output = Result<Option<i64>, Failure>> + Send {
        app.store.head()
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Timer {
    pub arming_id: String,
    pub due: String,
}

pub type Timers = BTreeMap<String, Timer>;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Outgoing {
    pub id: String,
    pub command: String,
    #[serde(rename = "type")]
    pub ty: String,
    pub data: Value,
}

/// The fields of the instance document (1001 M11) that a step reads; those of other lanes stay with them.
#[derive(Serialize, Clone, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Instance {
    #[serde(rename = "_id")]
    pub key: String,
    pub state: Value,
    pub position: i64,
    /// An older release stored no position: the instance is live, although its position says it applied nothing.
    #[serde(skip)]
    pub older: bool,
    pub retired: bool,
    pub retired_at: Option<i64>,
    pub timers: Timers,
    pub next_due: Option<String>,
    #[serde(skip)]
    pub outbox: Vec<Outgoing>,
    #[serde(skip)]
    pub halted: bool,
    #[serde(skip)]
    pub failures: i64,
    #[serde(skip)]
    pub failing_step: Option<String>,
}

/// The document as any release may have stored it; a missing field reads as a fresh instance's.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Stored {
    #[serde(rename = "_id")]
    key: String,
    state: Option<Map<String, Value>>,
    position: Option<i64>,
    retired: Option<bool>,
    retired_at: Option<i64>,
    timers: Option<Timers>,
    next_due: Option<String>,
    outbox: Option<Vec<Outgoing>>,
    halted: Option<Value>,
    failures: Option<i64>,
    failing_step: Option<String>,
}

/// The position of an instance that applied no event: below every store position (EventSourcingDB numbers from 0).
pub const NO_POSITION: i64 = -1;

/// The time texts of stored records: UTC with milliseconds, so their order is the order in time.
pub fn iso(time: DateTime<Utc>) -> String {
    time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

pub fn next_due(timers: &Timers) -> Option<String> {
    timers.values().map(|t| t.due.clone()).min()
}

/// A new instance before its first step.
pub fn fresh<P: Process>(process: &P, key: &str) -> Instance {
    Instance {
        key: key.to_owned(),
        state: process.initial(key),
        position: NO_POSITION,
        older: false,
        retired: false,
        retired_at: None,
        timers: Timers::new(),
        next_due: None,
        outbox: Vec::new(),
        halted: false,
        failures: 0,
        failing_step: None,
    }
}

/// A stored document as an instance; a document nobody can read is a failure that counts.
pub fn stored<P: Process>(process: &P, document: mongodb::bson::Document) -> Result<Instance, Failure> {
    let read: Stored = mongodb::bson::from_document(document).map_err(|e| Failure::fatal(format!("the stored instance cannot be read: {e}")))?;
    let mut instance = fresh(process, &read.key);
    for (property, value) in read.state.unwrap_or_default() {
        instance.state[property] = value;
    }
    let timers = read.timers.unwrap_or_default();
    Ok(Instance {
        position: read.position.unwrap_or(NO_POSITION),
        older: read.position.is_none(),
        retired: read.retired.unwrap_or_default(),
        retired_at: read.retired_at,
        next_due: read.next_due.or_else(|| next_due(&timers)),
        timers,
        outbox: read.outbox.unwrap_or_default(),
        // `false` says "not halted" as plainly as null does; an older release stored `true` or the error text.
        halted: !matches!(read.halted, None | Some(Value::Null | Value::Bool(false))),
        failures: read.failures.unwrap_or_default(),
        failing_step: read.failing_step,
        ..instance
    })
}

/// One event of the feed as the core needs it.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct FeedEvent {
    pub id: String,
    pub position: i64,
    #[serde(rename = "type")]
    pub ty: String,
    pub time: String,
    pub data: Value,
}

impl FeedEvent {
    fn at(&self) -> Result<DateTime<Utc>, Failure> {
        parsed(&self.time).ok_or_else(|| Failure::fatal(format!("event {} has no time: {}", self.id, self.time)))
    }
}

/// One step: the instance after it and the commands it adds to the outbox.
#[derive(Debug, Clone)]
pub struct Step {
    pub instance: Instance,
    pub commands: Vec<Outgoing>,
    pub warnings: Vec<String>,
}

/// M11 `key`: the instance an event belongs to; `None` for a type the manager does not take, and for an event of an
/// older model that names no instance.
pub fn key<P: Process>(process: &P, ty: &str, data: &Value) -> Option<String> {
    if process.handles(ty) { process.key(data).filter(|key| !key.is_empty()) } else { None }
}

/// M11 `outbox_id`: a command's id, the same on every replay of its trigger, which the write side
/// records as the cause (1002 section 9).
pub fn outbox_id(process: &str, key: &str, trigger: &str, index: usize) -> String {
    format!("{process}:{key}:{trigger}:{index}")
}

/// M11 `arming_id`: the id of one arming of a timer, the same on every replay: the event store then knows the
/// commands of a firing it has seen. The trigger is an event's position or the arming id of the firing that armed it.
pub fn arming_id(process: &str, key: &str, timer: &str, trigger: &str) -> String {
    crate::reaction::minted_id(Some(&format!("{process}:{key}:{timer}:{trigger}")))
}

/// The step a count belongs to (`failingStep`) when an event is applied.
pub fn event_step(event_id: &str) -> String {
    format!("event:{event_id}")
}

/// The step a count belongs to (`failingStep`) when a timer arming fires.
pub fn timer_step(name: &str, arming: &str) -> String {
    format!("timer:{name}:{arming}")
}

/// M11 `on_event` (sections 3 and 4): one feed event against the instance as stored, or `None` when it is ignored.
pub fn on_event<P: Process>(process: &P, stored: Option<&Instance>, event: &FeedEvent) -> Result<Option<Step>, Failure> {
    let Some(key) = key(process, &event.ty, &event.data) else { return Ok(None) };
    let current = match stored {
        Some(i) if i.halted => return Ok(None),
        Some(i) if !i.retired && event.position <= i.position => return Ok(None),
        Some(i) if !i.retired && (i.older || i.position != NO_POSITION) => i.clone(),
        Some(i) if i.retired_at.is_some_and(|at| event.position <= at) => return Ok(None),
        // A retired or missing instance, or one that applied no event yet: only a start event begins one.
        _ if process.starts(&event.ty) => fresh(process, &key),
        _ => return Ok(None),
    };
    let trigger = Trigger::Event { ty: &event.ty, data: &event.data };
    let mut step = apply(process, current, &trigger, event.at()?, &event.position.to_string(), event.position)?;
    step.instance.position = event.position;
    Ok(Some(step))
}

/// M11 `on_timer` (section 7): a firing, or `None` when it is stale (cancelled, armed again, retired).
pub fn on_timer<P: Process>(process: &P, instance: &Instance, name: &str, armed: &str) -> Result<Option<Step>, Failure> {
    let timer = instance.timers.get(name).filter(|t| t.arming_id == armed && !instance.retired && !instance.halted);
    let Some(timer) = timer else { return Ok(None) };
    let due = parsed(&timer.due).ok_or_else(|| Failure::fatal(format!("timer {name} has no due time: {}", timer.due)))?;
    let mut instance = instance.clone();
    // Removed in the same write as its reaction, so a firing applies once.
    instance.timers.remove(name);
    let position = instance.position;
    apply(process, instance, &Trigger::Timer(name), due, armed, position).map(Some)
}

/// Section 2, steps 1 to 6, for one trigger.
fn apply<P: Process>(
    process: &P,
    mut instance: Instance,
    trigger: &Trigger,
    time: DateTime<Utc>,
    trigger_id: &str,
    position: i64,
) -> Result<Step, Failure> {
    let (mut commands, mut warnings) = (Vec::new(), Vec::new());
    match process.react(trigger, &instance.state, time)? {
        Reacted::Unmet => {
            instance.next_due = next_due(&instance.timers);
            return Ok(Step { instance, commands, warnings });
        }
        Reacted::None => {}
        Reacted::Done(outcome) => {
            instance.state = outcome.state;
            for name in outcome.cancel {
                instance.timers.remove(name);
            }
            for (name, due) in outcome.arm {
                match due {
                    Some(due) => {
                        instance.timers.insert(name.to_owned(), Timer { arming_id: arming_id(process.name(), &instance.key, name, trigger_id), due: iso(due) });
                    }
                    None => {
                        instance.timers.remove(name);
                        warnings.push(format!("timer {name} not armed: its date-time is null"));
                    }
                }
            }
            for (index, emit) in outcome.emit.into_iter().enumerate().filter(|(_, emit)| !emit.data.is_null()) {
                let id = outbox_id(process.name(), &instance.key, trigger_id, index);
                let mut data = emit.data;
                if let Some(identity) = emit.identity.filter(|name| data[*name].is_null()) {
                    data[identity] = Value::String(crate::reaction::minted_id(Some(&id)));
                }
                commands.push(Outgoing { id, command: emit.command.to_owned(), ty: emit.ty.to_owned(), data });
            }
        }
    }
    if process.ends(&instance.state) {
        instance.retired = true;
        instance.retired_at = Some(position);
        instance.timers.clear();
    }
    instance.next_due = next_due(&instance.timers);
    Ok(Step { instance, commands, warnings })
}

/// A calendar delay added to `from` in UTC (section 7); a month without the day ends on its last one.
#[allow(dead_code, reason = "only `after` timers add a delay")]
pub fn after(from: DateTime<Utc>, value: i64, unit: &str) -> DateTime<Utc> {
    let months = |n: i64| u32::try_from(n).ok().and_then(|n| from.checked_add_months(Months::new(n)));
    let later = match unit {
        "seconds" => from.checked_add_signed(chrono::TimeDelta::seconds(value)),
        "minutes" => from.checked_add_signed(chrono::TimeDelta::minutes(value)),
        "hours" => from.checked_add_signed(chrono::TimeDelta::hours(value)),
        "days" => from.checked_add_signed(chrono::TimeDelta::days(value)),
        "weeks" => from.checked_add_signed(chrono::TimeDelta::weeks(value)),
        "months" => months(value),
        "years" => months(value * 12),
        _ => None,
    };
    later.unwrap_or(from)
}

/// A state property as a due time (`at` timers), in whatever form an older event stored it; a day is its midnight in
/// UTC, and anything that is no time arms nothing.
#[allow(dead_code, reason = "only `at` timers read a due time from the state")]
pub fn at(value: &Value) -> Option<DateTime<Utc>> {
    let text = value.as_str()?;
    let utc = if crate::values::is_day(text) { Some(format!("{text}T00:00:00.000Z")) } else { crate::values::in_utc(text) };
    parsed(&utc?)
}

fn parsed(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text).ok().map(|t| t.with_timezone(&Utc))
}
