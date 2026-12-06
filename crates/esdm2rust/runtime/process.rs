//! M11 `process`, the engine (proposal 0006): one ordered feed per manager, one MongoDB record
//! per instance, an inbox for the events of a halted instance, the timer loop and the senders.
//! What a step decides is the pure core's (`process_core.rs`); this file loads, commits and sends.
#![allow(dead_code, reason = "every app carries the module; one without a process manager runs none")]

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt};
use mongodb::Database;
use mongodb::bson::{Bson, Document, doc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Semaphore;

use crate::AppState;
use crate::failure::{DETERMINISTIC_ATTEMPTS, Failure, Pace};
#[allow(unused_imports, reason = "a model uses the timer kinds it declares")]
pub use crate::process_core::{Dispatch, Outcome, Process, Trigger, after, at};
use crate::process_core::{self as core, Halt, Instance, Outgoing, Ref, Step, Strikes};
use crate::projection::payload;
use crate::registry::{Refused, process_id, snake};
use crate::store::Event;
use crate::subscription::{self, Lanes, Subscription};

/// Timer firings in flight at once across all instances.
const IN_FLIGHT: usize = subscription::IN_FLIGHT;
/// The safety poll behind the exact-due wake: other workers' timers, retried outboxes, repaired inboxes.
const TICK: Duration = Duration::from_millis(250);
/// Commands in flight at once across every instance, so a burst of due timers cannot flood the write side.
const MAX_DISPATCHES: usize = 8;

/// The dispatch slots of this worker, one set for all its process managers.
fn worker_dispatches() -> Arc<Semaphore> {
    static SLOTS: std::sync::OnceLock<Arc<Semaphore>> = std::sync::OnceLock::new();
    SLOTS.get_or_init(|| Arc::new(Semaphore::new(MAX_DISPATCHES))).clone()
}

/// The instance collection of a manager (1001 section 4).
pub fn instances(name: &str) -> String {
    format!("pm_{}", snake(name))
}

/// The inbox collection of a manager: events of halted instances, in feed order.
pub fn inbox(name: &str) -> String {
    format!("{}_inbox", instances(name))
}

/// A feed event as the inbox keeps it (the family's `FeedEvent`).
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct FeedEvent {
    id: String,
    position: i64,
    #[serde(rename = "type")]
    ty: String,
    time: String,
    data: Value,
}

/// An event that waits in an instance's inbox: `{_id: "<instance>:<event id>", instance, position, event}`.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(from = "StoredParked")]
pub struct Parked {
    #[serde(rename = "_id")]
    id: String,
    instance: String,
    position: i64,
    event: FeedEvent,
}

/// The inbox entry as stored, or as this generator's earlier release wrote it (`key`, the event flattened).
#[derive(Deserialize)]
#[serde(untagged)]
enum StoredParked {
    Family {
        #[serde(rename = "_id")]
        id: String,
        instance: String,
        position: i64,
        event: FeedEvent,
    },
    Earlier {
        #[serde(rename = "_id")]
        id: String,
        key: String,
        position: i64,
        event: String,
        #[serde(rename = "type")]
        ty: String,
        data: Value,
        time: i64,
    },
}

impl From<StoredParked> for Parked {
    fn from(stored: StoredParked) -> Self {
        match stored {
            StoredParked::Family { id, instance, position, event } => Self { id, instance, position, event },
            StoredParked::Earlier { id, key, position, event, ty, data, time } => {
                let time = core::iso(time);
                Self { id, instance: key, position, event: FeedEvent { id: event, position, ty, time, data } }
            }
        }
    }
}

/// The inbox entries of one instance, in either stored shape.
fn of_instance(key: &str) -> Document {
    doc! { "$or": [{ "instance": key }, { "key": key }] }
}

impl Parked {
    fn of(key: &str, event: &core::Event) -> Self {
        let time = event.time.to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let event = FeedEvent { id: event.id.to_owned(), position: event.position, ty: event.ty.to_owned(), time, data: event.data.clone() };
        Self { id: format!("{key}:{}", event.id), instance: key.to_owned(), position: event.position, event }
    }

    fn event(&self) -> core::Event<'_> {
        let time = DateTime::parse_from_rfc3339(&self.event.time).map_or_else(|_| Utc::now(), |t| t.with_timezone(&Utc));
        core::Event { id: &self.event.id, ty: &self.event.ty, data: &self.event.data, position: self.position, time }
    }
}

/// Carries a manager's instances over from the collection name before 1001, so a deploy loses none.
pub async fn prepare(app: &AppState, name: &str) -> Result<(), String> {
    let (old, new) = (format!("pm_{name}"), instances(name));
    if old == new {
        return Ok(());
    }
    let names = app.db.list_collection_names().await.map_err(|e| e.to_string())?;
    if names.contains(&old) && !names.contains(&new) {
        let rows = app.db.collection::<Document>(&old);
        rows.aggregate([doc! { "$match": {} }, doc! { "$out": &new }]).await.map_err(|e| e.to_string())?;
        rows.drop().await.map_err(|e| e.to_string())?;
        tracing::info!(from = %old, to = %new, "process instances carried over");
    }
    Ok(())
}

/// Runs a process manager: its timers, its outboxes and inboxes, and its feed, for as long as the
/// app runs (a failing reaction or command halts only its instance).
pub async fn run<P: Process>(app: AppState, process: P) {
    let process = Arc::new(process);
    let host = Mongo { app: app.clone(), process: process.clone() };
    let engine = Arc::new(Engine { dispatches: worker_dispatches(), ..Engine::new(process.clone(), host, Pace::DEFAULT, TICK) });
    tokio::spawn(engine.clone().tick());
    let (id, lanes) = (process_id(process.name()), engine.lanes.clone());
    subscription::run(app.subscriptions.clone(), id, Pace::DEFAULT, lanes, Arc::new(Manager { app, engine })).await;
}

/// Where instances live and where their commands go: MongoDB and the app's own command path.
trait Host: Send + Sync + 'static {
    fn load(&self, key: &str) -> impl Future<Output = Result<Option<Instance>, Failure>> + Send;
    /// Writes a step: everything but the outbox, the strikes and the inbox flag, and appends
    /// `append` to the outbox. It never writes over a halt that came first.
    fn commit(&self, instance: &Instance, append: &[Outgoing]) -> impl Future<Output = Result<(), Failure>> + Send;
    /// Removes exactly the command `id` from the outbox, with its strikes.
    fn remove(&self, key: &str, id: &str) -> impl Future<Output = Result<(), Failure>> + Send;
    /// Counts one real failure of the command `id` and returns the count.
    fn strike(&self, key: &str, id: &str) -> impl Future<Output = Result<i64, Failure>> + Send;
    fn halt(&self, key: &str, halt: &Halt) -> impl Future<Output = Result<(), Failure>> + Send;
    /// Puts an event into the instance's inbox; the instance takes no newer event before it.
    fn park(&self, parked: &Parked) -> impl Future<Output = Result<(), Failure>> + Send;
    fn parked(&self, key: &str) -> impl Future<Output = Result<Vec<Parked>, Failure>> + Send;
    fn unpark(&self, parked: &Parked) -> impl Future<Output = Result<(), Failure>> + Send;
    /// The inbox is empty: newer events apply directly again.
    fn settle(&self, key: &str) -> impl Future<Output = Result<(), Failure>> + Send;
    /// Live instances with a timer due at `now`.
    fn due(&self, now: i64) -> impl Future<Output = Result<Vec<String>, Failure>> + Send;
    /// The earliest due time after `now` of any live instance's timer.
    fn next_due(&self, now: i64) -> impl Future<Output = Result<Option<i64>, Failure>> + Send;
    /// Gives records of an older release the `nextDue` the timer queries select on.
    fn settle_next_due(&self) -> impl Future<Output = Result<(), Failure>> + Send;
    /// Instances that are not halted and have commands still to send or events still to apply.
    fn waiting(&self) -> impl Future<Output = Result<(Vec<String>, Vec<String>), Failure>> + Send;
    fn dispatch(&self, command: &str, id: &str, data: Value) -> impl Future<Output = Dispatch> + Send;
    /// Logs a halted instance; `/health` reads it from the instance record.
    fn report(&self, entry: Value);
}

struct Mongo<P> {
    app: AppState,
    process: Arc<P>,
}

impl<P: Process> Mongo<P> {
    fn rows(&self) -> mongodb::Collection<Document> {
        self.app.db.collection::<Document>(&instances(self.process.name()))
    }

    fn inbox(&self) -> mongodb::Collection<Parked> {
        self.app.db.collection::<Parked>(&inbox(self.process.name()))
    }

    async fn keys(&self, filter: Document) -> Result<Vec<String>, Failure> {
        let mut found = self.rows().find(filter).projection(doc! { "_id": 1 }).await?;
        let mut keys = Vec::new();
        while let Some(row) = found.next().await {
            if let Ok(key) = row?.get_str("_id") {
                keys.push(key.to_owned());
            }
        }
        Ok(keys)
    }
}

/// `halted` of an instance that is not halted: absent, `null`, or an earlier `false`.
fn live() -> Bson {
    Bson::Document(doc! { "$in": [Bson::Null, false] })
}

/// `halted` of a halted instance: the record, or an older `true` or error text.
fn halted() -> Bson {
    Bson::Document(doc! { "$nin": [Bson::Null, false] })
}

/// The earliest `nextDue` after `now` of a live instance.
async fn next_due(rows: &mongodb::Collection<Document>, now: i64) -> Result<Option<i64>, Failure> {
    let filter = doc! { "retired": { "$ne": true }, "halted": live(), "nextDue": { "$gt": core::iso(now) } };
    let earliest = rows.find_one(filter).sort(doc! { "nextDue": 1 }).projection(doc! { "nextDue": 1 }).await?;
    Ok(earliest.and_then(|row| chrono::DateTime::parse_from_rfc3339(row.get_str("nextDue").ok()?).ok()).map(|t| t.timestamp_millis()))
}

/// Live instances with a timer due at `now`; a record lacking `retired` or `halted` is live.
fn due_filter(now: i64) -> Document {
    doc! { "retired": { "$ne": true }, "halted": live(), "nextDue": { "$ne": null, "$lte": core::iso(now) } }
}

/// Records of an older release hold timers but no `nextDue`, which the tick selects on: it is
/// written once before the first tick.
async fn settle_next_due(db: &Database, name: &str) -> Result<(), Failure> {
    let rows = db.collection::<Instance>(&instances(name));
    let mut older = rows.find(doc! { "nextDue": { "$exists": false } }).await?;
    while let Some(instance) = older.next().await {
        let instance = instance?;
        let next_due = instance.timers.iter().map(|t| t.due).min().map(core::iso);
        let stored = bson_of(&instance)?;
        let timers = stored.as_document().and_then(|d| d.get("timers")).cloned().unwrap_or(Bson::Null);
        db.collection::<Document>(&instances(name))
            .update_one(doc! { "_id": &instance.key, "nextDue": { "$exists": false } }, doc! { "$set": { "nextDue": next_due, "timers": timers } })
            .await?;
    }
    Ok(())
}

fn bson_of<T: Serialize>(value: &T) -> Result<Bson, Failure> {
    mongodb::bson::to_bson(value).map_err(|e| Failure::fatal(e.to_string()))
}

use crate::rows::duplicate_key as duplicate;

impl<P: Process> Host for Mongo<P> {
    async fn load(&self, key: &str) -> Result<Option<Instance>, Failure> {
        let rows = self.app.db.collection::<Instance>(&instances(self.process.name()));
        Ok(rows.find_one(doc! { "_id": key }).await?)
    }

    async fn commit(&self, instance: &Instance, append: &[Outgoing]) -> Result<(), Failure> {
        let mut set = mongodb::bson::to_document(instance).map_err(|e| Failure::fatal(e.to_string()))?;
        // The outbox, its head's count and the inbox flag have writes of their own.
        for owned in ["_id", "outbox", "failures", "parked"] {
            set.remove(owned);
        }
        let mut update = doc! { "$set": set.clone() };
        // A step that went through clears its count and step (absent when none).
        if !set.contains_key("stepFailures") {
            update.insert("$unset", doc! { "stepFailures": "", "failingStep": "" });
        }
        if append.is_empty() {
            update.insert("$setOnInsert", doc! { "outbox": [] });
        } else {
            let stored: Vec<core::StoredOutgoing> = append.iter().map(|o| core::StoredOutgoing { id: o.id.clone(), command: o.command.clone(), ty: o.command.clone(), data: o.data.clone() }).collect();
            update.insert("$push", doc! { "outbox": { "$each": bson_of(&stored)? } });
        }
        // A halt by the sender came first: the step finds it on its retry and parks its event.
        match self.rows().update_one(doc! { "_id": &instance.key, "halted": live() }, update).upsert(true).await {
            Ok(_) => Ok(()),
            Err(error) if duplicate(&error) => Err(Failure::transient("the instance halted meanwhile")),
            Err(error) => Err(error.into()),
        }
    }

    async fn remove(&self, key: &str, id: &str) -> Result<(), Failure> {
        // The count belongs to the head command: only its own success clears it.
        self.rows().update_one(doc! { "_id": key, "outbox.0.id": id }, doc! { "$unset": { "failures": "" } }).await?;
        self.rows().update_one(doc! { "_id": key }, doc! { "$pull": { "outbox": { "id": id } } }).await?;
        Ok(())
    }

    async fn strike(&self, key: &str, id: &str) -> Result<i64, Failure> {
        self.rows().update_one(doc! { "_id": key, "outbox.0.id": id }, doc! { "$inc": { "failures": 1_i64 } }).await?;
        Ok(self.load(key).await?.and_then(|i| i.strikes).filter(|s| s.command == id).map_or(1, |s| s.count))
    }

    async fn halt(&self, key: &str, halt: &Halt) -> Result<(), Failure> {
        self.rows().update_one(doc! { "_id": key }, doc! { "$set": { "halted": bson_of(halt)? } }).await?;
        Ok(())
    }

    async fn park(&self, parked: &Parked) -> Result<(), Failure> {
        // The flag goes first: a crash between the two leaves an empty inbox, never a lost event.
        self.rows().update_one(doc! { "_id": &parked.instance }, doc! { "$set": { "parked": true } }).await?;
        self.inbox().replace_one(doc! { "_id": &parked.id }, parked).upsert(true).await?;
        Ok(())
    }

    async fn parked(&self, key: &str) -> Result<Vec<Parked>, Failure> {
        let mut found = self.inbox().find(of_instance(key)).sort(doc! { "position": 1 }).await?;
        let mut parked = Vec::new();
        while let Some(row) = found.next().await {
            parked.push(row?);
        }
        Ok(parked)
    }

    async fn unpark(&self, parked: &Parked) -> Result<(), Failure> {
        self.inbox().delete_one(doc! { "_id": &parked.id }).await?;
        Ok(())
    }

    async fn settle(&self, key: &str) -> Result<(), Failure> {
        self.rows().update_one(doc! { "_id": key }, doc! { "$unset": { "parked": "" } }).await?;
        Ok(())
    }

    async fn due(&self, now: i64) -> Result<Vec<String>, Failure> {
        self.keys(due_filter(now)).await
    }

    async fn next_due(&self, now: i64) -> Result<Option<i64>, Failure> {
        next_due(&self.rows(), now).await
    }

    async fn settle_next_due(&self) -> Result<(), Failure> {
        settle_next_due(&self.app.db, self.process.name()).await
    }

    async fn waiting(&self) -> Result<(Vec<String>, Vec<String>), Failure> {
        let sending = self.keys(doc! { "halted": live(), "outbox.0": { "$exists": true } }).await?;
        let draining = self.keys(doc! { "halted": live(), "parked": true }).await?;
        Ok((sending, draining))
    }

    fn dispatch(&self, command: &str, id: &str, data: Value) -> impl Future<Output = Dispatch> + Send {
        self.process.dispatch(&self.app, command, id, data)
    }

    fn report(&self, entry: Value) {
        self.app.subscriptions.halt_process(entry);
    }
}

/// M11 `halted_instances`: the `/health` entry of every halted instance of a manager.
/// The halted instances of one manager in instance-id order, at most `cap` of them.
pub async fn halted_instances(db: &Database, name: &str, cap: Option<usize>) -> Result<Vec<Value>, Failure> {
    let rows = db.collection::<Instance>(&instances(name));
    let limit = cap.map(|c| i64::try_from(c).unwrap_or(i64::MAX));
    let mut found = rows.find(doc! { "halted": halted() }).sort(doc! { "_id": 1 }).limit(limit.unwrap_or(0)).await?;
    let mut halted = Vec::new();
    while let Some(row) = found.next().await {
        halted.push(row?.entry(name));
    }
    Ok(halted)
}

async fn halted_instance(db: &Database, name: &str, key: &str) -> Result<Instance, Refused> {
    let rows = db.collection::<Instance>(&instances(name));
    let found = rows.find_one(doc! { "_id": key }).await?;
    let instance = found.ok_or_else(|| Refused::new("UNKNOWN_INSTANCE", format!("{} has no instance {key}", process_id(name))))?;
    if !instance.halted {
        return Err(Refused::new("NOT_HALTED", format!("instance {key} of {} is not halted", process_id(name))));
    }
    Ok(instance)
}

async fn waiting(db: &Database, name: &str, key: &str) -> Result<u64, Refused> {
    Ok(db.collection::<Document>(&inbox(name)).count_documents(of_instance(key)).await?)
}

/// Lifts a halt: no halt record, fresh counts; fields of the earlier shape go too.
fn lifted() -> Document {
    doc! { "$set": { "halted": null }, "$unset": { "failures": "", "stepFailures": "", "failingStep": "", "halt": "", "halted_on": "", "strikes": "" } }
}

/// M11 `retry_instance`: lifts the halt; the worker sends the failed command again (or applies the
/// halted event again), then the inbox, within one sweep.
pub async fn retry_instance(db: &Database, name: &str, key: &str) -> Result<Value, Refused> {
    halted_instance(db, name, key).await?;
    let rows = db.collection::<Document>(&instances(name));
    rows.update_one(doc! { "_id": key, "halted": halted() }, lifted()).await?;
    Ok(json!({ "retried": process_id(name), "instance": key, "inbox": waiting(db, name, key).await? }))
}

/// M11 `skip_instance`: drops the command the instance halted on, or passes over the event or the
/// timer it halted on, then lifts the halt.
pub async fn skip_instance(db: &Database, name: &str, key: &str, id: &str) -> Result<Value, Refused> {
    let instance = halted_instance(db, name, key).await?;
    let halt = instance.halt_or_older().unwrap_or_default();
    let rows = db.collection::<Document>(&instances(name));
    let store = Refused::from;
    let (command, event) = match (&halt.command, &halt.event) {
        (Some(command), _) if command.id == id => {
            rows.update_one(doc! { "_id": key }, doc! { "$pull": { "outbox": { "id": id } } }).await.map_err(store)?;
            (Some(command.clone()), None)
        }
        (None, Some(event)) if event.id == id => {
            if event.ty.starts_with("timer:") {
                let rest: Vec<_> = instance.timers.iter().filter(|t| t.arming != id).cloned().collect();
                let next_due = rest.iter().map(|t| t.due).min().map(core::iso);
                let stored = mongodb::bson::to_document(&Instance { timers: rest, ..instance.clone() }).map_err(|e| Refused::store(e.to_string()))?;
                let timers = stored.get("timers").cloned().unwrap_or(Bson::Null);
                rows.update_one(doc! { "_id": key }, doc! { "$set": { "timers": timers, "nextDue": next_due } }).await.map_err(store)?;
            } else {
                db.collection::<Document>(&inbox(name)).delete_one(doc! { "$or": [{ "_id": format!("{key}:{id}") }, { "key": key, "event": id }] }).await.map_err(store)?;
            }
            (None, Some(event.clone()))
        }
        _ => return Err(Refused::new("WRONG_COMMAND", format!("instance {key} of {} halted on {:?}, not on {id}", process_id(name), halt.command.as_ref().or(halt.event.as_ref()).map(|r| &r.id)))),
    };
    rows.update_one(doc! { "_id": key, "halted": halted() }, lifted()).await.map_err(store)?;
    tracing::error!(critical = true, process = %process_id(name), instance = key, skipped = id, "passed over by `ops skip-instance`");
    Ok(json!({ "skipped": process_id(name), "instance": key, "command": command, "event": event, "inbox": waiting(db, name, key).await? }))
}

/// The store-neutral engine: steps in per-instance lanes, the timer loop, the inbox and the senders.
struct Engine<P, H> {
    process: Arc<P>,
    host: H,
    pace: Pace,
    tick: Duration,
    lanes: Arc<Lanes>,
    firing: Mutex<HashSet<String>>,
    draining: Mutex<HashSet<String>>,
    /// Instances with a sender running; `true` asks it to read the outbox once more.
    sending: Mutex<HashMap<String, bool>>,
    fire_slots: Semaphore,
    /// Commands in flight at once, shared by every process manager of the worker.
    dispatches: Arc<Semaphore>,
    /// A commit may bring the earliest due time forward: the timer loop re-arms its wake.
    rearm: tokio::sync::Notify,
}

impl<P: Process, H: Host> Engine<P, H> {
    fn new(process: Arc<P>, host: H, pace: Pace, tick: Duration) -> Self {
        Self {
            process,
            host,
            pace,
            tick,
            lanes: Arc::default(),
            firing: Mutex::default(),
            draining: Mutex::default(),
            sending: Mutex::default(),
            fire_slots: Semaphore::new(IN_FLIGHT),
            dispatches: Arc::new(Semaphore::new(MAX_DISPATCHES)),
            rearm: tokio::sync::Notify::new(),
        }
    }

    /// M11 `handle`: one feed event; the caller runs it in the instance's lane.
    async fn handle(self: &Arc<Self>, event: &core::Event<'_>) -> Result<(), Failure> {
        let Some(key) = core::key(&*self.process, event.ty, event.data) else { return Ok(()) };
        let stored = self.host.load(&key).await?;
        match core::on_event(&*self.process, stored, &key, event) {
            Step::Skip => Ok(()),
            Step::Park => self.park(&Parked::of(&key, event)).await,
            Step::Commit { instance, append } => self.commit(*instance, append).await,
            Step::Fail { instance, error } => self.fail(*instance, error, Some(Parked::of(&key, event))).await,
        }
    }

    /// M11 `park`: the event waits in the instance's inbox until a repair (1002 section 12).
    async fn park(&self, parked: &Parked) -> Result<(), Failure> {
        tracing::info!(process = self.process.name(), instance = %parked.instance, event = %parked.event.id, "instance halted or draining, event parked");
        self.host.park(parked).await
    }

    /// M11 `commit`: one step in one instance write; due timers fire at once, new commands go out.
    async fn commit(self: &Arc<Self>, mut instance: Instance, append: Vec<Outgoing>) -> Result<(), Failure> {
        self.host.commit(&instance, &append).await?;
        self.rearm.notify_one();
        let mut queued = !append.is_empty();
        // A due time already past fires at once, not on the next tick (section 7).
        match self.fire_due(&mut instance).await {
            Ok(fired) => queued |= fired,
            Err(error) => tracing::warn!(process = self.process.name(), key = %instance.key, error = %error.message, "timer firing failed, retrying"),
        }
        if queued {
            self.send_later(&instance.key);
        }
        Ok(())
    }

    /// A failed reaction: the strike is stored with the instance (its first event creates the
    /// record); the third halts it, and the event it failed on heads its inbox.
    async fn fail(&self, instance: Instance, error: String, event: Option<Parked>) -> Result<(), Failure> {
        tracing::error!(critical = instance.halted, process = self.process.name(), key = %instance.key, %error, halted = instance.halted, "reaction failed");
        self.host.commit(&instance, &[]).await?;
        if !instance.halted {
            return Err(Failure::fatal(error));
        }
        if let Some(event) = event {
            self.host.park(&event).await?;
        }
        self.host.report(instance.entry(self.process.name()));
        Ok(())
    }

    /// Fires the timers due now, earliest first; one re-armed in the past waits for the next tick.
    async fn fire_due(&self, instance: &mut Instance) -> Result<bool, Failure> {
        let now = Utc::now().timestamp_millis();
        let mut due: Vec<_> = instance.timers.iter().filter(|t| t.due <= now).cloned().collect();
        due.sort_by_key(|t| t.due);
        let mut queued = false;
        for timer in due {
            match core::on_timer(&*self.process, instance.clone(), &timer.arming) {
                None | Some(Step::Skip | Step::Park) => {}
                Some(Step::Commit { instance: next, append }) => {
                    self.host.commit(&next, &append).await?;
                    queued |= !append.is_empty();
                    *instance = *next;
                }
                Some(Step::Fail { instance: next, error }) => {
                    *instance = (*next).clone();
                    self.fail(*next, error, None).await?;
                }
            }
        }
        Ok(queued)
    }

    /// Fires an instance's due timers in its lane, unless a firing of it is already queued.
    fn fire_later(self: &Arc<Self>, key: String) {
        if !self.firing.lock().unwrap_or_else(|e| e.into_inner()).insert(key.clone()) {
            return;
        }
        let engine = self.clone();
        let lane = self.lanes.queue(&key.clone(), async move {
            let fired = {
                let _slot = engine.fire_slots.acquire().await;
                engine.firing.lock().unwrap_or_else(|e| e.into_inner()).remove(&key);
                match engine.host.load(&key).await {
                    Ok(Some(mut instance)) => engine.fire_due(&mut instance).await,
                    Ok(None) => Ok(false),
                    Err(error) => Err(error),
                }
            };
            match fired {
                Ok(true) => engine.send_later(&key),
                Ok(false) => {}
                Err(error) => tracing::warn!(process = engine.process.name(), %key, error = %error.message, "timer firing failed, retrying"),
            }
        });
        tokio::spawn(lane);
    }

    /// Applies an instance's inbox in its lane, in feed order, once its halt is lifted.
    fn drain_later(self: &Arc<Self>, key: String) {
        if !self.draining.lock().unwrap_or_else(|e| e.into_inner()).insert(key.clone()) {
            return;
        }
        let engine = self.clone();
        let lane = self.lanes.queue(&key.clone(), async move {
            let drained = engine.drain(&key).await;
            engine.draining.lock().unwrap_or_else(|e| e.into_inner()).remove(&key);
            if let Err(error) = drained {
                tracing::warn!(process = engine.process.name(), %key, error = %error.message, "inbox not applied, the next sweep tries again");
            }
        });
        tokio::spawn(lane);
    }

    async fn drain(self: &Arc<Self>, key: &str) -> Result<(), Failure> {
        for parked in self.host.parked(key).await? {
            let Some(mut instance) = self.host.load(key).await? else { break };
            if instance.halted {
                return Ok(());
            }
            instance.parked = false;
            match core::on_event(&*self.process, Some(instance), key, &parked.event()) {
                Step::Skip | Step::Park => {}
                Step::Commit { instance, append } => self.commit(*instance, append).await?,
                Step::Fail { instance, error } => {
                    let halted = instance.halted;
                    self.fail(*instance, error, Some(parked.clone())).await?;
                    if halted {
                        return Ok(());
                    }
                }
            }
            self.host.unpark(&parked).await?;
        }
        self.host.settle(key).await?;
        tracing::info!(process = self.process.name(), instance = key, "inbox applied");
        Ok(())
    }

    /// M11 `tick`: the timer loop; due timers fire in their own lanes, so a busy instance delays
    /// no other. The exact-due wake sleeps until the earliest due time, re-armed after every commit;
    /// the poll every `tick` stays the net and takes up the outboxes and inboxes still owed.
    async fn tick(self: Arc<Self>) {
        while let Err(error) = self.host.settle_next_due().await {
            tracing::warn!(process = self.process.name(), error = %error.message, "older instance records not settled, retrying");
            tokio::time::sleep(self.tick).await;
        }
        let mut swept: Option<std::time::Instant> = None;
        loop {
            if swept.is_none_or(|at| at.elapsed() >= self.tick) {
                self.sweep().await;
                swept = Some(std::time::Instant::now());
            }
            tokio::select! {
                () = tokio::time::sleep(self.wake_in().await) => {}
                () = self.rearm.notified() => {}
            }
            match self.host.due(Utc::now().timestamp_millis()).await {
                Ok(keys) => keys.into_iter().for_each(|key| self.fire_later(key)),
                Err(error) => tracing::warn!(process = self.process.name(), error = %error.message, "due timers not read, retrying"),
            }
        }
    }

    /// How long the timer loop sleeps: until the earliest due time still ahead, at most one poll.
    /// A due time already past is being fired; the poll is its net.
    async fn wake_in(&self) -> Duration {
        let now = Utc::now().timestamp_millis();
        match self.host.next_due(now).await {
            Ok(Some(due)) => Duration::from_millis(u64::try_from(due - now).unwrap_or(0)).min(self.tick),
            _ => self.tick,
        }
    }

    async fn sweep(self: &Arc<Self>) {
        match self.host.waiting().await {
            Ok((sending, draining)) => {
                sending.iter().for_each(|key| self.send_later(key));
                draining.into_iter().for_each(|key| self.drain_later(key));
            }
            Err(error) => tracing::warn!(process = self.process.name(), error = %error.message, "outboxes not read, retrying"),
        }
    }

    /// Starts the instance's sender, or asks the running one to read the outbox again. The
    /// sender runs outside every lane, so its backoff holds up no feed step and no timer.
    fn send_later(self: &Arc<Self>, key: &str) {
        {
            let mut sending = self.sending.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(again) = sending.get_mut(key) {
                *again = true;
                return;
            }
            sending.insert(key.to_owned(), false);
        }
        let (engine, key) = (self.clone(), key.to_owned());
        tokio::spawn(async move { engine.send(&key).await });
    }

    /// M11 `dispatch`: sends the outbox in order until it is empty (section 6), or until a command
    /// halts the instance: nothing behind that command goes out before it.
    async fn send(&self, key: &str) {
        let mut attempt = 0;
        loop {
            let outbox = match self.host.load(key).await {
                Ok(Some(i)) if i.halted => Vec::new(),
                Ok(found) => found.map(|i| i.outbox).unwrap_or_default(),
                Err(error) => {
                    attempt += 1;
                    let delay = self.pace.delay(attempt);
                    tracing::warn!(process = self.process.name(), %key, error = %error.message, ?delay, "outbox not read, retrying");
                    tokio::time::sleep(delay).await;
                    continue;
                }
            };
            attempt = 0;
            let halted = match outbox.first() {
                Some(head) => !self.deliver(key, head).await,
                None => false,
            };
            let mut sending = self.sending.lock().unwrap_or_else(|e| e.into_inner());
            if halted || (outbox.is_empty() && sending.get(key) != Some(&true)) {
                sending.remove(key);
                return;
            }
            sending.insert(key.to_owned(), false);
        }
    }

    /// One command: an outage or a lost race is retried and never counts, a domain refusal is final
    /// and leaves the outbox. Any other failure is a stored strike; the third halts the instance
    /// on the command, which stays in the outbox (false).
    async fn deliver(&self, key: &str, out: &Outgoing) -> bool {
        for attempt in 1.. {
            let result = {
                let _slot = self.dispatches.acquire().await;
                AssertUnwindSafe(self.host.dispatch(&out.command, &out.id, out.data.clone())).catch_unwind().await
            };
            let (why, transient) = match result {
                Ok(Dispatch::Done) => break,
                Ok(Dispatch::Rejected(why)) => {
                    tracing::warn!(process = self.process.name(), id = %out.id, %why, "command refused, dropped from the outbox");
                    break;
                }
                Ok(Dispatch::Failed { why, transient }) => (why, transient),
                Err(panic) => (Failure::panicked(panic).message, false),
            };
            if !transient {
                match self.host.strike(key, &out.id).await {
                    Ok(strikes) if strikes >= DETERMINISTIC_ATTEMPTS as i64 => {
                        let command = Ref { id: out.id.clone(), ty: out.command.clone() };
                        let halt = Halt { command: Some(command), event: None, error: why, attempts: strikes, since: core::iso(Utc::now().timestamp_millis()) };
                        while let Err(error) = self.host.halt(key, &halt).await {
                            tracing::warn!(process = self.process.name(), %key, error = %error.message, "halt not stored, retrying");
                            tokio::time::sleep(self.pace.delay(attempt)).await;
                        }
                        let instance = Instance { key: key.to_owned(), halted: true, halt: Some(halt), ..Default::default() };
                        self.host.report(instance.entry(self.process.name()));
                        return false;
                    }
                    Ok(_) => {}
                    Err(error) => tracing::warn!(process = self.process.name(), id = %out.id, error = %error.message, "strike not stored, the command is tried again"),
                }
            }
            let delay = self.pace.delay(attempt);
            tracing::warn!(process = self.process.name(), id = %out.id, transient, %why, ?delay, "dispatch failed, kept in the outbox and retried");
            tokio::time::sleep(delay).await;
        }
        for attempt in 1.. {
            match self.host.remove(key, &out.id).await {
                Ok(()) => return true,
                Err(error) => {
                    let delay = self.pace.delay(attempt);
                    tracing::warn!(process = self.process.name(), id = %out.id, error = %error.message, ?delay, "sent command not removed from the outbox, retrying");
                    tokio::time::sleep(delay).await;
                }
            }
        }
        unreachable!("the attempts never run out")
    }
}

struct Manager<P: Process> {
    app: AppState,
    engine: Arc<Engine<P, Mongo<P>>>,
}

impl<P: Process> Subscription for Manager<P> {
    type Event = Event;

    fn position(event: &Event) -> (String, String) {
        (event.id().to_owned(), event.ty().to_owned())
    }

    async fn cursor(&self) -> Result<Option<String>, Failure> {
        crate::cursor::load(&self.app.db, &process_id(self.engine.process.name())).await
    }

    async fn feed(&self, after: Option<String>) -> Result<BoxStream<'static, Result<Event, Failure>>, Failure> {
        self.app.store.observe(after).await
    }

    fn key(&self, event: &Event) -> Option<String> {
        core::key(&*self.engine.process, event.ty(), payload(event))
    }

    async fn handle(&self, event: &Event) -> Result<(), Failure> {
        let position: i64 = event.id().parse().unwrap_or_default();
        let event = core::Event { id: event.id(), ty: event.ty(), data: payload(event), position, time: *event.time() };
        self.engine.handle(&event).await
    }

    async fn save(&self, position: &str) -> Result<(), Failure> {
        crate::cursor::save(&self.app.db, &process_id(self.engine.process.name()), position).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Instant;

    use tokio::sync::Notify;

    use super::*;

    const FAST: Pace = Pace { first: Duration::from_millis(1), max: Duration::from_millis(4) };
    const TRIES: usize = DETERMINISTIC_ATTEMPTS;

    async fn until(limit: Duration, done: impl Fn() -> bool) -> bool {
        let start = Instant::now();
        while start.elapsed() < limit {
            if done() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        done()
    }

    /// Opens arm `remind` at `due` and emit `notify` when `n` is set; renewals emit `notify`; the timer emits `reminded`.
    struct Watch;

    impl Process for Watch {
        fn name(&self) -> &'static str {
            "watch"
        }
        fn handles(&self, ty: &str) -> bool {
            matches!(ty, "opened" | "renewed" | "broken" | "exploding")
        }
        fn starts(&self, ty: &str) -> bool {
            matches!(ty, "opened" | "broken")
        }
        fn key(&self, data: &Value) -> Option<String> {
            data["id"].as_str().map(str::to_owned)
        }
        fn initial(&self, key: &str) -> Value {
            json!({ "id": key })
        }
        fn react(&self, trigger: &Trigger, state: &Value, _: DateTime<Utc>) -> Result<Option<Outcome>, String> {
            let (arm, emit) = match trigger {
                Trigger::Event { ty: "opened", data } => (vec![("remind", at(&data["due"]))], vec![("notify", data["n"].clone())]),
                Trigger::Event { ty: "renewed", data } => (vec![], vec![("notify", data["n"].clone())]),
                Trigger::Event { ty: "broken", data } if data["fixed"] != json!(true) => return Err("no such property".into()),
                Trigger::Event { ty: "broken", .. } => (vec![], vec![("notify", json!("fixed"))]),
                Trigger::Event { ty: "exploding", .. } => panic!("index out of bounds"),
                Trigger::Timer("remind") => (vec![], vec![("reminded", state.clone())]),
                _ => return Ok(None),
            };
            Ok(Some(Outcome { applies: true, state: state.clone(), cancel: vec![], arm, emit }))
        }
        fn ends(&self, _: &Value) -> bool {
            false
        }
        async fn dispatch(&self, _: &AppState, _: &str, _: &str, _: Value) -> Dispatch {
            Dispatch::Rejected("the tests dispatch through their host".into())
        }
    }

    /// What `/health` would say of a halted instance: the command id, the error, the attempts.
    type Report = (Option<String>, String, i64);

    /// Instances and inboxes in memory with the Mongo writes' semantics.
    #[derive(Default)]
    struct Memory {
        rows: Mutex<HashMap<String, Instance>>,
        inbox: Mutex<Vec<Parked>>,
        sent: Mutex<Vec<(String, Instant)>>,
        /// Keys whose commands fail on infrastructure, every time.
        failing: Mutex<HashSet<String>>,
        /// Keys whose commands fail for another reason than a lost race or an outage, every time.
        broken: Mutex<HashSet<String>>,
        /// Keys whose dispatch panics.
        panicking: Mutex<HashSet<String>>,
        /// Keys whose commands the write side answers with this error code, every time.
        answers: Mutex<HashMap<String, &'static str>>,
        tries: Mutex<HashMap<String, usize>>,
        reported: Mutex<Vec<(String, Report)>>,
        /// Command ids that wait for `gate` before they are accepted.
        gated: Mutex<HashSet<String>>,
        gate: Notify,
        started: AtomicUsize,
    }

    impl Memory {
        fn attempts(&self, id: &str) -> usize {
            self.tries.lock().unwrap().get(id).copied().unwrap_or_default()
        }
        fn sent(&self) -> Vec<String> {
            self.sent.lock().unwrap().iter().map(|(id, _)| id.clone()).collect()
        }
        fn outbox(&self, key: &str) -> Vec<String> {
            self.rows.lock().unwrap().get(key).map(|i| i.outbox.iter().map(|o| o.id.clone()).collect()).unwrap_or_default()
        }
        fn reported(&self, key: &str) -> Option<Report> {
            self.reported.lock().unwrap().iter().find(|r| r.0 == key).map(|r| r.1.clone())
        }
        fn waiting(&self, key: &str) -> Vec<i64> {
            self.inbox.lock().unwrap().iter().filter(|p| p.instance == key).map(|p| p.position).collect()
        }
        /// What `ops retry-instance` writes.
        fn lift(&self, key: &str) {
            let mut rows = self.rows.lock().unwrap();
            let row = rows.get_mut(key).unwrap();
            (row.halted, row.halt, row.halted_on, row.strikes, row.failures, row.failing_step) = (false, None, None, None, 0, None);
        }
    }

    impl Host for Memory {
        async fn load(&self, key: &str) -> Result<Option<Instance>, Failure> {
            Ok(self.rows.lock().unwrap().get(key).cloned())
        }
        async fn commit(&self, instance: &Instance, append: &[Outgoing]) -> Result<(), Failure> {
            let mut rows = self.rows.lock().unwrap();
            let before = rows.get(&instance.key).cloned().unwrap_or_default();
            if before.halted {
                return Err(Failure::transient("the instance halted meanwhile"));
            }
            let mut next = Instance { outbox: before.outbox, strikes: before.strikes, parked: before.parked, ..instance.clone() };
            next.outbox.extend_from_slice(append);
            rows.insert(instance.key.clone(), next);
            Ok(())
        }
        async fn remove(&self, key: &str, id: &str) -> Result<(), Failure> {
            if let Some(instance) = self.rows.lock().unwrap().get_mut(key) {
                instance.outbox.retain(|o| o.id != id);
                if instance.strikes.as_ref().is_some_and(|s| s.command == id) {
                    instance.strikes = None;
                }
            }
            Ok(())
        }
        async fn strike(&self, key: &str, id: &str) -> Result<i64, Failure> {
            let mut rows = self.rows.lock().unwrap();
            let row = rows.get_mut(key).unwrap();
            let strikes = row.strikes.get_or_insert(Strikes { command: id.to_owned(), count: 0 });
            if strikes.command != id {
                *strikes = Strikes { command: id.to_owned(), count: 0 };
            }
            strikes.count += 1;
            Ok(strikes.count)
        }
        async fn halt(&self, key: &str, halt: &Halt) -> Result<(), Failure> {
            let mut rows = self.rows.lock().unwrap();
            let row = rows.get_mut(key).unwrap();
            (row.halted, row.halt) = (true, Some(halt.clone()));
            Ok(())
        }
        async fn park(&self, parked: &Parked) -> Result<(), Failure> {
            self.rows.lock().unwrap().entry(parked.instance.clone()).or_default().parked = true;
            let mut inbox = self.inbox.lock().unwrap();
            inbox.retain(|p| p.id != parked.id);
            inbox.push(parked.clone());
            Ok(())
        }
        async fn parked(&self, key: &str) -> Result<Vec<Parked>, Failure> {
            let mut found: Vec<Parked> = self.inbox.lock().unwrap().iter().filter(|p| p.instance == key).cloned().collect();
            found.sort_by_key(|p| p.position);
            Ok(found)
        }
        async fn unpark(&self, parked: &Parked) -> Result<(), Failure> {
            self.inbox.lock().unwrap().retain(|p| p.id != parked.id);
            Ok(())
        }
        async fn settle(&self, key: &str) -> Result<(), Failure> {
            if let Some(row) = self.rows.lock().unwrap().get_mut(key) {
                row.parked = false;
            }
            Ok(())
        }
        async fn due(&self, now: i64) -> Result<Vec<String>, Failure> {
            let rows = self.rows.lock().unwrap();
            Ok(rows.values().filter(|i| !i.retired && !i.halted && i.timers.iter().any(|t| t.due <= now)).map(|i| i.key.clone()).collect())
        }
        async fn settle_next_due(&self) -> Result<(), Failure> {
            Ok(())
        }
        async fn next_due(&self, now: i64) -> Result<Option<i64>, Failure> {
            let rows = self.rows.lock().unwrap();
            Ok(rows.values().filter(|i| !i.retired && !i.halted).flat_map(|i| i.timers.iter().map(|t| t.due)).filter(|due| *due > now).min())
        }
        async fn waiting(&self) -> Result<(Vec<String>, Vec<String>), Failure> {
            let rows = self.rows.lock().unwrap();
            let sending = rows.values().filter(|i| !i.halted && !i.outbox.is_empty()).map(|i| i.key.clone()).collect();
            let draining = rows.values().filter(|i| !i.halted && i.parked).map(|i| i.key.clone()).collect();
            Ok((sending, draining))
        }
        fn report(&self, entry: Value) {
            let report = (entry["command"]["id"].as_str().map(str::to_owned), entry["error"].as_str().unwrap_or_default().to_owned(), entry["attempts"].as_i64().unwrap_or_default());
            self.reported.lock().unwrap().push((entry["instance"].as_str().unwrap_or_default().to_owned(), report));
        }
        async fn dispatch(&self, _: &str, id: &str, _: Value) -> Dispatch {
            self.started.fetch_add(1, Ordering::SeqCst);
            *self.tries.lock().unwrap().entry(id.to_owned()).or_default() += 1;
            let key = id.split(':').nth(1).unwrap_or_default().to_owned();
            let failing = self.failing.lock().unwrap().contains(&key);
            if failing {
                return Dispatch::Failed { why: "store unreachable".into(), transient: true };
            }
            let broken = self.broken.lock().unwrap().contains(&key);
            if broken {
                return Dispatch::Failed { why: "internal error".into(), transient: false };
            }
            let answer = self.answers.lock().unwrap().get(&key).copied();
            if let Some(code) = answer {
                return Dispatch::of(Err(crate::error::ApiError::conflict(code, &[("errorCode", code)])));
            }
            let panicking = self.panicking.lock().unwrap().contains(&key);
            assert!(!panicking, "no such command field");
            let gated = self.gated.lock().unwrap().contains(id);
            if gated {
                self.gate.notified().await;
            }
            self.sent.lock().unwrap().push((id.to_owned(), Instant::now()));
            Dispatch::Done
        }
    }

    type TestEngine = Arc<Engine<Watch, Memory>>;

    fn engine(host: Memory, pace: Pace, tick: Duration) -> TestEngine {
        let engine = Arc::new(Engine::new(Arc::new(Watch), host, pace, tick));
        tokio::spawn(engine.clone().tick());
        engine
    }

    async fn apply(engine: &TestEngine, ty: &'static str, data: Value, position: i64) -> Result<(), Failure> {
        let key = data["id"].as_str().unwrap().to_owned();
        let e = engine.clone();
        let step = engine.lanes.queue(&key, async move {
            let id = position.to_string();
            e.handle(&core::Event { id: &id, ty, data: &data, position, time: Utc::now() }).await
        });
        // A step that waits for a dispatch fails here instead of hanging the test.
        tokio::time::timeout(Duration::from_secs(2), step).await.unwrap_or_else(|_| Err(Failure::fatal("the step did not finish")))
    }

    fn in_ms(ms: i64) -> String {
        (Utc::now() + chrono::TimeDelta::milliseconds(ms)).to_rfc3339()
    }

    #[test]
    fn the_core_decides_without_a_store_and_ids_are_the_same_on_every_replay() {
        let event = core::Event { id: "7", ty: "opened", data: &json!({ "id": "a", "due": null, "n": 1 }), position: 7, time: Utc::now() };
        let Step::Commit { instance, append } = core::on_event(&Watch, None, "a", &event) else { panic!("a start event begins an instance") };
        assert_eq!((instance.position, append[0].id.as_str()), (7, "watch:a:7:0"));
        assert_eq!(core::outbox_id("watch", "a", "7", 0), append[0].id);
        assert!(matches!(core::on_event(&Watch, Some(*instance.clone()), "a", &event), Step::Skip), "an applied event applies once");
        let halted = Instance { halted: true, ..*instance };
        assert!(matches!(core::on_event(&Watch, Some(halted), "a", &event), Step::Park), "a halted instance parks its events");
        assert_eq!(core::key(&Watch, "unrelated", &json!({ "id": "a" })), None);
    }

    #[tokio::test]
    async fn a_failing_dispatch_on_one_instance_does_not_delay_a_due_timer_on_another() {
        let host = Memory::default();
        host.failing.lock().unwrap().insert("a".into());
        let slow = Pace { first: Duration::from_secs(2), max: Duration::from_secs(2) };
        let engine = engine(host, slow, Duration::from_millis(10));
        apply(&engine, "opened", json!({ "id": "a", "due": in_ms(3_600_000), "n": 1 }), 1).await.unwrap();
        assert!(until(Duration::from_secs(1), || engine.host.started.load(Ordering::SeqCst) >= 1).await);
        apply(&engine, "opened", json!({ "id": "b", "due": in_ms(80), "n": null }), 2).await.unwrap();
        let reminded = "watch:b:b:2:remind:0".to_owned();
        assert!(until(Duration::from_millis(600), || engine.host.sent().contains(&reminded)).await, "b's timer waited for a's dispatch");
        assert_eq!(engine.host.outbox("a"), ["watch:a:1:0"], "a's failed command stays in its outbox");
        assert!(engine.host.outbox("b").is_empty());
    }

    #[tokio::test]
    async fn at_most_eight_commands_are_in_flight_across_the_process_managers_of_a_worker() {
        let (first, second) = (Memory::default(), Memory::default());
        for n in 0..12 {
            first.gated.lock().unwrap().insert(format!("watch:a{n}:{n}:0"));
            second.gated.lock().unwrap().insert(format!("watch:b{n}:{n}:0"));
        }
        let shared = Arc::new(Semaphore::new(MAX_DISPATCHES));
        let wire = |host| {
            let engine = Arc::new(Engine { dispatches: shared.clone(), ..Engine::new(Arc::new(Watch), host, FAST, Duration::from_secs(60)) });
            tokio::spawn(engine.clone().tick());
            engine
        };
        let (a, b) = (wire(first), wire(second));
        for n in 0..12_i64 {
            apply(&a, "opened", json!({ "id": format!("a{n}"), "due": null, "n": 1 }), n).await.unwrap();
            apply(&b, "opened", json!({ "id": format!("b{n}"), "due": null, "n": 1 }), n).await.unwrap();
        }
        let started = || a.host.started.load(Ordering::SeqCst) + b.host.started.load(Ordering::SeqCst);
        assert!(until(Duration::from_secs(1), || started() == MAX_DISPATCHES).await, "{} started", started());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(started(), MAX_DISPATCHES, "more commands went out at once than the worker allows");
        for _ in 0..24 {
            a.host.gate.notify_waiters();
            b.host.gate.notify_waiters();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(until(Duration::from_secs(2), || a.host.sent().len() + b.host.sent().len() == 24).await, "{} sent", a.host.sent().len() + b.host.sent().len());
    }

    #[tokio::test]
    async fn an_outbox_append_racing_a_send_is_not_lost() {
        let host = Memory::default();
        host.gated.lock().unwrap().insert("watch:a:1:0".into());
        let engine = engine(host, FAST, Duration::from_secs(60));
        apply(&engine, "opened", json!({ "id": "a", "due": null, "n": 1 }), 1).await.unwrap();
        assert!(until(Duration::from_secs(1), || engine.host.started.load(Ordering::SeqCst) == 1).await);
        let stepped = tokio::time::timeout(Duration::from_millis(500), apply(&engine, "renewed", json!({ "id": "a", "n": 2 }), 2)).await;
        assert!(stepped.is_ok_and(|r| r.is_ok()), "the step waited for the dispatch");
        assert_eq!(engine.host.outbox("a"), ["watch:a:1:0", "watch:a:2:0"]);
        engine.host.gate.notify_one();
        assert!(until(Duration::from_secs(1), || engine.host.sent().len() == 2).await, "sent: {:?}", engine.host.sent());
        assert_eq!(engine.host.sent(), ["watch:a:1:0", "watch:a:2:0"]);
        assert!(until(Duration::from_secs(1), || engine.host.outbox("a").is_empty()).await);
    }

    #[tokio::test]
    async fn a_due_time_in_the_past_fires_at_once() {
        let engine = engine(Memory::default(), FAST, Duration::from_secs(60));
        apply(&engine, "opened", json!({ "id": "b", "due": in_ms(-3_600_000), "n": null }), 1).await.unwrap();
        assert!(until(Duration::from_millis(300), || !engine.host.sent().is_empty()).await);
        assert_eq!(engine.host.sent(), ["watch:b:b:1:remind:0"]);
        assert!(engine.host.rows.lock().unwrap()["b"].timers.is_empty(), "a firing disarms its timer");
    }

    #[tokio::test]
    async fn a_failing_reaction_halts_only_its_instance_keeps_its_timer_and_parks_its_events() {
        // A halted instance once let its events go by: they were lost for good.
        let engine = engine(Memory::default(), FAST, Duration::from_secs(60));
        apply(&engine, "opened", json!({ "id": "a", "due": in_ms(3_600_000), "n": null }), 1).await.unwrap();
        apply(&engine, "opened", json!({ "id": "b", "due": in_ms(3_600_000), "n": null }), 2).await.unwrap();
        for attempt in 1..=TRIES {
            let result = apply(&engine, "broken", json!({ "id": "a" }), 3).await;
            assert_eq!(result.is_ok(), attempt == TRIES, "attempt {attempt}");
        }
        apply(&engine, "renewed", json!({ "id": "b", "n": 5 }), 4).await.unwrap();
        apply(&engine, "renewed", json!({ "id": "a", "n": 6 }), 5).await.unwrap();
        let rows = engine.host.rows.lock().unwrap().clone();
        assert!(rows["a"].halted && rows["a"].timers.len() == 1);
        assert!(!rows["b"].halted && rows["b"].position == 4);
        assert_eq!(engine.host.reported("a"), Some((None, "no such property".to_owned(), TRIES as i64)));
        assert_eq!(rows["a"].halt.as_ref().unwrap().event, Some(Ref { id: "3".into(), ty: "broken".into() }));
        assert_eq!(engine.host.reported("b"), None);
        assert_eq!(engine.host.waiting("a"), [3, 5], "the failed event and the later one wait in order");
    }

    #[test]
    fn a_halted_instance_is_listed_in_the_health_shape_field_by_field() {
        let halted = |command: Option<Ref>, event: Option<Ref>| {
            let halt = Halt { command, event, error: "internal error".into(), attempts: 3, since: "2026-11-30T21:00:00Z".into() };
            Instance { key: "a".into(), halted: true, halt: Some(halt), ..Default::default() }.entry("watch")
        };
        let on_command = halted(Some(Ref { id: "watch:a:1:0".into(), ty: "notify".into() }), None);
        assert_eq!(
            on_command,
            json!({ "id": "pm_watch_1", "instance": "a", "command": { "id": "watch:a:1:0", "type": "notify" }, "error": "internal error", "attempts": 3, "since": "2026-11-30T21:00:00Z" })
        );
        let on_event = halted(None, Some(Ref { id: "7".into(), ty: "broken".into() }));
        assert_eq!(on_event["command"], Value::Null);
        assert_eq!(on_event["event"], json!({ "id": "7", "type": "broken" }));
    }

    #[tokio::test]
    async fn a_failure_on_an_instances_first_event_creates_its_record() {
        let engine = engine(Memory::default(), FAST, Duration::from_secs(60));
        let _ = apply(&engine, "broken", json!({ "id": "new" }), 1).await;
        let row = engine.host.rows.lock().unwrap().get("new").cloned().expect("the strike needs a record");
        assert_eq!((row.failures, row.halted), (1, false));
    }

    // Catches a step count shared by different steps: two timer failures plus one event failure halted the instance.
    #[tokio::test]
    async fn a_process_step_counts_only_its_own_failures_a_different_step_starts_again_at_one() {
        let engine = engine(Memory::default(), FAST, Duration::from_secs(60));
        let planted = Instance { key: "l1".into(), state: json!({ "id": "l1" }), failures: 2, failing_step: Some("timer:remind:a1".into()), ..Default::default() };
        engine.host.rows.lock().unwrap().insert("l1".into(), planted);
        for _ in 0..2 {
            let _ = apply(&engine, "broken", json!({ "id": "l1" }), 7).await;
        }
        let row = engine.host.rows.lock().unwrap().get("l1").cloned().unwrap();
        assert!(!row.halted, "the event halted on the failures of another step");
        assert_eq!((row.failures, row.failing_step.as_deref()), (2, Some("event:7")));
        apply(&engine, "broken", json!({ "id": "l1", "fixed": true }), 7).await.expect("the step goes through");
        let row = engine.host.rows.lock().unwrap().get("l1").cloned().unwrap();
        assert_eq!((row.halted, row.position, row.failures, row.failing_step), (false, 7, 0, None), "a step that went through clears the count");
    }

    #[tokio::test]
    async fn after_a_repair_the_inbox_applies_in_order_before_any_newer_event() {
        let engine = engine(Memory::default(), FAST, Duration::from_millis(5));
        apply(&engine, "opened", json!({ "id": "a", "due": null, "n": null }), 1).await.unwrap();
        for _ in 1..=TRIES {
            let _ = apply(&engine, "broken", json!({ "id": "a", "fixed": false }), 2).await;
        }
        apply(&engine, "renewed", json!({ "id": "a", "n": 3 }), 3).await.unwrap();
        // The fix: the parked event now decodes, and the repair CLI lifts the halt.
        engine.host.inbox.lock().unwrap().iter_mut().filter(|p| p.position == 2).for_each(|p| p.event.data["fixed"] = json!(true));
        engine.host.lift("a");
        assert!(until(Duration::from_secs(8), || engine.host.waiting("a").is_empty() && engine.host.sent().len() == 2).await, "sent {:?}", engine.host.sent());
        assert_eq!(engine.host.sent(), ["watch:a:2:0", "watch:a:3:0"]);
        apply(&engine, "renewed", json!({ "id": "a", "n": 4 }), 4).await.unwrap();
        assert!(until(Duration::from_secs(1), || engine.host.sent().len() == 3).await);
        assert!(!engine.host.rows.lock().unwrap()["a"].parked, "a drained inbox lets newer events apply directly");
    }

    #[tokio::test]
    async fn a_panicking_reaction_counts_like_a_failing_one_and_halts_only_its_instance() {
        let engine = engine(Memory::default(), FAST, Duration::from_secs(60));
        apply(&engine, "opened", json!({ "id": "a", "due": null, "n": null }), 1).await.unwrap();
        for attempt in 1..=TRIES {
            let result = apply(&engine, "exploding", json!({ "id": "a" }), 2).await;
            assert_eq!(result.is_ok(), attempt == TRIES, "attempt {attempt}");
        }
        assert!(engine.host.rows.lock().unwrap()["a"].halted);
        assert_eq!(engine.host.reported("a"), Some((None, "panicked: index out of bounds".to_owned(), TRIES as i64)));
    }

    #[tokio::test]
    async fn a_command_that_keeps_failing_for_real_halts_its_instance_and_nothing_behind_it_goes_out() {
        let host = Memory::default();
        host.broken.lock().unwrap().insert("a".into());
        let engine = engine(host, FAST, Duration::from_millis(1));
        apply(&engine, "opened", json!({ "id": "a", "due": null, "n": 1 }), 1).await.unwrap();
        apply(&engine, "renewed", json!({ "id": "a", "n": 2 }), 2).await.unwrap();
        assert!(until(Duration::from_secs(2), || engine.host.reported("a").is_some()).await, "the instance never halted");
        assert_eq!(engine.host.reported("a"), Some((Some("watch:a:1:0".to_owned()), "internal error".to_owned(), TRIES as i64)));
        let halt = engine.host.rows.lock().unwrap()["a"].halt.clone().unwrap();
        assert_eq!(halt.command, Some(Ref { id: "watch:a:1:0".into(), ty: "notify".into() }));
        // Sweeps and later steps must not start the halted sender again; later events wait in the inbox.
        apply(&engine, "renewed", json!({ "id": "a", "n": 3 }), 3).await.unwrap();
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(engine.host.started.load(Ordering::SeqCst), TRIES, "the halted command was tried again");
        assert!(engine.host.sent().is_empty(), "a command went out past the failed one: {:?}", engine.host.sent());
        assert_eq!(engine.host.outbox("a"), ["watch:a:1:0", "watch:a:2:0"]);
        assert_eq!(engine.host.waiting("a"), [3]);
        apply(&engine, "opened", json!({ "id": "b", "due": null, "n": 1 }), 4).await.unwrap();
        assert!(until(Duration::from_secs(1), || engine.host.sent() == ["watch:b:4:0"]).await);
        assert_eq!(engine.host.reported("b"), None);
    }

    #[tokio::test]
    async fn the_strikes_of_a_command_are_stored_so_a_restart_does_not_start_them_over() {
        // Strikes once lived in the sender's memory: a restart loop never halted a command that always fails.
        let host = Memory::default();
        host.broken.lock().unwrap().insert("a".into());
        let first = engine(host, Pace { first: Duration::from_secs(60), max: Duration::from_secs(60) }, Duration::from_secs(60));
        apply(&first, "opened", json!({ "id": "a", "due": null, "n": 1 }), 1).await.unwrap();
        assert!(until(Duration::from_secs(1), || first.host.started.load(Ordering::SeqCst) == 1).await);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(first.host.rows.lock().unwrap()["a"].strikes, Some(Strikes { command: "watch:a:1:0".into(), count: 1 }));
    }

    #[tokio::test]
    async fn a_later_event_of_the_instance_keeps_the_strikes_of_a_command_still_failing() {
        let host = Memory::default();
        host.broken.lock().unwrap().insert("a".into());
        let engine = engine(host, Pace { first: Duration::from_secs(60), max: Duration::from_secs(60) }, Duration::from_secs(60));
        apply(&engine, "opened", json!({ "id": "a", "due": null, "n": 1 }), 1).await.unwrap();
        assert!(until(Duration::from_secs(1), || engine.host.rows.lock().unwrap()["a"].strikes.is_some()).await);
        engine.host.rows.lock().unwrap().get_mut("a").unwrap().strikes = Some(Strikes { command: "watch:a:1:0".into(), count: 2 });
        apply(&engine, "renewed", json!({ "id": "a", "n": 2 }), 2).await.unwrap();
        // Only the command's own success or `ops retry-instance` clears its count, so the next failure is the third.
        assert_eq!(engine.host.rows.lock().unwrap()["a"].strikes, Some(Strikes { command: "watch:a:1:0".into(), count: 2 }));
        assert_eq!(engine.host.outbox("a"), ["watch:a:1:0", "watch:a:2:0"]);
    }

    #[tokio::test]
    async fn a_lost_race_or_an_outage_never_counts_towards_the_halt_of_the_sending() {
        let host = Memory::default();
        host.failing.lock().unwrap().insert("a".into());
        let engine = engine(host, FAST, Duration::from_secs(60));
        apply(&engine, "opened", json!({ "id": "a", "due": null, "n": 1 }), 1).await.unwrap();
        assert!(until(Duration::from_secs(2), || engine.host.started.load(Ordering::SeqCst) > 3 * TRIES).await);
        assert_eq!(engine.host.reported("a"), None);
        assert_eq!(engine.host.rows.lock().unwrap()["a"].strikes, None, "a transient failure writes no strike");
        engine.host.failing.lock().unwrap().clear();
        assert!(until(Duration::from_secs(1), || engine.host.sent() == ["watch:a:1:0"]).await);
        assert!(until(Duration::from_secs(1), || engine.host.outbox("a").is_empty()).await);
    }

    #[tokio::test]
    async fn a_domain_refusal_is_sent_once_a_wrong_command_three_times_and_a_lost_race_until_it_lands() {
        let host = Memory::default();
        host.answers.lock().unwrap().extend([("a".to_owned(), "ILLEGAL_TRANSITION"), ("b".to_owned(), "SUBJECT_NOT_PRISTINE"), ("c".to_owned(), "CONCURRENCY_CONFLICT")]);
        let engine = engine(host, FAST, Duration::from_secs(60));
        for (position, key) in [(1, "a"), (2, "b"), (3, "c")] {
            apply(&engine, "opened", json!({ "id": key, "due": null, "n": 1 }), position).await.unwrap();
        }
        assert!(until(Duration::from_secs(2), || engine.host.reported("b").is_some() && engine.host.outbox("a").is_empty()).await);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let sends = |id: &str| engine.host.attempts(id);
        assert_eq!((sends("watch:a:1:0"), sends("watch:b:2:0")), (1, TRIES), "a refusal is final, a wrong command halts after three sends");
        let (command, _, attempts) = engine.host.reported("b").unwrap();
        assert_eq!((command.as_deref(), attempts), (Some("watch:b:2:0"), TRIES as i64), "the halt names the command");
        assert_eq!(engine.host.reported("a"), None);
        assert!(sends("watch:c:3:0") > TRIES, "a lost race is retried and never counts");
        assert_eq!((engine.host.reported("c"), engine.host.rows.lock().unwrap()["c"].strikes.clone()), (None, None));
    }

    #[tokio::test]
    async fn a_panicking_dispatch_counts_as_a_real_failure_and_keeps_the_command() {
        let host = Memory::default();
        host.panicking.lock().unwrap().insert("a".into());
        let engine = engine(host, FAST, Duration::from_secs(60));
        apply(&engine, "opened", json!({ "id": "a", "due": null, "n": 1 }), 1).await.unwrap();
        assert!(until(Duration::from_secs(2), || engine.host.reported("a").is_some()).await, "the instance never halted");
        assert_eq!(engine.host.reported("a"), Some((Some("watch:a:1:0".to_owned()), "panicked: no such command field".to_owned(), TRIES as i64)));
        assert_eq!(engine.host.outbox("a"), ["watch:a:1:0"]);
    }

    #[test]
    fn a_halted_instance_has_the_family_health_shape() {
        let halt = Halt { command: Some(Ref { id: "loan-watch:l-1:7:0".into(), ty: "charge-fine".into() }), event: None, error: "boom".into(), attempts: 3, since: "2026-11-30T00:00:00Z".into() };
        let entry = Instance { key: "l-1".into(), halted: true, halt: Some(halt), ..Default::default() }.entry("loan-watch");
        let keys: Vec<&str> = entry.as_object().unwrap().keys().map(String::as_str).collect();
        assert_eq!(keys, ["id", "instance", "command", "error", "attempts", "since"]);
        assert_eq!((&entry["id"], &entry["command"]), (&json!("pm_loan_watch_1"), &json!({ "id": "loan-watch:l-1:7:0", "type": "charge-fine" })));
        let old = Instance { key: "l-2".into(), halted: true, halted_on: Some("no such property".into()), ..Default::default() }.entry("loan-watch");
        assert_eq!((&old["command"], &old["error"], &old["attempts"]), (&Value::Null, &json!("no such property"), &json!(3)));
    }

    #[tokio::test]
    async fn an_older_halt_record_on_the_real_store_names_its_head_command_and_can_be_skipped() {
        let Ok(url) = std::env::var("STORE_TEST_MONGODB_URL") else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("process_test_{}", uuid::Uuid::new_v4().simple()));
        let rows = db.collection::<Document>(&instances("loan-watch"));
        // Records of earlier releases: a bare flag, and a flag with the error text only.
        let head = doc! { "id": "loan-watch:a:7:0", "command": "charge-fine", "data": { "loanId": "a" } };
        rows.insert_one(doc! { "_id": "a", "state": {}, "position": 7_i64, "timers": [], "retired": false, "halted": true, "outbox": [head.clone()] }).await.unwrap();
        rows.insert_one(doc! { "_id": "b", "state": {}, "position": 8_i64, "halted": true, "halted_on": "refused", "outbox": [] }).await.unwrap();
        let mut entries = halted_instances(&db, "loan-watch", None).await.unwrap();
        entries.sort_by_key(|e| e["instance"].as_str().unwrap_or_default().to_owned());
        assert_eq!(entries[0]["command"], json!({ "id": "loan-watch:a:7:0", "type": "charge-fine" }), "{entries:?}");
        assert_eq!((&entries[0]["error"], &entries[0]["attempts"]), (&json!("unknown"), &json!(3)));
        assert!(chrono::DateTime::parse_from_rfc3339(entries[0]["since"].as_str().unwrap_or_default()).is_ok(), "{entries:?}");
        assert_eq!((&entries[1]["command"], &entries[1]["error"]), (&Value::Null, &json!("refused")));
        skip_instance(&db, "loan-watch", "a", "loan-watch:a:7:0").await.expect("the operator can name the head command");
        let read = db.collection::<Instance>(&instances("loan-watch")).find_one(doc! { "_id": "a" }).await.unwrap().unwrap();
        assert_eq!((read.halted, read.outbox.len()), (false, 0));
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn after_a_repair_on_the_real_store_the_worker_reads_the_instance_and_sends_again() {
        // The repair once removed a field every record needs, so the worker could not read the instance again.
        let Ok(url) = std::env::var("STORE_TEST_MONGODB_URL") else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("process_test_{}", uuid::Uuid::new_v4().simple()));
        let rows = db.collection::<Instance>(&instances("loan-watch"));
        let fine = Outgoing { id: "loan-watch:a:7:0".into(), command: "charge-fine".into(), data: json!({ "loanId": "a" }) };
        let shelve = Outgoing { id: "loan-watch:a:9:0".into(), command: "shelve-copy".into(), data: json!({ "copyId": "c" }) };
        let halt = |error: &str| Halt { command: Some(Ref { id: fine.id.clone(), ty: fine.command.clone() }), event: None, error: error.into(), attempts: 3, since: Utc::now().to_rfc3339() };
        let halted = Instance { key: "a".into(), halted: true, failures: 2, outbox: vec![fine.clone(), shelve.clone()], halt: Some(halt("refused")), strikes: Some(Strikes { command: fine.id.clone(), count: 3 }), ..Default::default() };
        rows.insert_one(&halted).await.unwrap();
        let sendable = doc! { "halted": { "$ne": true }, "outbox.0": { "$exists": true } };

        retry_instance(&db, "loan-watch", "a").await.unwrap();
        let read = rows.find_one(doc! { "_id": "a" }).await.expect("the worker cannot read the retried instance").unwrap();
        assert_eq!((read.halted, read.failures, read.strikes, read.halt), (false, 0, None, None));
        assert_eq!(read.outbox, [fine.clone(), shelve.clone()], "a retry sends the failed command again");
        let raw = db.collection::<Document>(&instances("loan-watch")).find_one(doc! { "_id": "a" }).await.unwrap().unwrap();
        for absent in ["failures", "stepFailures", "failingStep"] {
            assert!(!raw.contains_key(absent), "a repair unsets {absent}: {raw:?}");
        }
        assert_eq!(db.collection::<Document>(&instances("loan-watch")).count_documents(sendable.clone()).await.unwrap(), 1, "the sweep finds the retried outbox");

        let set = doc! { "$set": { "halted": true, "halt": mongodb::bson::to_bson(&halt("refused again")).unwrap() } };
        db.collection::<Document>(&instances("loan-watch")).update_one(doc! { "_id": "a" }, set).await.unwrap();
        skip_instance(&db, "loan-watch", "a", &fine.id).await.unwrap();
        let read = rows.find_one(doc! { "_id": "a" }).await.expect("the worker cannot read the skipped instance").unwrap();
        assert_eq!((read.halted, read.outbox), (false, vec![shelve]), "a skip drops only the command it names");
        db.drop().await.unwrap();
    }

    /// The inbox entry has the family's shape, an entry of the earlier shape still counts, and a skip of the
    /// event an instance halted on drops its entry by `<instance>:<event id>`.
    #[tokio::test]
    async fn the_inbox_entry_has_the_family_shape_on_the_real_store() {
        let Ok(url) = std::env::var("STORE_TEST_MONGODB_URL") else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("process_test_{}", uuid::Uuid::new_v4().simple()));
        let data = json!({ "id": "a" });
        let time = Utc::now();
        let parked = Parked::of("a", &core::Event { id: "e12", ty: "broken", data: &data, position: 12, time });
        let raw = mongodb::bson::to_document(&parked).unwrap();
        assert_eq!(raw.keys().map(String::as_str).collect::<Vec<_>>(), ["_id", "instance", "position", "event"]);
        assert_eq!((raw.get_str("_id").unwrap(), raw.get_document("event").unwrap().get_str("type").unwrap()), ("a:e12", "broken"));
        let entries = db.collection::<Parked>(&inbox("loan-watch"));
        entries.insert_one(&parked).await.unwrap();
        let earlier = doc! { "_id": "a:13", "key": "a", "position": 13_i64, "event": "13", "type": "broken", "data": { "id": "a" }, "time": time.timestamp_millis() };
        db.collection::<Document>(&inbox("loan-watch")).insert_one(earlier).await.unwrap();
        let halt = Halt { command: None, event: Some(Ref { id: "e12".into(), ty: "broken".into() }), error: "e".into(), attempts: 3, since: core::iso(0) };
        let halted = Instance { key: "a".into(), halted: true, halt: Some(halt), parked: true, ..Default::default() };
        db.collection::<Instance>(&instances("loan-watch")).insert_one(&halted).await.unwrap();
        let skipped = skip_instance(&db, "loan-watch", "a", "e12").await.unwrap();
        assert_eq!(skipped["inbox"], json!(1), "the skipped event left the inbox, the earlier-shaped entry stays: {skipped}");
        let left = entries.find_one(doc! {}).await.unwrap().unwrap();
        assert_eq!((left.instance.as_str(), left.event.id.as_str(), left.position), ("a", "13", 13));
        db.drop().await.unwrap();
    }

    /// Seven timers at odd offsets each fire within 120 ms of their due time: a poll every 250 ms
    /// lands 0..250 ms late, so seven in a row inside 120 ms rule it out.
    #[tokio::test]
    async fn timers_fire_at_their_due_time_not_on_the_next_poll() {
        let engine = engine(Memory::default(), FAST, TICK);
        let mut due = Vec::new();
        for i in 0..7_i64 {
            let key = format!("w{i}");
            let offset = Duration::from_millis(600 + 97 * u64::try_from(i).unwrap());
            due.push((format!("watch:{key}:{key}:{}:remind:0", i + 1), Instant::now() + offset));
            apply(&engine, "opened", json!({ "id": key, "due": in_ms(600 + 97 * i), "n": null }), i + 1).await.unwrap();
        }
        assert!(until(Duration::from_secs(3), || engine.host.sent().len() == 7).await, "not every timer fired: {:?}", engine.host.sent());
        let sent = engine.host.sent.lock().unwrap().clone();
        let lates: Vec<u128> = due.iter().map(|(id, at)| sent.iter().find(|(s, _)| s == id).unwrap().1.saturating_duration_since(*at).as_millis()).collect();
        assert!(lates.iter().all(|late| *late <= 120), "a timer fired more than 120 ms after its due time: {lates:?}");
    }

    /// A record another worker wrote, which this engine never committed, still fires on the safety poll.
    #[tokio::test]
    async fn a_timer_another_worker_wrote_fires_on_the_safety_poll() {
        let engine = engine(Memory::default(), FAST, TICK);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let event = core::Event { id: "1", ty: "opened", data: &json!({ "id": "f", "due": in_ms(300), "n": null }), position: 1, time: Utc::now() };
        let Step::Commit { instance, .. } = core::on_event(&Watch, None, "f", &event) else { panic!("a start event begins an instance") };
        engine.host.rows.lock().unwrap().insert("f".into(), *instance);
        assert!(until(Duration::from_secs(6), || engine.host.sent().contains(&"watch:f:f:1:remind:0".to_owned())).await);
    }

    /// An outbox another worker or a repair left goes out on the next poll, not after many of them.
    #[tokio::test]
    async fn an_outbox_left_behind_goes_out_on_the_next_poll() {
        let engine = engine(Memory::default(), FAST, TICK);
        tokio::time::sleep(Duration::from_millis(50)).await;
        let event = core::Event { id: "1", ty: "opened", data: &json!({ "id": "o", "due": null, "n": 1 }), position: 1, time: Utc::now() };
        let Step::Commit { instance, append } = core::on_event(&Watch, None, "o", &event) else { panic!("a start event begins an instance") };
        engine.host.rows.lock().unwrap().insert("o".into(), Instance { outbox: append, ..*instance });
        assert!(until(TICK * 3, || engine.host.sent().contains(&"watch:o:1:0".to_owned())).await, "sent: {:?}", engine.host.sent());
    }

    /// A record of an older release lacks `retired` and `halted`: its due timer is found all the same.
    #[tokio::test]
    async fn an_older_record_without_retired_or_halted_is_due_on_the_real_store() {
        use futures::TryStreamExt;
        let Ok(url) = std::env::var("STORE_TEST_MONGODB_URL") else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("process_test_{}", uuid::Uuid::new_v4().simple()));
        let rows = db.collection::<Document>(&instances("loan-watch"));
        let now = Utc::now().timestamp_millis();
        rows.insert_one(doc! { "_id": "timed", "state": {}, "position": 3_i64, "timers": [{ "name": "remind", "arming": "a1", "due": now - 1000 }] }).await.unwrap();
        rows.insert_one(doc! { "_id": "halted", "state": {}, "halted": true, "timers": [{ "name": "remind", "arming": "a2", "due": now - 1000 }] }).await.unwrap();
        settle_next_due(&db, "loan-watch").await.unwrap();
        let due: Vec<Document> = rows.find(due_filter(now)).await.unwrap().try_collect().await.unwrap();
        assert_eq!(due.iter().map(|d| d.get_str("_id").unwrap()).collect::<Vec<_>>(), ["timed"]);
        rows.insert_one(doc! { "_id": "later", "state": {}, "timers": [{ "name": "remind", "arming": "a3", "due": now + 9000 }, { "name": "r2", "arming": "a4", "due": now + 600 }] }).await.unwrap();
        rows.insert_one(doc! { "_id": "stuck", "state": {}, "halted": { "error": "x" }, "timers": { "remind": { "armingId": "a5", "due": core::iso(now + 100) } }, "nextDue": core::iso(now + 100) }).await.unwrap();
        settle_next_due(&db, "loan-watch").await.unwrap();
        assert_eq!(next_due(&rows, now).await.unwrap(), Some(now + 600), "the wake arms to the earliest live timer still ahead");
        let read = db.collection::<Instance>(&instances("loan-watch")).find_one(doc! { "_id": "timed" }).await.unwrap().unwrap();
        assert_eq!((read.position, read.halted, read.retired, read.timers.len()), (3, false, false, 1), "the older record reads as a live instance");
        db.drop().await.unwrap();
    }

    /// The instance document has the family's shape (1001 M11 `InstanceDoc`), so a record the
    /// family writes is read here and the other way round; a bare `{_id, state}` reads as fresh.
    #[tokio::test]
    async fn the_instance_document_has_the_family_shape_on_the_real_store() {
        let Ok(url) = std::env::var("STORE_TEST_MONGODB_URL") else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("process_test_{}", uuid::Uuid::new_v4().simple()));
        let rows = db.collection::<Instance>(&instances("loan-watch"));
        let fine = Outgoing { id: "loan-watch:a:7:0".into(), command: "charge-fine".into(), data: json!({ "loanId": "a" }) };
        let armed = core::Armed { name: "remind".into(), arming: "a:7:remind".into(), due: 1_764_547_200_000 };
        let instance = Instance { key: "a".into(), state: json!({ "loanId": "a" }), position: 7, timers: vec![armed], outbox: vec![fine.clone()], strikes: Some(Strikes { command: fine.id.clone(), count: 2 }), failures: 1, failing_step: Some("event:7".into()), ..Default::default() };
        rows.insert_one(&instance).await.unwrap();
        let raw = db.collection::<Document>(&instances("loan-watch")).find_one(doc! { "_id": "a" }).await.unwrap().unwrap();
        let keys: Vec<&str> = raw.keys().map(String::as_str).collect();
        assert_eq!(keys, ["_id", "state", "position", "retired", "retiredAt", "timers", "nextDue", "outbox", "halted", "failures", "stepFailures", "failingStep"]);
        assert_eq!((raw.get_i64("stepFailures").unwrap(), raw.get_str("failingStep").unwrap()), (1, "event:7"));
        // Counts, their step and the inbox flag are absent when none.
        rows.insert_one(&Instance { key: "calm".into(), state: json!({}), ..Default::default() }).await.unwrap();
        let calm = db.collection::<Document>(&instances("loan-watch")).find_one(doc! { "_id": "calm" }).await.unwrap().unwrap();
        for absent in ["failures", "stepFailures", "failingStep", "parked"] {
            assert!(!calm.contains_key(absent), "{absent} written on a calm instance: {calm:?}");
        }
        assert_eq!(raw.get_document("timers").unwrap().get_document("remind").unwrap(), &doc! { "armingId": "a:7:remind", "due": "2025-12-01T00:00:00.000Z" });
        assert_eq!((raw.get_str("nextDue").unwrap(), raw.get("halted"), raw.get_i64("failures").unwrap()), ("2025-12-01T00:00:00.000Z", Some(&Bson::Null), 2));
        assert_eq!(raw.get_array("outbox").unwrap()[0].as_document().unwrap().get_str("type").unwrap(), "charge-fine");
        assert_eq!(rows.find_one(doc! { "_id": "a" }).await.unwrap().unwrap(), instance, "the document reads back as the instance");

        let planted = doc! { "_id": "p", "state": {}, "position": 0, "retired": false, "retiredAt": null, "timers": {}, "nextDue": null, "outbox": [],
            "halted": { "error": "planted", "command": null, "event": null, "attempts": 3, "since": "2026-12-01T00:00:00.000Z" }, "parked": false };
        db.collection::<Document>(&instances("loan-watch")).insert_many([planted, doc! { "_id": "bare", "state": { "loanId": "bare" } }]).await.unwrap();
        let entries = halted_instances(&db, "loan-watch", None).await.unwrap();
        assert_eq!((entries.len(), &entries[0]["instance"], &entries[0]["error"], &entries[0]["attempts"]), (1, &json!("p"), &json!("planted"), &json!(3)));
        let bare = rows.find_one(doc! { "_id": "bare" }).await.unwrap().unwrap();
        assert_eq!((bare.position, bare.halted, bare.timers.len(), bare.outbox.len()), (-1, false, 0, 0), "a bare record reads as a fresh instance");
        db.drop().await.unwrap();
    }

    // EventSourcingDB numbers the first event of an empty store 0: an instance that applied no event has
    // position -1, so event 0 is applied on its retry, in the loop or after a repair.
    #[tokio::test]
    async fn a_process_instance_that_applied_no_event_has_position_minus_one_and_event_0_is_applied_on_its_retry() {
        let engine = engine(Memory::default(), FAST, Duration::from_millis(5));
        let _ = apply(&engine, "broken", json!({ "id": "once" }), 0).await;
        let row = engine.host.rows.lock().unwrap()["once"].clone();
        assert_eq!((row.position, row.failures, row.halted), (-1, 1, false));
        apply(&engine, "broken", json!({ "id": "once", "fixed": true }), 0).await.expect("event 0 goes through on its retry");
        assert_eq!(engine.host.rows.lock().unwrap()["once"].position, 0);
        for _ in 0..TRIES {
            let _ = apply(&engine, "broken", json!({ "id": "thrice" }), 0).await;
        }
        let row = engine.host.rows.lock().unwrap()["thrice"].clone();
        assert_eq!((row.position, row.halted, row.halt.map(|h| h.attempts)), (-1, true, Some(3)));
        engine.host.inbox.lock().unwrap().iter_mut().filter(|p| p.instance == "thrice").for_each(|p| p.event.data["fixed"] = json!(true));
        engine.host.lift("thrice");
        assert!(until(Duration::from_secs(2), || engine.host.waiting("thrice").is_empty()).await, "the repair drains the inbox");
        assert_eq!(engine.host.rows.lock().unwrap()["thrice"].position, 0);
        assert!(until(Duration::from_secs(1), || ["watch:once:0:0", "watch:thrice:0:0"].iter().all(|id| engine.host.sent().contains(&(*id).to_owned()))).await, "event 0 was applied: {:?}", engine.host.sent());
    }

    // `halted: false` is a live instance, like null or missing: not listed, its outbox goes out, a new event applies.
    #[tokio::test]
    async fn a_process_instance_stored_with_halted_false_is_live_on_the_real_store() {
        let (Some(store), Ok(url)) = (crate::store::test_store().await, std::env::var("STORE_TEST_MONGODB_URL")) else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("process_test_{}", uuid::Uuid::new_v4().simple()));
        let subscriptions = crate::registry::Registry::mongo(db.clone(), Vec::new(), Vec::new());
        let host = Mongo { app: AppState { store, db: db.clone(), subscriptions }, process: Arc::new(Watch) };
        let planted = |key: &str, outbox: Bson| {
            doc! { "_id": key, "state": { "id": key }, "position": 5_i64, "retired": false, "retiredAt": null, "timers": {}, "nextDue": null, "outbox": outbox, "halted": false }
        };
        let owed = Bson::Array(vec![Bson::Document(doc! { "id": "watch:owes:5:0", "command": "notify", "type": "notify", "data": {} })]);
        host.rows().insert_many([planted("owes", owed), planted("idle", Bson::Array(vec![]))]).await.unwrap();
        assert!(halted_instances(&db, "watch", None).await.unwrap().is_empty(), "a live instance is not listed");
        assert_eq!(host.waiting().await.unwrap(), (vec!["owes".to_owned()], vec![]), "its outbox goes out");
        let idle = host.load("idle").await.unwrap();
        let event = core::Event { id: "9", ty: "renewed", data: &json!({ "id": "idle", "n": 1 }), position: 9, time: Utc::now() };
        let Step::Commit { instance, append } = core::on_event(&Watch, idle, "idle", &event) else { panic!("a new event of a live instance applies") };
        host.commit(&instance, &append).await.expect("the step writes to the live instance");
        let raw = host.rows().find_one(doc! { "_id": "idle" }).await.unwrap().unwrap();
        assert_eq!((raw.get_i64("position").unwrap(), raw.contains_key("parked")), (9, false));
        db.drop().await.unwrap();
    }

    // A timer halt names its arming: skipping it drops that arming, or the same firing fires and halts again.
    #[tokio::test]
    async fn ops_skip_instance_on_a_timer_halt_drops_that_arming_so_it_never_fires_again() {
        let Ok(url) = std::env::var("STORE_TEST_MONGODB_URL") else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("process_test_{}", uuid::Uuid::new_v4().simple()));
        let rows = db.collection::<Document>(&instances("loan-watch"));
        let past = core::iso(Utc::now().timestamp_millis() - 60_000);
        let later = "2031-01-01T00:00:00.000Z";
        rows.insert_one(doc! {
            "_id": "l1", "state": { "id": "l1" }, "position": 3_i64, "retired": false, "retiredAt": null, "outbox": [],
            "timers": { "remind": { "armingId": "a1", "due": &past }, "overdue": { "armingId": "a2", "due": later } }, "nextDue": &past,
            "halted": { "error": "TypeError: no reminder", "command": null, "event": { "id": "a1", "type": "timer:remind" }, "attempts": 3_i64, "since": &past },
            "stepFailures": 3_i64, "failingStep": "timer:remind:a1",
        })
        .await
        .unwrap();
        skip_instance(&db, "loan-watch", "l1", "a1").await.expect("the operator names the arming the instance halted on");
        let raw = rows.find_one(doc! { "_id": "l1" }).await.unwrap().unwrap();
        assert_eq!(raw.get_document("timers").unwrap(), &doc! { "overdue": { "armingId": "a2", "due": later } });
        assert_eq!((raw.get_str("nextDue").unwrap(), raw.get("halted"), raw.contains_key("stepFailures"), raw.contains_key("failingStep")), (later, Some(&Bson::Null), false, false));
        db.drop().await.unwrap();
    }
}
