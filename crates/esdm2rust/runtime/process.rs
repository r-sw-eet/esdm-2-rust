//! M11 `process` (proposal 0006): instance records in the read store, one lane per instance, the timer tick, the
//! outbox, and the durable halt with its inbox (1002 sections 2 and 12).
#![allow(dead_code, reason = "every app carries the module; one without a process manager runs none")]

use std::collections::{HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use futures::{FutureExt, TryStreamExt};
use mongodb::bson::{Bson, Document, doc};
use mongodb::{Collection, Database, IndexModel};
use serde_json::{Value, json};
use tokio::sync::Semaphore;
use tokio::time::Instant;

use crate::AppState;
use crate::app::Answered;
use crate::failure::{DETERMINISTIC_ATTEMPTS, Failure, FailureKind, delay, paced, pause};
pub use crate::process_core::*;
use crate::projection::{payload, place};
use crate::registry::{Refused, Slot, halt_process, process_id, snake};
use crate::rows::duplicate_key;
use crate::store::{Event, Feed};
use crate::subscription::{self, Lanes, Subscription};

/// The poll behind the exact-due wake: other workers' writes, commands under their pause, repaired inboxes.
pub const TICK: Duration = Duration::from_millis(250);
/// The longest sleep of the timer loop before it reads the next due time again.
pub const MAX_WAKE: Duration = Duration::from_secs(3600);
/// Commands in flight at once across every instance, so a burst of due timers cannot flood the write side.
pub const MAX_DISPATCHES: usize = 8;
/// Guard misses of one event step before it fails as transient: a lost race is retried, never counted.
pub const COMMIT_RACES: usize = 16;
/// Instances of one kind of work that wait for their turn at once; the next tick goes on behind them.
pub const TICK_PAGE: usize = 1000;
/// Parked events applied in one go before the instance lets other work in between.
const INBOX_PAGE: i64 = 100;

/// The dispatch slots of this worker, one set for all its process managers.
fn worker_dispatches() -> Arc<Semaphore> {
    static SLOTS: std::sync::OnceLock<Arc<Semaphore>> = std::sync::OnceLock::new();
    SLOTS.get_or_init(|| Arc::new(Semaphore::new(MAX_DISPATCHES))).clone()
}

/// The instance collection of a manager (1001 section 4).
pub fn instances(name: &str) -> String {
    format!("pm_{}", snake(name))
}

/// The inbox collection of a manager: events of halted instances, `{_id: "<instance>:<event id>", instance, position, event}`.
pub fn inbox(name: &str) -> String {
    format!("{}_inbox", instances(name))
}

/// `halted` of a live instance: null, absent, or a legacy `false`.
pub fn live() -> Bson {
    Bson::Document(doc! { "$in": [Bson::Null, false] })
}

/// `halted` of a halted instance: the record, or an older `true` or error text.
fn halted() -> Bson {
    Bson::Document(doc! { "$nin": [Bson::Null, false] })
}

fn is_halted(document: &Document) -> bool {
    !matches!(document.get("halted"), None | Some(Bson::Null | Bson::Boolean(false)))
}

fn bson_of<T: serde::Serialize>(value: &T) -> Result<Bson, Failure> {
    mongodb::bson::to_bson(value).map_err(|e| Failure::fatal(e.to_string()))
}

/// Repeats a write while the store is away: a count that is lost would give a fourth attempt.
pub async fn durably<T, Fut>(mut write: impl FnMut() -> Fut) -> Result<T, Failure>
where
    Fut: Future<Output = Result<T, mongodb::error::Error>>,
{
    for attempt in 1.. {
        match write().await {
            Ok(done) => return Ok(done),
            // Another worker made the record in between: the next try finds it.
            Err(error) if duplicate_key(&error) => {}
            Err(error) => {
                let failure = Failure::from(error);
                if !failure.is_transient() {
                    return Err(failure);
                }
                tracing::warn!(error = %failure.message, "the read store is away, the write is repeated");
            }
        }
        pause(delay(attempt)).await;
    }
    unreachable!("the tries never run out")
}

/// How the write of a step is guarded (R6-1): an event advances the position, a timer keeps it and names its arming.
#[derive(Clone, Debug)]
pub enum Guard {
    Event { position: i64 },
    Timer { position: i64, timer: String, arming_id: String },
}

/// 0006 section 5: one step in one guarded update. It sets what a step owns and only adds to the outbox, so no lane
/// drops what another one wrote. False on a guard miss: the caller reads again.
pub async fn commit_step(rows: &Collection<Document>, step: &Step, guard: &Guard) -> Result<bool, Failure> {
    let Bson::Document(mut set) = bson_of(&step.instance)? else { return Err(Failure::fatal("an instance is a document")) };
    set.remove("_id");
    // A timer applies no event: a record of an older release without a position keeps having none.
    if matches!(guard, Guard::Timer { .. }) {
        set.remove("position");
    }
    let mut filter = doc! { "_id": &step.instance.key, "halted": live() };
    let mut update = doc! { "$set": set };
    if !step.commands.is_empty() {
        update.insert("$push", doc! { "outbox": { "$each": bson_of(&step.commands)? } });
    }
    let upsert = match guard {
        Guard::Event { position } => {
            // A null in the query matches a missing position too.
            filter.insert("$or", vec![doc! { "position": { "$lt": position } }, doc! { "position": Bson::Null }]);
            let fresh = if step.commands.is_empty() { doc! { "halted": Bson::Null, "outbox": [] } } else { doc! { "halted": Bson::Null } };
            update.insert("$setOnInsert", fresh);
            true
        }
        Guard::Timer { position, timer, arming_id } => {
            let stored = if *position == NO_POSITION { vec![Bson::Int64(NO_POSITION), Bson::Null] } else { vec![Bson::Int64(*position)] };
            filter.insert("position", doc! { "$in": stored });
            filter.insert(format!("timers.{timer}.armingId"), arming_id);
            filter.insert("parked", doc! { "$ne": true });
            false
        }
    };
    match rows.update_one(filter, update).upsert(upsert).answered().await {
        Ok(result) => Ok(result.matched_count > 0 || result.upserted_id.is_some()),
        Err(error) if duplicate_key(&error) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// Carries a manager's records over from older releases and gives the tick its indexes, before its feed starts.
pub async fn prepare(app: &AppState, name: &str) -> Result<(), Failure> {
    let (old, new) = (format!("pm_{name}"), instances(name));
    if old != new {
        let names = app.db.list_collection_names().await?;
        if names.contains(&old) && !names.contains(&new) {
            let rows = app.db.collection::<Document>(&old);
            rows.aggregate([doc! { "$match": {} }, doc! { "$out": &new }]).await?;
            rows.drop().await?;
            tracing::info!(from = %old, to = %new, "process instances carried over");
        }
    }
    let rows = app.db.collection::<Document>(&new);
    let keys = [doc! { "nextDue": 1 }, doc! { "outbox.id": 1 }];
    rows.create_indexes(keys.map(|keys| IndexModel::builder().keys(keys).build())).await?;
    older_shapes(&app.db, name).await?;
    // The tick selects on `nextDue`, which an older record has not.
    let mut without: mongodb::Cursor<Document> = rows.find(doc! { "nextDue": { "$exists": false } }).answered().await?;
    while let Some(row) = without.try_next().answered().await? {
        let timers = row.get("timers").cloned().unwrap_or_else(|| Bson::Document(Document::new()));
        // A record nobody can read is taken up at once, and the failure counts on that instance.
        let due = mongodb::bson::from_bson::<Timers>(timers).map_or_else(|_| Some(iso(Utc::now())), |timers| next_due(&timers));
        rows.update_one(doc! { "_id": row.get("_id").cloned(), "nextDue": { "$exists": false } }, doc! { "$set": { "nextDue": due } }).answered().await?;
    }
    Ok(())
}

/// Release 0.2 listed the timers with their due times in milliseconds, kept the halt apart from its flag, and stored
/// a parked event without its envelope.
async fn older_shapes(db: &Database, name: &str) -> Result<(), Failure> {
    let due = |timer: &Document| timer.get_i64("due").ok().and_then(chrono::DateTime::from_timestamp_millis).map(iso);
    let rows = db.collection::<Document>(&instances(name));
    let mut older: mongodb::Cursor<Document> = rows.find(doc! { "timers": { "$type": "array" } }).answered().await?;
    while let Some(row) = older.try_next().answered().await? {
        let list = row.get_array("timers").into_iter().flatten().filter_map(Bson::as_document);
        let timers: Document = list.filter_map(|t| Some((t.get_str("name").ok()?.to_owned(), Bson::Document(doc! { "armingId": t.get_str("arming").ok()?, "due": due(t)? })))).collect();
        let next = timers.values().filter_map(|t| t.as_document()?.get_str("due").ok()).min().map(str::to_owned);
        let mut set = doc! { "timers": timers, "nextDue": next };
        if row.get_bool("halted") == Ok(true) {
            let record = row.get("halt").filter(|h| h.as_document().is_some()).or_else(|| row.get("halted_on").filter(|t| t.as_str().is_some()));
            set.insert("halted", record.cloned().unwrap_or(Bson::Boolean(true)));
        }
        let gone = doc! { "halt": "", "halted_on": "", "strikes": "", "failures": "" };
        rows.update_one(doc! { "_id": row.get("_id").cloned(), "timers": { "$type": "array" } }, doc! { "$set": set, "$unset": gone }).answered().await?;
    }
    let parked = db.collection::<Document>(&inbox(name));
    let mut older: mongodb::Cursor<Document> = parked.find(doc! { "key": { "$exists": true } }).answered().await?;
    while let Some(row) = older.try_next().answered().await? {
        let time = row.get_i64("time").ok().and_then(chrono::DateTime::from_timestamp_millis).map(iso);
        let field = |name: &str| row.get(name).cloned().unwrap_or(Bson::Null);
        let event = doc! { "id": field("event"), "position": field("position"), "type": field("type"), "time": time, "data": field("data") };
        let entry = doc! { "instance": field("key"), "position": field("position"), "event": event };
        parked.replace_one(doc! { "_id": field("_id") }, entry).answered().await?;
    }
    Ok(())
}

/// Runs a process manager for as long as the app runs: its timers, outboxes and inboxes, and its feed.
pub async fn run<P: Process>(app: AppState, process: P) {
    let engine = Engine::new(app.clone(), process, worker_dispatches());
    let id = process_id(engine.process.name());
    let feed = subscription::run(app.subscriptions.clone(), id, engine.lanes.clone(), Arc::new(Manager(engine.clone())));
    // Both run in the task the app watches, so neither can end unseen.
    tokio::select! {
        () = feed => {}
        () = engine.clock() => {}
    }
    // Only a stop waits for what still runs, up to the deadline of the app.
    while app.subscriptions.stopping().is_ended() && engine.is_busy() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A moment and the newest event of the log at it: once the feed is past that event, what was due then may fire.
struct Mark {
    time: String,
    newest: i64,
}

/// What the tick knows about the log.
#[derive(Default)]
struct Log {
    mark: Option<Mark>,
    /// Every timer due by then may fire.
    free: Option<String>,
    /// Reads of the newest event that failed in a row, and when the next one may follow.
    failed: usize,
    not_before: Option<Instant>,
}

/// Work the tick hands to an instance's lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Work {
    Timers,
    Send,
    Inbox,
}

/// When a command that stays in the outbox is sent again; pacing only, its failures are counted in the record.
struct Resend {
    attempts: usize,
    not_before: Instant,
}

/// What a failed step named: an event or a timer arming.
type Ref = Value;

/// The engine of one process manager on this worker.
pub struct Engine<P> {
    app: AppState,
    process: P,
    /// One step at a time per instance: its events, timers and sends never interleave, other instances go on beside it.
    pub lanes: Arc<Lanes>,
    queued: Mutex<HashMap<Work, HashSet<String>>>,
    resends: Mutex<HashMap<String, Resend>>,
    dispatches: Arc<Semaphore>,
    log: Mutex<Log>,
    /// A commit may bring the earliest due time forward: the clock reads it again.
    rearm: tokio::sync::Notify,
}

impl<P: Process> Engine<P> {
    pub fn new(app: AppState, process: P, dispatches: Arc<Semaphore>) -> Arc<Self> {
        let rearm = tokio::sync::Notify::new();
        Arc::new(Self { app, process, lanes: Arc::default(), queued: Mutex::default(), resends: Mutex::default(), dispatches, log: Mutex::default(), rearm })
    }

    pub fn rows(&self) -> Collection<Document> {
        self.app.db.collection(&instances(self.process.name()))
    }

    fn inbox(&self) -> Collection<Document> {
        self.app.db.collection(&inbox(self.process.name()))
    }

    async fn read(&self, key: &str) -> Result<Option<Document>, Failure> {
        Ok(self.rows().find_one(doc! { "_id": key }).answered().await?)
    }

    /// The fields a new record gets when its first write is not a step.
    fn fresh(&self, key: &str, without: &[&str]) -> Result<Document, Failure> {
        let Bson::Document(mut document) = bson_of(&fresh(&self.process, key))? else { return Err(Failure::fatal("an instance is a document")) };
        document.insert("outbox", Bson::Array(Vec::new()));
        document.insert("halted", Bson::Null);
        document.remove("_id");
        for field in without {
            document.remove(field);
        }
        Ok(document)
    }

    /// M11 `handle`: one feed event in the lane of its instance, applied or parked behind a halt.
    pub async fn handle(self: &Arc<Self>, event: &FeedEvent) -> Result<(), Failure> {
        let Some(key) = key(&self.process, &event.ty, &event.data) else { return Ok(()) };
        let found = self.read(&key).await?;
        if found.as_ref().is_some_and(|d| is_halted(d) || d.get_bool("parked") == Ok(true)) {
            return self.park(&key, event).await;
        }
        if self.apply(&key, event, Some(found)).await? {
            self.queue(Work::Send, &key);
        }
        Ok(())
    }

    /// Applies one event; a failure not known to be transient counts on the instance, and the third halts it.
    /// True when the instance owes a command afterwards.
    async fn apply(&self, key: &str, event: &FeedEvent, mut found: Option<Option<Document>>) -> Result<bool, Failure> {
        let step = event_step(&event.id);
        let mut races = 0;
        loop {
            let stepped = async {
                let document = match found.take() {
                    Some(document) => document,
                    None => self.read(key).await?,
                };
                // Halted since the caller looked: the event waits in the inbox like every later one.
                if document.as_ref().is_some_and(is_halted) {
                    self.park(key, event).await?;
                    return Ok(Some((false, None)));
                }
                let instance = document.map(|d| stored(&self.process, d)).transpose()?;
                let failing = instance.as_ref().and_then(|i| i.failing_step.clone());
                let owed = instance.as_ref().is_some_and(|i| !i.outbox.is_empty());
                let next = guarded(|| on_event(&self.process, instance.as_ref(), event))?;
                let Some(next) = next else { return Ok(Some((false, failing))) };
                let owes = owed || !next.commands.is_empty();
                Ok(self.commit(&next, &Guard::Event { position: event.position }).await?.then_some((owes, failing)))
            };
            match stepped.await {
                Ok(Some((owes, failing))) => {
                    if failing.as_deref() == Some(&step) {
                        self.forgive(key, &step).await?;
                    }
                    return Ok(owes);
                }
                Ok(None) => {
                    races += 1;
                    if races >= COMMIT_RACES {
                        return Err(Failure::transient(format!("instance {key} lost {COMMIT_RACES} commit races in a row on {}", event.id)));
                    }
                }
                Err(failure) => {
                    let named = json!({ "id": event.id, "type": event.ty });
                    match self.failed(key, &step, named, failure, Some(event)).await? {
                        Some(failures) => pause(delay(failures)).await,
                        None => return Ok(false),
                    }
                }
            }
        }
    }

    /// M11 `commit`: one step in one guarded write; false when the guard missed and nothing was written.
    async fn commit(&self, step: &Step, guard: &Guard) -> Result<bool, Failure> {
        let applied = commit_step(&self.rows(), step, guard).await?;
        if applied {
            for warning in &step.warnings {
                tracing::warn!(process = self.process.name(), instance = %step.instance.key, "{warning}");
            }
            self.rearm.notify_one();
        }
        Ok(applied)
    }

    /// Counts a failed step and halts the instance at the third one (`None`). A transient failure is the caller's to
    /// try again; when the store refuses the count too, the failure leaves the instance.
    async fn failed(&self, key: &str, step: &str, named: Ref, failure: Failure, event: Option<&FeedEvent>) -> Result<Option<usize>, Failure> {
        if failure.is_transient() {
            return Err(failure);
        }
        let counted = async {
            let failures = self.strike_step(key, step).await?;
            if failures < DETERMINISTIC_ATTEMPTS {
                tracing::warn!(process = self.process.name(), instance = key, step, error = %failure.message, failures, "the step failed");
                return Ok(Some(failures));
            }
            if let Some(event) = event {
                self.park(key, event).await?;
            }
            self.halt(key, &failure.message, Value::Null, named, failures).await?;
            Ok(None)
        };
        counted.await.map_err(|unrecorded: Failure| if unrecorded.is_transient() { unrecorded } else { failure.clone() })
    }

    /// The count belongs to one step, so a different step starts again at one.
    async fn strike_step(&self, key: &str, step: &str) -> Result<usize, Failure> {
        let found = self.rows().find_one(doc! { "_id": key }).projection(doc! { "failingStep": 1, "stepFailures": 1 }).answered().await?;
        let before = found.filter(|d| d.get_str("failingStep") == Ok(step)).and_then(|d| whole(&d, "stepFailures")).unwrap_or_default();
        self.strike(key, doc! { "stepFailures": before + 1, "failingStep": step }).await?;
        Ok(usize::try_from(before + 1).unwrap_or(DETERMINISTIC_ATTEMPTS))
    }

    /// Stores a count apart from everything else; a failure on an instance's first event creates its record.
    async fn strike(&self, key: &str, counts: Document) -> Result<(), Failure> {
        let fresh = self.fresh(key, &[])?;
        durably(|| async { self.rows().update_one(doc! { "_id": key }, doc! { "$set": counts.clone(), "$setOnInsert": fresh.clone() }).upsert(true).answered().await }).await?;
        Ok(())
    }

    /// Clears the count of a step that went through; a count another step owns stays.
    async fn forgive(&self, key: &str, step: &str) -> Result<(), Failure> {
        self.rows().update_one(doc! { "_id": key, "failingStep": step }, doc! { "$unset": { "stepFailures": "", "failingStep": "" } }).answered().await?;
        Ok(())
    }

    /// Halts one instance, on its own and outside the step that failed.
    async fn halt(&self, key: &str, error: &str, command: Ref, event: Ref, attempts: usize) -> Result<(), Failure> {
        let record = bson_of(&json!({ "error": error, "command": command, "event": event, "attempts": attempts, "since": iso(Utc::now()) }))?;
        halt_process(&self.rows(), &process_id(self.process.name()), key, error, &doc! { "$set": { "halted": record }, "$setOnInsert": self.fresh(key, &["halted"])? }).await
    }

    /// M11 `park`: an event of a halted instance waits in its inbox, in feed order. `parked` stays until the inbox is
    /// empty, so a later event needs no second read to know that it waits too.
    async fn park(&self, key: &str, event: &FeedEvent) -> Result<(), Failure> {
        let entry = doc! { "instance": key, "position": event.position, "event": bson_of(event)? };
        self.inbox().update_one(doc! { "_id": format!("{key}:{}", event.id) }, doc! { "$setOnInsert": entry }).upsert(true).answered().await?;
        self.rows().update_one(doc! { "_id": key }, doc! { "$set": { "parked": true } }).answered().await?;
        Ok(())
    }

    /// Gives a piece of work to the instance's lane, unless the same work already waits there. False: no room.
    fn queue(self: &Arc<Self>, work: Work, key: &str) -> bool {
        {
            let mut queued = self.queued.lock().unwrap_or_else(|e| e.into_inner());
            let waiting = queued.entry(work).or_default();
            if waiting.contains(key) {
                return true;
            }
            if waiting.len() >= TICK_PAGE {
                return false;
            }
            waiting.insert(key.to_owned());
        }
        let (engine, key) = (self.clone(), key.to_owned());
        tokio::spawn(self.lanes.queue(&key.clone(), async move {
            let _waits = Waits(&engine.queued, work, &key);
            if engine.stops() {
                return;
            }
            let done = async {
                match work {
                    Work::Timers => engine.fire_due(&key).await,
                    Work::Send => engine.dispatch(&key).await,
                    Work::Inbox => engine.drain(&key).await,
                }
            };
            let failure = match AssertUnwindSafe(done).catch_unwind().await {
                Ok(Ok(())) => return,
                Ok(Err(failure)) => failure,
                Err(panic) => Failure::panicked(panic),
            };
            tracing::error!(process = engine.process.name(), instance = %key, ?work, error = %failure.message, "the work on the instance failed, the next tick tries again");
        }));
        true
    }

    /// M11 `dispatch` (section 6): after the commit and in outbox order; a command that has to wait holds back the ones
    /// behind it.
    async fn dispatch(self: &Arc<Self>, key: &str) -> Result<(), Failure> {
        let _slot = self.dispatches.acquire().await;
        let Some(document) = self.read(key).await? else { return Ok(()) };
        if is_halted(&document) {
            return Ok(());
        }
        let instance = match stored(&self.process, document) {
            Ok(instance) => instance,
            Err(failure) => return self.failed(key, "outbox", Value::Null, failure, None).await.map(|_| ()),
        };
        let mut failures = instance.failures;
        for command in instance.outbox {
            if self.waits(&command.id) || self.stops() {
                return Ok(());
            }
            let sent = AssertUnwindSafe(async { self.process.dispatch(&self.app, &command.command, &command.id, command.data.clone()).await }).catch_unwind();
            match sent.await.unwrap_or_else(|panic| Err(Failure::panicked(panic))) {
                Ok(()) => {}
                Err(refused) if refused.kind == FailureKind::Refusal => {
                    tracing::warn!(process = self.process.name(), command = %command.id, error = %refused.message, "command refused, and that is its answer");
                }
                Err(failure) => return self.unsent(key, &command, failure, &mut failures).await,
            }
            self.resends.lock().unwrap_or_else(|e| e.into_inner()).remove(&command.id);
            failures = 0;
            let sent = doc! { "$pull": { "outbox": { "id": &command.id } }, "$unset": { "failures": "" } };
            self.rows().update_one(doc! { "_id": key, "outbox.id": &command.id }, sent).answered().await?;
        }
        Ok(())
    }

    fn waits(&self, command: &str) -> bool {
        self.resends.lock().unwrap_or_else(|e| e.into_inner()).get(command).is_some_and(|r| r.not_before > Instant::now())
    }

    /// A command that stays in the outbox: an outage or a lost race never counts, the third other failure halts.
    async fn unsent(&self, key: &str, command: &Outgoing, failure: Failure, failures: &mut i64) -> Result<(), Failure> {
        let wait = {
            let mut resends = self.resends.lock().unwrap_or_else(|e| e.into_inner());
            let resend = resends.entry(command.id.clone()).or_insert_with(|| Resend { attempts: 0, not_before: Instant::now() });
            resend.attempts += 1;
            let wait = delay(resend.attempts);
            resend.not_before = Instant::now() + paced(wait);
            wait
        };
        tracing::warn!(process = self.process.name(), command = %command.id, transient = failure.is_transient(), error = %failure.message, ?wait, "command not sent, it stays in the outbox");
        if failure.is_transient() {
            return Ok(());
        }
        *failures += 1;
        self.strike(key, doc! { "failures": *failures }).await?;
        if *failures >= DETERMINISTIC_ATTEMPTS as i64 {
            self.resends.lock().unwrap_or_else(|e| e.into_inner()).remove(&command.id);
            self.halt(key, &failure.message, json!({ "id": command.id, "type": command.command }), Value::Null, DETERMINISTIC_ATTEMPTS).await?;
        }
        Ok(())
    }

    /// After a repair: what the instance owes goes out first, then the parked events in feed order.
    async fn drain(self: &Arc<Self>, key: &str) -> Result<(), Failure> {
        let Some(document) = self.read(key).await? else { return Ok(()) };
        if is_halted(&document) || document.get_array("outbox").is_ok_and(|o| !o.is_empty()) {
            return Ok(());
        }
        let inbox = self.inbox();
        let parked: Vec<Document> = inbox.find(doc! { "instance": key }).sort(doc! { "position": 1 }).limit(INBOX_PAGE).answered().await?.try_collect().answered().await?;
        if parked.is_empty() {
            return settle_inbox(&self.rows(), &inbox, key).await;
        }
        for entry in parked {
            if self.stops() {
                return Ok(());
            }
            let event = entry.get("event").cloned().unwrap_or(Bson::Null);
            let event: FeedEvent = mongodb::bson::from_bson(event).map_err(|e| Failure::fatal(format!("a parked event cannot be read: {e}")))?;
            let owes = self.apply(key, &event, None).await?;
            // The event that halted stays parked: a retry tries it again, a skip drops it.
            if self.read(key).await?.as_ref().is_some_and(is_halted) {
                return Ok(());
            }
            inbox.delete_one(doc! { "_id": entry.get("_id").cloned() }).answered().await?;
            if owes {
                self.queue(Work::Send, key);
                return Ok(());
            }
        }
        Ok(())
    }

    /// Section 7: every due timer of one instance, earliest first, never before its due time.
    async fn fire_due(self: &Arc<Self>, key: &str) -> Result<(), Failure> {
        let Some(document) = self.read(key).await? else { return Ok(()) };
        // A repaired instance has older events in its inbox: they come before its timers.
        if is_halted(&document) || document.get_bool("parked") == Ok(true) {
            return Ok(());
        }
        let Some(free) = self.log().free.clone() else { return Ok(()) };
        let mut current = match stored(&self.process, document) {
            Ok(instance) => instance,
            Err(failure) => return self.failed(key, "timers", Value::Null, failure, None).await.map(|_| ()),
        };
        let mut due: Vec<(String, Timer)> = current.timers.iter().filter(|(_, t)| t.due <= free).map(|(name, t)| (name.clone(), t.clone())).collect();
        due.sort_by(|a, b| a.1.due.cmp(&b.1.due));
        for (name, timer) in due {
            if self.stops() || !self.app.subscriptions.progress(&process_id(self.process.name())).1 {
                return Ok(());
            }
            let step = timer_step(&name, &timer.arming_id);
            let guard = Guard::Timer { position: current.position, timer: name.clone(), arming_id: timer.arming_id.clone() };
            let fired = async {
                let Some(next) = guarded(|| on_timer(&self.process, &current, &name, &timer.arming_id))? else { return Ok(Some(None)) };
                Ok(self.commit(&next, &guard).await?.then_some(Some(next)))
            };
            match fired.await {
                // Another worker fired it or moved the instance on: this stale view fires nothing more.
                Ok(None) => return Ok(()),
                Ok(Some(next)) => {
                    if current.failing_step.as_deref() == Some(&step) {
                        self.forgive(key, &step).await?;
                    }
                    let Some(next) = next else { continue };
                    if !next.commands.is_empty() {
                        self.queue(Work::Send, key);
                    }
                    current = next.instance;
                }
                Err(failure) => {
                    let named = json!({ "id": timer.arming_id, "type": format!("timer:{name}") });
                    return self.failed(key, &step, named, failure, None).await.map(|_| ());
                }
            }
        }
        Ok(())
    }

    fn log(&self) -> std::sync::MutexGuard<'_, Log> {
        self.log.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The process ends: what runs may finish, and nothing new starts.
    fn stops(&self) -> bool {
        self.app.subscriptions.stopping().is_ended()
    }

    /// The time up to which due timers may fire now: every event that was stored then is applied. None while nothing
    /// is due, the feed does not run, or it still has older events before it.
    async fn free(&self) -> Result<Option<String>, Failure> {
        let now = iso(Utc::now());
        let first = self.rows().find_one(due_by(&now)).sort(doc! { "nextDue": 1 }).projection(doc! { "nextDue": 1 }).answered().await?;
        let Some(first) = first else { return Ok(None) };
        let id = process_id(self.process.name());
        // Read before the newest event: one that is stored and handled in between would look like a log that went back.
        let (reached, running) = self.app.subscriptions.progress(&id);
        if !running {
            return Ok(None);
        }
        // The mark stays until the feed is past it, unless all that is due came due after it.
        let marked = self.log().mark.as_ref().is_some_and(|mark| first.get_str("nextDue").is_ok_and(|due| due <= mark.time.as_str()));
        if !marked {
            if self.log().not_before.is_some_and(|at| at > Instant::now()) {
                return Ok(None);
            }
            let newest = match self.process.newest(&self.app).await {
                Ok(newest) => newest,
                Err(failure) => {
                    let mut log = self.log();
                    log.failed += 1;
                    let wait = delay(log.failed);
                    log.not_before = Some(Instant::now() + paced(wait));
                    drop(log);
                    tracing::warn!(process = self.process.name(), error = %failure.message, ?wait, "the newest event was not read, no timer fires");
                    return Ok(None);
                }
            };
            let mut log = self.log();
            (log.failed, log.not_before) = (0, None);
            // Below what the feed has reached: the event store went back to an older state.
            log.mark = newest.filter(|newest| Some(*newest) >= reached).map(|newest| Mark { time: now, newest });
        }
        let (reached, running) = self.app.subscriptions.progress(&id);
        let mut log = self.log();
        if !running || log.mark.as_ref().is_none_or(|mark| reached < Some(mark.newest)) {
            return Ok(None);
        }
        log.free = log.mark.take().map(|mark| mark.time);
        Ok(log.free.clone())
    }

    /// M11 `tick`: hands out the due timers, the owed commands and the repaired inboxes.
    pub async fn tick(self: &Arc<Self>) -> Result<(), Failure> {
        let rows = self.rows();
        if let Some(free) = self.free().await? {
            self.hand_out(Work::Timers, rows.find(due_by(&free)).projection(doc! { "_id": 1 }).answered().await?).await?;
        }
        let owed = doc! { "outbox.id": { "$gt": "" }, "halted": live() };
        self.hand_out(Work::Send, rows.find(owed).projection(doc! { "_id": 1, "outbox.id": 1 }).answered().await?).await?;
        let parked = doc! { "parked": true, "halted": live() };
        self.hand_out(Work::Inbox, rows.find(parked).projection(doc! { "_id": 1 }).answered().await?).await
    }

    async fn hand_out(self: &Arc<Self>, work: Work, mut found: mongodb::Cursor<Document>) -> Result<(), Failure> {
        while let Some(row) = found.try_next().answered().await? {
            let head = row.get_array("outbox").ok().and_then(|o| o.first()?.as_document()?.get_str("id").ok());
            // Those that wait for their pause are passed over, so they hide nobody.
            if head.is_some_and(|id| self.waits(id)) {
                continue;
            }
            if let Ok(key) = row.get_str("_id")
                && !self.queue(work, key)
            {
                break;
            }
        }
        Ok(())
    }

    /// The timer loop: a tick every `TICK`, and at the exact due time of the next timer, read again after every commit.
    pub async fn clock(self: &Arc<Self>) {
        loop {
            let last = Instant::now();
            let ticked = AssertUnwindSafe(self.tick()).catch_unwind().await.unwrap_or_else(|panic| Err(Failure::panicked(panic)));
            if let Err(failure) = ticked {
                tracing::error!(process = self.process.name(), error = %failure.message, "the timer tick failed, the next one goes on");
            }
            loop {
                let poll = TICK.saturating_sub(last.elapsed());
                let due = self.until_due().await.unwrap_or_else(|failure| {
                    tracing::warn!(process = self.process.name(), error = %failure.message, "the next timer was not read");
                    MAX_WAKE
                });
                tokio::select! {
                    () = tokio::time::sleep(due.min(poll)) => break,
                    () = self.rearm.notified() => {}
                }
            }
        }
    }

    /// How long until the earliest due time that is still ahead; one that is past already is being fired.
    async fn until_due(&self) -> Result<Duration, Failure> {
        let now = Utc::now();
        let ahead = doc! { "nextDue": { "$gt": iso(now) }, "halted": live() };
        let next = self.rows().find_one(ahead).sort(doc! { "nextDue": 1 }).projection(doc! { "nextDue": 1 }).answered().await?;
        let due = next.and_then(|row| chrono::DateTime::parse_from_rfc3339(row.get_str("nextDue").ok()?).ok());
        Ok(due.and_then(|due| (due.to_utc() - now).to_std().ok()).unwrap_or(MAX_WAKE).min(MAX_WAKE))
    }

    /// Whether any instance has work in its lane.
    pub fn is_busy(&self) -> bool {
        self.queued.lock().unwrap_or_else(|e| e.into_inner()).values().any(|waiting| !waiting.is_empty())
    }
}

fn due_by(time: &str) -> Document {
    doc! { "nextDue": { "$ne": Bson::Null, "$lte": time }, "halted": live(), "parked": { "$ne": true } }
}

/// Frees the place in line however the work ends.
struct Waits<'a>(&'a Mutex<HashMap<Work, HashSet<String>>>, Work, &'a str);

impl Drop for Waits<'_> {
    fn drop(&mut self) {
        if let Some(waiting) = self.0.lock().unwrap_or_else(|e| e.into_inner()).get_mut(&self.1) {
            waiting.remove(self.2);
        }
    }
}

/// A rule that panics fails like one that answers an error: it counts on the instance.
fn guarded<T>(step: impl FnOnce() -> Result<T, Failure>) -> Result<T, Failure> {
    std::panic::catch_unwind(AssertUnwindSafe(step)).unwrap_or_else(|panic| Err(Failure::panicked(panic)))
}

fn whole(document: &Document, field: &str) -> Option<i64> {
    match document.get(field)? {
        Bson::Int32(n) => Some(i64::from(*n)),
        Bson::Int64(n) => Some(*n),
        Bson::Double(n) => Some(*n as i64),
        _ => None,
    }
}

/// Lowers the inbox flag of an empty inbox; an event parked meanwhile raises it again, so the next tick drains it.
async fn settle_inbox(rows: &Collection<Document>, inbox: &Collection<Document>, key: &str) -> Result<(), Failure> {
    rows.update_one(doc! { "_id": key }, doc! { "$unset": { "parked": "" } }).answered().await?;
    if inbox.count_documents(doc! { "instance": key }).answered().await? > 0 {
        rows.update_one(doc! { "_id": key }, doc! { "$set": { "parked": true } }).answered().await?;
    }
    Ok(())
}

/// A halt as 1001 M11 reads it: an older record halted on the command at the head of its outbox.
fn halt_of(document: &Document) -> Option<Value> {
    if !is_halted(document) {
        return None;
    }
    let error = match document.get("halted") {
        Some(Bson::Document(record)) => return mongodb::bson::from_document(record.clone()).ok(),
        Some(Bson::String(text)) => text.as_str(),
        _ => "unknown",
    };
    let head = document.get_array("outbox").ok().and_then(|o| o.first()?.as_document());
    let command = head.map(|c| json!({ "id": c.get_str("id").unwrap_or_default(), "type": c.get_str("command").unwrap_or_default() }));
    Some(json!({ "error": error, "command": command, "event": null, "attempts": DETERMINISTIC_ATTEMPTS, "since": iso(Utc::now()) }))
}

/// M11 `halted_instances`: the `/health` entry of the halted instances of a manager in id order, at most `cap` of them.
pub async fn halted_instances(db: &Database, name: &str, cap: Option<usize>) -> Result<Vec<Value>, Failure> {
    let rows = db.collection::<Document>(&instances(name));
    let limit = cap.map_or(0, |c| i64::try_from(c).unwrap_or(i64::MAX));
    let fields = doc! { "_id": 1, "halted": 1, "outbox": { "$slice": 1 } };
    let found: Vec<Document> = rows.find(doc! { "halted": halted() }).projection(fields).sort(doc! { "_id": 1 }).limit(limit).answered().await?.try_collect().answered().await?;
    let entry = |document: &Document| {
        let halt = halt_of(document)?;
        let mut entry = json!({ "id": process_id(name), "instance": document.get_str("_id").ok()?, "command": halt["command"], "error": halt["error"], "attempts": halt["attempts"], "since": halt["since"] });
        if halt["command"].is_null() && !halt["event"].is_null() {
            entry["event"] = halt["event"].clone();
        }
        Some(entry)
    };
    Ok(found.iter().filter_map(entry).collect())
}

async fn halted_instance(db: &Database, name: &str, key: &str) -> Result<(Document, Value), Refused> {
    let found = db.collection::<Document>(&instances(name)).find_one(doc! { "_id": key }).answered().await?;
    let document = found.ok_or_else(|| Refused::new("UNKNOWN_INSTANCE", format!("{} has no instance {key}", process_id(name))))?;
    let halt = halt_of(&document).ok_or_else(|| not_halted(name, key))?;
    Ok((document, halt))
}

fn not_halted(name: &str, key: &str) -> Refused {
    Refused::new("NOT_HALTED", format!("instance {key} of {} is not halted", process_id(name)))
}

/// Lifts the halt with fresh counts, and changes nothing else but `set`, `unset` and `pull`.
#[allow(clippy::too_many_arguments)]
async fn lift(db: &Database, name: &str, key: &str, done: &str, halt: &Value, set: Document, unset: Document, pull: Option<&str>) -> Result<Value, Refused> {
    let mut lifted = doc! { "halted": Bson::Null };
    lifted.extend(set);
    let mut gone = doc! { "failures": "", "stepFailures": "", "failingStep": "" };
    gone.extend(unset);
    let mut update = doc! { "$set": lifted, "$unset": gone };
    if let Some(id) = pull {
        update.insert("$pull", doc! { "outbox": { "id": id } });
    }
    let result = db.collection::<Document>(&instances(name)).update_one(doc! { "_id": key, "halted": halted() }, update).answered().await?;
    if result.matched_count != 1 {
        return Err(not_halted(name, key));
    }
    let waiting = db.collection::<Document>(&inbox(name)).count_documents(doc! { "instance": key }).answered().await?;
    Ok(json!({ done: process_id(name), "instance": key, "command": halt["command"], "event": halt["event"], "inbox": waiting }))
}

/// M11 `retry_instance`: the command or the event is tried again with fresh attempts, then the inbox drains.
pub async fn retry_instance(db: &Database, name: &str, key: &str) -> Result<Value, Refused> {
    let (_, halt) = halted_instance(db, name, key).await?;
    lift(db, name, key, "retried", &halt, Document::new(), Document::new(), None).await
}

/// M11 `skip_instance`: drops the halted command, or passes over the halted event or timer, then the inbox drains.
pub async fn skip_instance(db: &Database, name: &str, key: &str, id: &str) -> Result<Value, Refused> {
    let (document, halt) = halted_instance(db, name, key).await?;
    let skipped = if halt["command"]["id"] == id {
        lift(db, name, key, "skipped", &halt, Document::new(), Document::new(), Some(id)).await?
    } else if halt["event"]["id"] == id {
        db.collection::<Document>(&inbox(name)).delete_one(doc! { "_id": format!("{key}:{id}") }).answered().await?;
        // A halted firing is passed over by dropping that arming; left armed it would fire and halt again.
        let timer = halt["event"]["type"].as_str().and_then(|ty| ty.strip_prefix("timer:"));
        let mut timers = document.get_document("timers").cloned().unwrap_or_default();
        let armed = timer.filter(|name| timers.get_document(name).is_ok_and(|t| t.get_str("armingId") == Ok(id)));
        let (mut set, mut unset) = (Document::new(), Document::new());
        if let Some(timer) = armed {
            timers.remove(timer);
            let next = timers.values().filter_map(|t| t.as_document()?.get_str("due").ok()).min();
            set.insert("nextDue", next);
            unset.insert(format!("timers.{timer}"), "");
        }
        lift(db, name, key, "skipped", &halt, set, unset, None).await?
    } else {
        let on = if halt["command"].is_null() { &halt["event"]["id"] } else { &halt["command"]["id"] };
        return Err(Refused::new("WRONG_EVENT", format!("instance {key} of {} is halted on {}, not on {id}", process_id(name), on.as_str().unwrap_or("nothing"))));
    };
    tracing::error!(critical = true, process = %process_id(name), instance = key, "instance {key} skips {id} by `ops skip-instance`");
    Ok(skipped)
}

pub struct Manager<P>(pub Arc<Engine<P>>);

impl<P: Process> Subscription for Manager<P> {
    type Event = Event;

    fn place(event: &Event) -> (i64, Slot) {
        place(event)
    }

    fn mark(event: &Event) -> (Option<String>, usize) {
        crate::projection::mark(event)
    }

    async fn same_store(&self, after: Option<i64>, last: Option<&crate::cursor::Last>) -> Result<(), Failure> {
        crate::cursor::same_store(&self.0.app.store, after, last).await
    }

    async fn feed(&self, after: Option<i64>) -> Result<Feed, Failure> {
        self.0.app.store.observe(after).await
    }

    fn key(&self, event: &Event) -> Result<Option<String>, Failure> {
        let key = key(&self.0.process, event.ty(), payload(event));
        if key.is_none() && self.0.process.handles(event.ty()) {
            tracing::warn!(process = self.0.process.name(), event = event.id(), r#type = event.ty(), "the event names no instance in its correlation field and is passed over");
        }
        crate::projection::fitting(event, key)
    }

    async fn handle(&self, event: &Event) -> Result<(), Failure> {
        let (position, _) = place(event);
        let event = FeedEvent { id: event.id().to_owned(), position, ty: event.ty().to_owned(), time: iso(*event.time()), data: payload(event).clone() };
        self.0.handle(&event).await
    }
}
