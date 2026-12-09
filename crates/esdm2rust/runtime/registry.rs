//! M6 `registry`: the state of every subscription, kept in the read store so the api, the worker and the repair CLI
//! read the same answer (1002 sections 3 and 12). A count or a halt is stored before anything else happens.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mongodb::bson::{Bson, Document, doc};
use mongodb::{Collection, Database};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::app::Answered;
use crate::failure::{Failure, delay, pause};

/// Something that ends once and stays so; whoever waits for it is told at once.
#[derive(Clone)]
pub struct Ended(Arc<tokio::sync::watch::Sender<bool>>);

impl Default for Ended {
    fn default() -> Self {
        Self(Arc::new(tokio::sync::watch::channel(false).0))
    }
}

impl Ended {
    pub fn end(&self) {
        self.0.send_replace(true);
    }

    pub fn is_ended(&self) -> bool {
        *self.0.borrow()
    }

    pub async fn ended(&self) {
        // The sender lives as long as this does, so the wait ends only with the value.
        let _ = self.0.subscribe().wait_for(|ended| *ended).await;
    }
}

/// The collection that holds every subscription's cursor and status (1001 section 4).
pub const SUBSCRIPTIONS: &str = "subscriptions";
/// Halted instances `/health` lists per process manager; `ops status` lists every one.
pub const HALTED_LIST_CAP: usize = 100;
/// The event type a failed read of the feed reports, with the cursor it read after as its id.
pub const READ_AFTER: &str = "read-after";
/// A subscription retrying longer than this shows as degraded in `/health`.
pub const DEGRADED_AFTER: Duration = Duration::from_secs(300);

/// What a subscription tries: one event, or the read of the feed after a cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Slot {
    pub id: String,
    pub ty: String,
}

impl Slot {
    pub fn event(id: &str, ty: &str) -> Self {
        Self { id: id.to_owned(), ty: ty.to_owned() }
    }

    /// The read after `after`; before the first event it is shown as the read after `start`.
    pub fn read(after: Option<i64>) -> Self {
        Self { id: after.map_or_else(|| "start".to_owned(), |a| a.to_string()), ty: READ_AFTER.to_owned() }
    }

    /// The field its failures are counted under: a read is counted apart from an event of the same number.
    fn key(&self) -> String {
        if self.ty == READ_AFTER { format!("read:{}", self.id) } else { self.id.clone() }
    }

    /// The place of an event in the log; a read has none.
    fn event_position(&self) -> Option<i64> {
        if self.ty == READ_AFTER { None } else { self.id.parse().ok() }
    }

    /// The place in the log, for telling the older of two; the read at `start` is before all.
    fn position(&self) -> i64 {
        self.id.parse().unwrap_or(-1)
    }
}

/// What a subscription does now (1002 section 3); stored and shown in lower case.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SubscriptionState {
    #[default]
    Running,
    Retrying,
    Halted,
}

impl SubscriptionState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Retrying => "retrying",
            Self::Halted => "halted",
        }
    }
}

/// One stored subscription: the cursor (M7) and the status side by side.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct Row {
    #[serde(rename = "_id")]
    pub id: String,
    #[serde(default)]
    pub state: SubscriptionState,
    #[serde(default)]
    pub event_id: Option<String>,
    #[serde(default)]
    pub event_type: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub attempts: i64,
    #[serde(default)]
    pub since: Option<String>,
    #[serde(default)]
    pub failures: BTreeMap<String, i64>,
}

impl Row {
    fn slot(&self) -> Slot {
        Slot::event(self.event_id.as_deref().unwrap_or_default(), self.event_type.as_deref().unwrap_or_default())
    }

    /// The 1002 section 3 entry.
    pub fn entry(&self) -> Value {
        let since = self.since.clone().unwrap_or_else(now);
        if self.state == SubscriptionState::Running {
            return json!({ "id": self.id, "state": "running", "event": null, "error": null, "attempts": 0, "since": since });
        }
        let event = self.slot();
        json!({
            "id": self.id,
            "state": self.state.as_str(),
            "event": { "id": event.id, "type": event.ty },
            "error": self.error,
            "attempts": self.attempts,
            "since": since,
        })
    }
}

/// An event that fails, or has no answer yet.
#[derive(Debug, Clone, PartialEq)]
struct Trouble {
    halted: bool,
    slot: Slot,
    error: String,
    attempts: usize,
    since: String,
    /// No failure: the event has no answer yet.
    still: bool,
}

/// What this process knows of one subscription.
#[derive(Default)]
struct Memory {
    failures: HashMap<String, usize>,
    troubles: HashMap<String, Trouble>,
    halted: Option<Trouble>,
    /// What the store shows, as far as this process wrote it: a write that changes none of it is left out.
    shown: Option<Shown>,
    /// The store still shows the `retrying` of a worker that is gone.
    left_retrying: bool,
    /// Every event up to here is handled by this process, or was before it started.
    reached: Option<i64>,
}

/// The event, the state and the attempts a status shows; `None` is a running subscription.
type Shown = Option<(Slot, bool, usize, bool)>;

impl Memory {
    /// The trouble the subscription is shown with: the halt, else the oldest event still failing, whichever lane failed last.
    fn current(&self) -> Option<&Trouble> {
        self.halted.as_ref().or_else(|| self.troubles.values().min_by_key(|t| t.slot.position()))
    }

    fn remember(&mut self, slot: &Slot, halted: bool, error: &str, attempts: usize) -> Trouble {
        let before = self.troubles.get(&slot.key()).filter(|b| b.halted == halted);
        let since = before.map_or_else(now, |b| b.since.clone());
        let trouble = Trouble { halted, slot: slot.clone(), error: error.to_owned(), attempts, since, still: false };
        self.troubles.insert(slot.key(), trouble.clone());
        trouble
    }
}

fn shown(trouble: Option<&Trouble>) -> Shown {
    trouble.map(|t| (t.slot.clone(), t.halted, t.attempts, t.still))
}

/// The status fields of a subscription document; `None` is a running one.
fn fields(trouble: Option<&Trouble>) -> Document {
    match trouble {
        None => running(),
        Some(t) => doc! {
            "state": if t.halted { "halted" } else { "retrying" },
            "event_id": &t.slot.id,
            "event_type": &t.slot.ty,
            "error": &t.error,
            "attempts": t.attempts as i64,
            "since": &t.since,
        },
    }
}

/// The status of a subscription nothing is wrong with.
pub fn running() -> Document {
    doc! { "state": "running", "event_id": Bson::Null, "event_type": Bson::Null, "error": Bson::Null, "attempts": 0_i64, "since": now() }
}

pub fn now() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Writes until the store takes it: a count or a halt that is lost would give an event fresh tries.
pub async fn durably<T, F, Fut>(id: &str, what: &str, mut write: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, mongodb::error::Error>>,
{
    for attempt in 1.. {
        match write().await.map_err(Failure::from) {
            Ok(done) => return done,
            Err(failure) if failure.is_transient() => {}
            Err(failure) => tracing::error!(subscription = id, error = %failure.message, "{what} was not stored"),
        }
        pause(delay(attempt)).await;
    }
    unreachable!("the tries never run out")
}

/// M6 `halt_process`: stores the halt of one instance; of two halts the first stays.
pub async fn halt_process(instances: &Collection<Document>, id: &str, key: &str, error: &str, halt: &Document) -> Result<(), Failure> {
    tracing::error!(critical = true, process = %id, instance = key, error, "instance {key} halted; `ops retry-instance {id} {key}` tries it again");
    crate::process::durably(|| async {
        match instances.update_one(doc! { "_id": key, "halted": crate::process::live() }, halt.clone()).upsert(true).answered().await {
            Err(error) if crate::rows::duplicate_key(&error) => Ok(()),
            other => other.map(|_| ()),
        }
    })
    .await
}

/// What became of a halt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Halt {
    /// It is stored, or another one was there first.
    Stored,
    /// The stored cursor is past the event, by another worker or by `ops skip`: nothing is left to do with it.
    Past,
    /// The subscription has no document any more, so nothing can hold the halt.
    Lost,
}

/// Since when this process runs: where no worker ever beat, its silence counts from here.
static STARTED: std::sync::LazyLock<(std::time::Instant, String)> = std::sync::LazyLock::new(|| (std::time::Instant::now(), now()));
/// A worker that gave no sign for longer is shown as degraded.
pub const WORKER_BEAT_STALE: Duration = Duration::from_secs(60);

/// Every subscription's state, as the worker writes it and `/health` reads it.
#[derive(Clone)]
pub struct Registry {
    db: Database,
    memory: Arc<Mutex<HashMap<String, Memory>>>,
    /// One status write at a time, so what a later state writes lands after an earlier one.
    writes: Arc<tokio::sync::Mutex<()>>,
    /// The subscription ids and process managers the app declares, for the read side.
    subscriptions: Arc<Vec<String>>,
    processes: Arc<Vec<String>>,
    stopping: Ended,
}

impl Registry {
    /// A registry on the read store; `processes` are the model names of the process managers.
    pub fn new(db: Database, subscriptions: Vec<String>, processes: Vec<String>) -> Self {
        std::sync::LazyLock::force(&STARTED);
        Self { db, memory: Arc::default(), writes: Arc::default(), subscriptions: Arc::new(subscriptions), processes: Arc::new(processes), stopping: Ended::default() }
    }

    /// The read store, for the cursors and the process instances.
    pub fn db(&self) -> &Database {
        &self.db
    }

    /// Ended once the worker stops: its feeds read no further and start nothing.
    pub fn stopping(&self) -> &Ended {
        &self.stopping
    }

    /// How far this process has handled a feed, and whether nothing is wrong with it.
    pub fn progress(&self, id: &str) -> (Option<i64>, bool) {
        self.with(id, |m| (m.reached, m.current().is_none() && !m.left_retrying))
    }

    pub fn set_reached(&self, id: &str, position: Option<i64>) {
        self.with(id, |m| m.reached = position);
    }

    fn rows(&self) -> Collection<Document> {
        self.db.collection(SUBSCRIPTIONS)
    }

    fn with<T>(&self, id: &str, change: impl FnOnce(&mut Memory) -> T) -> T {
        let mut memory = self.memory.lock().unwrap_or_else(|e| e.into_inner());
        change(memory.entry(id.to_owned()).or_default())
    }

    /// The `degraded` entry of a worker that gives no sign of life, by the clock of the read store.
    pub async fn silent_worker(&self) -> Result<Option<Value>, mongodb::error::Error> {
        let late = doc! { "$gt": [{ "$subtract": ["$$NOW", "$at"] }, WORKER_BEAT_STALE.as_millis() as i64] };
        let asked = [doc! { "$match": { "_id": "worker" } }, doc! { "$project": { "at": 1, "late": late } }];
        let read = async { self.db.collection::<Document>(crate::app::HEARTBEATS).aggregate(asked).await?.try_next().await };
        let since = match read.answered().await? {
            Some(beat) if beat.get_bool("late") != Ok(true) => None,
            Some(beat) => Some(beat.get_datetime("at").ok().and_then(|at| chrono::DateTime::from_timestamp_millis(at.timestamp_millis())).map_or_else(|| STARTED.1.clone(), crate::process::iso)),
            None => (STARTED.0.elapsed() > WORKER_BEAT_STALE).then(|| STARTED.1.clone()),
        };
        Ok(since.map(|since| json!({ "id": "worker", "since": since, "error": format!("no heartbeat for {} s", WORKER_BEAT_STALE.as_secs()) })))
    }

    /// Whether every subscription has its start position.
    pub async fn placed(&self) -> Result<bool, mongodb::error::Error> {
        let filter = doc! { "_id": { "$in": self.subscriptions.as_slice() }, "position": { "$exists": true } };
        Ok(self.rows().count_documents(filter).answered().await? == self.subscriptions.len() as u64)
    }

    async fn row(&self, id: &str) -> Result<Option<Row>, mongodb::error::Error> {
        self.db.collection::<Row>(SUBSCRIPTIONS).find_one(doc! { "_id": id }).answered().await
    }

    /// M6 `register`: loads what the store keeps of a subscription, its halt and the failures counted so far.
    pub async fn register(&self, id: &str) {
        let row = durably(id, "the stored status", || self.row(id)).await.unwrap_or_default();
        let memory = Memory {
            failures: row.failures.iter().map(|(key, count)| (key.clone(), usize::try_from(*count).unwrap_or_default())).collect(),
            left_retrying: row.state == SubscriptionState::Retrying,
            ..Memory::default()
        };
        self.memory.lock().unwrap_or_else(|e| e.into_inner()).insert(id.to_owned(), memory);
    }

    pub fn failures_of(&self, id: &str, slot: &Slot) -> usize {
        self.with(id, |m| m.failures.get(&slot.key()).copied().unwrap_or_default())
    }

    /// True when the event shows a failure or a standstill, which `passed` has to clear.
    pub fn is_troubled(&self, id: &str, slot: &Slot) -> bool {
        self.with(id, |m| m.troubles.contains_key(&slot.key()))
    }

    /// Stores what the subscription shows now, best effort: the store may be the one that is away.
    async fn show(&self, id: &str) {
        let _one = self.writes.lock().await;
        let next = self.with(id, |m| {
            let now_shown = shown(m.current());
            (m.halted.is_none() && m.shown.as_ref() != Some(&now_shown)).then(|| {
                m.shown = Some(now_shown);
                fields(m.current())
            })
        });
        let Some(next) = next else { return };
        if let Err(error) = self.rows().update_one(doc! { "_id": id, "state": { "$ne": "halted" } }, doc! { "$set": next }).answered().await {
            self.with(id, |m| m.shown = None);
            tracing::debug!(subscription = id, %error, "status not stored");
        }
    }

    /// An event without an answer since `since`: shown like a retry until it passes or fails, never counted.
    pub async fn standstill(&self, id: &str, slot: &Slot, error: &str, since: String) {
        let new = self.with(id, |m| {
            if m.troubles.get(&slot.key()).is_some_and(|t| !t.still) {
                return None;
            }
            let new = !m.troubles.contains_key(&slot.key());
            let trouble = Trouble { halted: false, slot: slot.clone(), error: error.to_owned(), attempts: 0, since, still: true };
            m.troubles.entry(slot.key()).or_insert(trouble);
            Some(new)
        });
        match new {
            None => return,
            Some(true) => tracing::error!(subscription = id, event = %slot.id, "{error}"),
            Some(false) => {}
        }
        self.show(id).await;
    }

    /// M6 `retrying`: a transient failure, shown and not counted.
    pub async fn retrying(&self, id: &str, slot: &Slot, error: &str, attempts: usize) {
        self.with(id, |m| m.remember(slot, false, error, attempts));
        self.show(id).await;
    }

    /// M6 `failed`: a counted failure, stored before the next attempt, so a restart does not give fresh ones.
    pub async fn failed(&self, id: &str, slot: &Slot, error: &str, attempts: usize) {
        let _one = self.writes.lock().await;
        let set = self.with(id, |m| {
            m.remember(slot, false, error, attempts);
            m.failures.insert(slot.key(), attempts);
            m.halted.is_none().then(|| {
                m.shown = Some(shown(m.current()));
                let mut set = fields(m.current());
                set.insert(format!("failures.{}", slot.key()), attempts as i64);
                set
            })
        });
        let Some(set) = set else { return };
        let live = doc! { "_id": id, "state": { "$ne": "halted" } };
        durably(id, "a failure", || async { self.rows().update_one(live.clone(), doc! { "$set": set.clone() }).answered().await }).await;
    }

    /// M6 `passed`: the event passed after a failure; the subscription shows the next trouble it still has, or running.
    pub async fn passed(&self, id: &str, slot: &Slot) {
        let _one = self.writes.lock().await;
        let update = self.with(id, |m| {
            let counted = m.failures.remove(&slot.key()).is_some();
            m.troubles.remove(&slot.key());
            m.halted.is_none().then(|| {
                m.shown = Some(shown(m.current()));
                let mut update = doc! { "$set": fields(m.current()) };
                if counted {
                    update.insert("$unset", doc! { format!("failures.{}", slot.key()): "" });
                }
                update
            })
        });
        let Some(update) = update else { return };
        let live = doc! { "_id": id, "state": { "$ne": "halted" } };
        durably(id, "a passed event", || async { self.rows().update_one(live.clone(), update.clone()).answered().await }).await;
    }

    /// The feed is open: a `retrying` that a stopped worker left behind ends without a new event.
    pub async fn connected(&self, id: &str) {
        let left = self.with(id, |m| std::mem::take(&mut m.left_retrying) && m.troubles.is_empty());
        if left {
            let filter = doc! { "_id": id, "state": "retrying" };
            durably(id, "the open feed", || async { self.rows().update_one(filter.clone(), doc! { "$set": running() }).answered().await }).await;
        }
    }

    /// M6 `halt`: stored before anything else happens, and kept until `ops retry` or `ops skip`. The first one stays: an
    /// event that fails in another lane meanwhile is behind the cursor and comes again after the repair.
    pub async fn halt(&self, id: &str, slot: &Slot, error: &str, attempts: usize) -> Halt {
        let _one = self.writes.lock().await;
        let Some(trouble) = self.with(id, |m| m.halted.is_none().then(|| Trouble { halted: true, ..m.remember(slot, true, error, attempts) })) else {
            return Halt::Stored;
        };
        let mut set = fields(Some(&trouble));
        set.insert(format!("failures.{}", slot.key()), attempts as i64);
        let mut open = doc! { "_id": id, "state": { "$ne": "halted" } };
        let position = slot.event_position();
        if let Some(position) = position {
            open.insert("skipped", doc! { "$ne": &slot.id });
            open.insert("$or", vec![doc! { "position": { "$lt": position } }, doc! { "position": Bson::Null }]);
        }
        let outcome = durably(id, "a halt", || async {
            loop {
                if self.rows().update_one(open.clone(), doc! { "$set": set.clone() }).answered().await?.matched_count > 0 {
                    return Ok(Halt::Stored);
                }
                let Some(row) = self.rows().find_one(doc! { "_id": id }).answered().await? else { return Ok(Halt::Lost) };
                if row.get_str("state") == Ok("halted") {
                    return Ok(Halt::Stored);
                }
                let skipped = row.get_array("skipped").is_ok_and(|s| s.iter().any(|event| event.as_str() == Some(&slot.id)));
                if position.is_some_and(|p| skipped || crate::cursor::position(&row) >= Some(p)) {
                    return Ok(Halt::Past);
                }
                // Neither: the document changed between the two calls.
            }
        })
        .await;
        match outcome {
            Halt::Stored => {
                tracing::error!(critical = true, subscription = id, event = %slot.id, r#type = %slot.ty, %error, "subscription halted; `ops retry {id}` tries the event again, `ops skip {id} {}` passes over it", slot.id);
                // Known only once it is stored: a halt whose write broke off is written again.
                self.with(id, |m| {
                    m.shown = Some(shown(Some(&trouble)));
                    m.halted = Some(trouble);
                });
            }
            Halt::Past => tracing::warn!(subscription = id, event = %slot.id, %error, "the event failed for good, and the stored cursor is past it"),
            Halt::Lost => tracing::error!(critical = true, subscription = id, event = %slot.id, %error, "the subscription has no document to store its halt in"),
        }
        outcome
    }

    /// True while the stored state of the subscription is halted.
    pub async fn is_halted(&self, id: &str) -> bool {
        durably(id, "the stored status", || self.row(id)).await.is_some_and(|row| row.state == SubscriptionState::Halted)
    }

    async fn halted_row(&self, id: &str) -> Result<Row, Refused> {
        if !self.subscriptions.iter().any(|s| s == id) {
            return Err(Refused::new("UNKNOWN_SUBSCRIPTION", format!("no subscription {id}")));
        }
        self.row(id).await?.filter(|row| row.state == SubscriptionState::Halted).ok_or_else(|| Self::not_halted(id))
    }

    fn not_halted(id: &str) -> Refused {
        Refused::new("NOT_HALTED", format!("subscription {id} is not halted"))
    }

    /// M6 `retry`: the halted event is tried again with fresh attempts; the worker goes on without a restart.
    pub async fn retry(&self, id: &str) -> Result<Value, Refused> {
        let row = self.halted_row(id).await?;
        self.release(id, &row, doc! { "$set": running(), "$unset": { "failures": "" } }, "retried").await
    }

    /// M6 `skip`: the worker passes over the halted event, and the cursor stays, since older events may still be open
    /// behind it; a failed read has no event to pass over.
    pub async fn skip(&self, id: &str, event_id: &str) -> Result<Value, Refused> {
        let row = self.halted_row(id).await?;
        let slot = row.slot();
        if slot.id != event_id || slot.event_position().is_none() {
            return Err(Refused::new("WRONG_EVENT", format!("subscription {id} is halted at {} {}, not at event {event_id}", slot.ty, slot.id)));
        }
        let released = self.release(id, &row, doc! { "$set": running(), "$addToSet": { "skipped": event_id }, "$unset": { "failures": "" } }, "skipped").await?;
        tracing::error!(critical = true, subscription = id, event = event_id, "subscription {id} skips event {event_id} by `ops skip`");
        Ok(released)
    }

    async fn release(&self, id: &str, row: &Row, update: Document, done: &str) -> Result<Value, Refused> {
        let slot = row.slot();
        let released = self.rows().update_one(doc! { "_id": id, "state": "halted", "event_id": &slot.id }, update).answered().await?;
        if released.matched_count != 1 {
            return Err(Self::not_halted(id));
        }
        Ok(json!({ done: id, "event": { "id": slot.id, "type": slot.ty } }))
    }

    /// Every declared subscription as the store holds it, sorted by id.
    pub async fn all(&self) -> Result<Vec<Row>, Failure> {
        let filter = doc! { "_id": { "$in": self.subscriptions.as_slice() } };
        let stored: Vec<Row> = self.db.collection::<Row>(SUBSCRIPTIONS).find(filter).answered().await?.try_collect().answered().await?;
        let mut rows: BTreeMap<String, Row> = self.subscriptions.iter().map(|id| (id.clone(), Row { id: id.clone(), ..Row::default() })).collect();
        rows.extend(stored.into_iter().map(|row| (row.id.clone(), row)));
        Ok(rows.into_values().collect())
    }

    /// The model name of the process manager `pm_<name>_1`.
    pub fn process(&self, id: &str) -> Result<String, Refused> {
        self.processes.iter().find(|name| process_id(name) == id).cloned().ok_or_else(|| Refused::new("UNKNOWN_PROCESS", format!("no process manager {id}")))
    }

    /// M6 `halted_processes`: the halted instances in instance-id order, at most `cap` per manager (`/health`);
    /// `ops status` lists all.
    pub async fn halted_processes(&self, cap: Option<usize>) -> Result<Vec<Value>, Failure> {
        let mut out = Vec::new();
        for process in self.processes.iter() {
            out.extend(crate::process::halted_instances(&self.db, process, cap).await?);
        }
        Ok(out)
    }
}

/// M6 `statuses`: every subscription in the 1002 section 3 shape.
pub fn statuses(rows: &[Row]) -> Vec<Value> {
    rows.iter().map(Row::entry).collect()
}

/// M6 `halted`: the halted entries.
pub fn halted(rows: &[Row]) -> Vec<Value> {
    rows.iter().filter(|r| r.state == SubscriptionState::Halted).map(Row::entry).collect()
}

/// M6 `degraded`: every subscription retrying for longer than five minutes, `{ id, since, error }`.
pub fn degraded(rows: &[Row], now: chrono::DateTime<chrono::Utc>) -> Vec<Value> {
    let limit = now - DEGRADED_AFTER;
    rows.iter()
        .filter(|r| r.state == SubscriptionState::Retrying)
        .filter(|r| r.since.as_deref().and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok()).is_some_and(|s| s < limit))
        .map(|r| json!({ "id": r.id, "since": r.since, "error": r.error }))
        .collect()
}

/// Why the repair CLI did not act: a 1001 M16 error code and its text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub code: &'static str,
    pub message: String,
}

impl Refused {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self { code, message: message.into() }
    }

    pub fn store(message: impl Into<String>) -> Self {
        Self::new("STORE_UNAVAILABLE", message)
    }

    /// The exit code of 1001 M16: 1 refused, 2 unknown id, 3 store error.
    pub fn exit(&self) -> u8 {
        match self.code {
            "NOT_HALTED" | "WRONG_EVENT" => 1,
            "UNKNOWN_SUBSCRIPTION" | "UNKNOWN_PROCESS" | "UNKNOWN_INSTANCE" => 2,
            _ => 3,
        }
    }

    pub fn body(&self) -> Value {
        json!({ "error": self.code, "message": self.message })
    }
}

/// A store error: a setting the store refuses is MISCONFIGURED, anything else STORE_UNAVAILABLE.
impl From<Failure> for Refused {
    fn from(failure: Failure) -> Self {
        if failure.misconfigured {
            Self::new("MISCONFIGURED", failure.message)
        } else if failure.is_transient() {
            Self::store(failure.message)
        } else {
            Self::store(format!("the store failed: {}", failure.message))
        }
    }
}

impl From<mongodb::error::Error> for Refused {
    fn from(error: mongodb::error::Error) -> Self {
        Failure::from(error).into()
    }
}

/// A process manager's subscription id (1001 section 4).
pub fn process_id(name: &str) -> String {
    format!("pm_{}_1", snake(name))
}

/// A model name as operators see it in ids and collections (1001 section 4).
pub fn snake(name: &str) -> String {
    name.replace(['-', '.', ' '], "_")
}
