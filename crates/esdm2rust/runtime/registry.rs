//! M6 `registry`: every subscription's state, its strike counts and its halt. The worker keeps
//! them in the `subscriptions` collection (status store port), so the api reads them from there,
//! a restart never clears a halt or a count (D5), and only the repair CLI lifts a halt.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mongodb::Database;
use mongodb::bson::{Bson, Document, doc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::failure::{DETERMINISTIC_ATTEMPTS, Failure};

/// The collection that holds every subscription's cursor and status (1001 section 4).
pub const SUBSCRIPTIONS: &str = "subscriptions";
/// Halted instances `/health` lists per process manager; `ops status` lists every one.
pub const HALTED_LIST_CAP: usize = 100;
/// The event type a failed read of the feed reports, with the cursor it read after as its id (D3).
pub const READ_AFTER: &str = "read-after";
/// A subscription retrying longer than this shows as degraded in `/health` (D3).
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
    pub fn read(after: Option<&str>) -> Self {
        Self { id: after.unwrap_or("start").to_owned(), ty: READ_AFTER.to_owned() }
    }

    /// The field its strikes are counted under: reads and events never share one.
    fn key(&self) -> String {
        if self.ty == READ_AFTER { format!("r{}", self.id) } else { format!("e{}", self.id) }
    }
}

/// What a subscription does now (1002 section 3); stored and shown in lower case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SubscriptionState {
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

/// One stored subscription row: the cursor (M7) and the 1002 status fields side by side.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Row {
    #[serde(rename = "_id")]
    pub id: String,
    #[serde(default)]
    pub position: Option<String>,
    #[serde(default)]
    pub seq: Option<i64>,
    #[serde(default)]
    pub state: Option<SubscriptionState>,
    #[serde(default)]
    pub event_id: Option<String>,
    #[serde(default)]
    pub event_type: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub attempts: Option<i64>,
    #[serde(default)]
    pub since: Option<String>,
    #[serde(default)]
    pub counts: BTreeMap<String, i64>,
    #[serde(default)]
    pub skips: Vec<Skip>,
}

/// An event the operator passed over with `ops skip`; dropped once the cursor is past it.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Skip {
    pub id: String,
    pub seq: i64,
}

impl Row {
    fn halted(&self) -> bool {
        self.state == Some(SubscriptionState::Halted)
    }

    /// The 1002 section 3 entry.
    pub fn entry(&self) -> Value {
        let state = self.state.unwrap_or(SubscriptionState::Running).as_str();
        if state == "running" {
            return json!({ "id": self.id, "state": state, "event": null, "error": null, "attempts": 0, "since": self.since });
        }
        json!({
            "id": self.id,
            "state": state,
            "event": { "id": self.event_id.clone().unwrap_or_default(), "type": self.event_type.clone().unwrap_or_default() },
            "error": self.error.clone().unwrap_or_default(),
            "attempts": self.attempts.unwrap_or_default(),
            "since": self.since.clone().unwrap_or_default(),
        })
    }
}

/// What a subscription is stuck on in this process: the slot, the last error and the strikes so far.
#[derive(Debug, Clone)]
struct Stuck {
    slot: Slot,
    error: String,
    attempts: usize,
    since: String,
}

#[derive(Debug, Clone, Default)]
struct Status {
    halted: Option<Stuck>,
    /// The halt is in the store; from then on only the repair CLI writes this row's status.
    halt_stored: bool,
    /// What is retried right now: one entry per slot.
    retrying: Vec<Stuck>,
    since: String,
    counts: HashMap<String, usize>,
    /// The status in the store may be behind this one.
    dirty: bool,
}

/// What the store shows of a status: a write that changes none of it is left out.
type Shown = (SubscriptionState, Option<String>, Option<String>, usize);

impl Status {
    fn shown(&self) -> Shown {
        let row = self.row("");
        (row.state.unwrap_or(SubscriptionState::Running), row.event_id, row.event_type, row.attempts.unwrap_or_default() as usize)
    }

    fn row(&self, id: &str) -> Row {
        // With lanes several events fail at once: the halt wins, else the oldest in the log, never the last one written.
        let oldest = self.retrying.iter().min_by_key(|s| position(&s.slot.id));
        let (state, stuck) = match (&self.halted, oldest) {
            (Some(halted), _) => (SubscriptionState::Halted, Some(halted)),
            (None, Some(retry)) => (SubscriptionState::Retrying, Some(retry)),
            (None, None) => (SubscriptionState::Running, None),
        };
        Row {
            id: id.to_owned(),
            state: Some(state),
            event_id: stuck.map(|s| s.slot.id.clone()),
            event_type: stuck.map(|s| s.slot.ty.clone()),
            error: stuck.map(|s| s.error.clone()),
            attempts: Some(stuck.map_or(0, |s| s.attempts as i64)),
            since: Some(stuck.map_or_else(|| self.since.clone(), |s| s.since.clone())),
            ..Row::default()
        }
    }
}

/// The status store port: in memory for the unit tests, the `subscriptions` collection otherwise.
#[derive(Clone)]
enum Statuses {
    Memory(Arc<Mutex<Memory>>),
    Mongo(Database),
}

#[derive(Default)]
struct Memory {
    rows: BTreeMap<String, Row>,
    processes: BTreeMap<(String, String), Value>,
}

/// An event's place in the log, for telling the older of two stuck events; the read at `start` is before all.
fn position(id: &str) -> i64 {
    id.parse().unwrap_or(-1)
}

/// Writes until the store takes it: a count or a halt that is lost would give an event fresh tries.
/// A store that refuses the write for good is logged; the worker's heartbeat writes the status again.
async fn durably<T, F, Fut>(id: &str, what: &str, mut write: F) -> Option<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, Failure>>,
{
    for attempt in 1.. {
        match write().await {
            Ok(done) => return Some(done),
            Err(failure) if failure.transient => tokio::time::sleep(crate::failure::delay(attempt)).await,
            Err(failure) => {
                tracing::error!(subscription = id, error = %failure.message, "{what} failed");
                return None;
            }
        }
    }
    unreachable!("the tries never run out")
}

fn now() -> String {
    chrono::Utc::now().to_rfc3339()
}

/// Every subscription's state, as the worker writes it and `/health` reads it.
#[derive(Clone)]
pub struct Registry {
    model: Arc<Mutex<BTreeMap<String, Status>>>,
    store: Statuses,
    writes: Arc<tokio::sync::Mutex<()>>,
    /// The subscription ids and process managers the app declares, for the read side.
    subscriptions: Arc<Vec<String>>,
    processes: Arc<Vec<String>>,
}

impl Default for Registry {
    fn default() -> Self {
        Self::memory()
    }
}

impl Registry {
    pub fn memory() -> Self {
        Self::with(Statuses::Memory(Arc::default()), Vec::new(), Vec::new())
    }

    /// A registry on the read store; `processes` are the model names of the process managers.
    pub fn mongo(db: Database, subscriptions: Vec<String>, processes: Vec<String>) -> Self {
        Self::with(Statuses::Mongo(db), subscriptions, processes)
    }

    /// The same store seen by a new process, as after a restart.
    #[cfg(test)]
    pub fn restarted(&self) -> Self {
        Self { model: Arc::default(), ..self.clone() }
    }

    fn with(store: Statuses, subscriptions: Vec<String>, processes: Vec<String>) -> Self {
        Self { model: Arc::default(), store, writes: Arc::default(), subscriptions: Arc::new(subscriptions), processes: Arc::new(processes) }
    }

    /// Changes this process's view of a subscription; only a change of what the store shows is written.
    fn update<T>(&self, id: &str, change: impl FnOnce(&mut Status) -> T) -> T {
        let mut model = self.model.lock().unwrap_or_else(|e| e.into_inner());
        let before = model.get(id).map(Status::shown);
        let status = model.entry(id.to_owned()).or_insert_with(|| Status { since: now(), ..Status::default() });
        let out = change(status);
        status.dirty |= before.is_none_or(|before| before != status.shown());
        out
    }

    // ------------------------------------------------------------ the worker's side

    /// M6 `register`: takes over a halt and the counts so far from the store, so a restart clears neither (D5).
    pub async fn register(&self, id: &str) {
        let stored = durably(id, "status read", || self.row(id)).await.flatten();
        self.update(id, |status| {
            let counts = stored.as_ref().map(|row| row.counts.iter().map(|(k, n)| (k.clone(), *n as usize)).collect()).unwrap_or_default();
            status.counts = counts;
            if let Some(row) = stored.filter(Row::halted) {
                let slot = Slot { id: row.event_id.clone().unwrap_or_default(), ty: row.event_type.clone().unwrap_or_default() };
                let attempts = row.attempts.unwrap_or_default() as usize;
                status.halted = Some(Stuck { slot, error: row.error.clone().unwrap_or_default(), attempts, since: row.since.clone().unwrap_or_else(now) });
                status.halt_stored = true;
            }
        });
        self.flush(id).await;
    }

    /// M6 `failed`: a failure of a slot under the rule. A transient one changes no count; a real
    /// one is counted in the store first, and the third halts. False once halted.
    pub async fn failed(&self, id: &str, slot: &Slot, failure: &Failure) -> bool {
        let attempts = if failure.transient { self.failures_of(id, slot) } else { self.count(id, slot).await };
        if !failure.transient && attempts >= DETERMINISTIC_ATTEMPTS {
            self.halt(id, slot, &failure.message, attempts).await;
            return false;
        }
        self.retrying(id, slot, &failure.message, attempts).await;
        true
    }

    /// The real failures of a slot so far, as stored before a restart or counted since.
    pub fn failures_of(&self, id: &str, slot: &Slot) -> usize {
        self.model.lock().unwrap_or_else(|e| e.into_inner()).get(id).and_then(|s| s.counts.get(&slot.key()).copied()).unwrap_or_default()
    }

    /// One more strike of a slot, stored before the step goes on and outside the failed step's own
    /// writes, so neither a rollback nor a restart gives it fresh tries.
    async fn count(&self, id: &str, slot: &Slot) -> usize {
        let key = slot.key();
        let counted = self.failures_of(id, slot) + 1;
        self.update(id, |s| s.counts.insert(key.clone(), counted));
        let key = &key;
        durably(id, "strike", || async move {
            match &self.store {
                Statuses::Memory(memory) => {
                    let mut memory = memory.lock().unwrap_or_else(|e| e.into_inner());
                    let row = memory.rows.entry(id.to_owned()).or_insert_with(|| Row { id: id.to_owned(), ..Row::default() });
                    row.counts.insert(key.clone(), counted as i64);
                    Ok(())
                }
                Statuses::Mongo(db) => {
                    let set = doc! { "$set": { format!("counts.{key}"): counted as i64 } };
                    db.collection::<Document>(SUBSCRIPTIONS).update_one(doc! { "_id": id }, set).upsert(true).await.map(|_| ()).map_err(Failure::from)
                }
            }
        })
        .await;
        counted
    }

    /// M6 `retrying`: the slot failed and is tried again; it shows as retrying since its first failure.
    pub async fn retrying(&self, id: &str, slot: &Slot, error: &str, attempts: usize) {
        self.update(id, |status| match status.retrying.iter_mut().find(|s| s.slot == *slot) {
            Some(known) => {
                known.error = error.to_owned();
                known.attempts = attempts;
            }
            None => status.retrying.push(Stuck { slot: slot.clone(), error: error.to_owned(), attempts, since: now() }),
        });
        self.flush(id).await;
    }

    /// A read retried through an outage answers again: the slot leaves `retrying`, its strikes stay.
    pub async fn reconnected(&self, id: &str, slot: &Slot) {
        self.update(id, |status| {
            let before = status.retrying.len();
            status.retrying.retain(|s| s.slot != *slot);
            if before > 0 && status.retrying.is_empty() {
                status.since = now();
            }
        });
        self.flush(id).await;
    }

    /// M6 `passed`: a retried slot got through; its strikes are gone, the other retries stay. A
    /// stored strike is cleared durably, or a later restart would count on from it.
    pub async fn passed(&self, id: &str, slot: &Slot) {
        let key = slot.key();
        let counted = self.update(id, |status| {
            let before = status.retrying.len();
            status.retrying.retain(|s| s.slot != *slot);
            if before > 0 && status.retrying.is_empty() {
                status.since = now();
            }
            status.counts.remove(&key).is_some()
        });
        if counted {
            let key = &key;
            durably(id, "cleared strike", || async move {
                match &self.store {
                    Statuses::Memory(memory) => {
                        if let Some(row) = memory.lock().unwrap_or_else(|e| e.into_inner()).rows.get_mut(id) {
                            row.counts.remove(key);
                        }
                        Ok(())
                    }
                    Statuses::Mongo(db) => {
                        let unset = doc! { "$unset": { format!("counts.{key}"): "" } };
                        db.collection::<Document>(SUBSCRIPTIONS).update_one(doc! { "_id": id }, unset).await.map(|_| ()).map_err(Failure::from)
                    }
                }
            })
            .await;
        }
        self.flush(id).await;
    }

    /// M6 `halt`: the subscription halts on the slot; the first halt stays until the repair CLI lifts it.
    pub async fn halt(&self, id: &str, slot: &Slot, error: &str, attempts: usize) {
        self.update(id, |status| {
            status.retrying.retain(|s| s.slot != *slot);
            // Two lanes can halt; the cursor waits before the older event, so that one is the halt on record.
            if status.halted.as_ref().is_none_or(|h| position(&slot.id) < position(&h.slot.id)) {
                status.halted = Some(Stuck { slot: slot.clone(), error: error.to_owned(), attempts, since: now() });
                status.halt_stored = false;
            }
        });
        tracing::error!(
            critical = true,
            subscription = id,
            event = %slot.id,
            r#type = %slot.ty,
            %error,
            attempts,
            "subscription halted; `ops retry` or `ops skip` resumes it after a fix"
        );
        durably(id, "halt", || self.write(id)).await;
    }

    /// Writes the status best effort: the store may be the one away, and the heartbeat writes it again.
    async fn flush(&self, id: &str) {
        if let Err(failure) = self.write(id).await {
            tracing::warn!(subscription = id, error = %failure.message, "status not stored, the next try writes it");
        }
    }

    /// Writes this process's view of the subscription to the store, one write at a time, so the
    /// last state wins. After the halt is stored, the row belongs to the repair CLI.
    async fn write(&self, id: &str) -> Result<(), Failure> {
        let _one_at_a_time = self.writes.lock().await;
        let Some((row, halted)) = ({
            let model = self.model.lock().unwrap_or_else(|e| e.into_inner());
            model.get(id).filter(|s| s.dirty && !s.halt_stored).map(|s| (s.row(id), s.halted.is_some()))
        }) else {
            return Ok(());
        };
        let written = match &self.store {
            Statuses::Memory(memory) => {
                let mut memory = memory.lock().unwrap_or_else(|e| e.into_inner());
                let stored = memory.rows.entry(id.to_owned()).or_insert_with(|| Row { id: id.to_owned(), ..Row::default() });
                (stored.state, stored.event_id, stored.event_type, stored.error, stored.attempts, stored.since) =
                    (row.state, row.event_id, row.event_type, row.error, row.attempts, row.since);
                Ok(())
            }
            Statuses::Mongo(db) => {
                let set = doc! {
                    "state": row.state.map(SubscriptionState::as_str), "event_id": row.event_id, "event_type": row.event_type,
                    "error": row.error, "attempts": row.attempts, "since": row.since,
                };
                db.collection::<Document>(SUBSCRIPTIONS).update_one(doc! { "_id": id }, doc! { "$set": set }).upsert(true).await.map(|_| ()).map_err(Failure::from)
            }
        };
        written?;
        let mut model = self.model.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(status) = model.get_mut(id) {
            status.dirty = false;
            status.halt_stored = halted;
        }
        Ok(())
    }

    /// Writes every status the store may be behind on; the worker calls it on its heartbeat.
    pub async fn resync(&self) {
        let dirty: Vec<String> = self.model.lock().unwrap_or_else(|e| e.into_inner()).iter().filter(|(_, s)| s.dirty).map(|(id, _)| id.clone()).collect();
        for id in dirty {
            self.flush(&id).await;
        }
    }

    /// Whether this process holds the subscription halted.
    pub fn is_halted(&self, id: &str) -> bool {
        self.model.lock().unwrap_or_else(|e| e.into_inner()).get(id).is_some_and(|s| s.halted.is_some())
    }

    /// Waits until the repair CLI lifted the halt in the store, then takes it back up.
    pub async fn until_lifted(&self, id: &str, poll: Duration) {
        loop {
            match self.row(id).await {
                Ok(row) if !row.as_ref().is_some_and(Row::halted) => break,
                Ok(_) => {}
                Err(error) => tracing::warn!(subscription = id, %error, "halt not read, retrying"),
            }
            tokio::time::sleep(poll).await;
        }
        self.update(id, |status| {
            *status = Status { since: now(), ..Status::default() };
        });
        self.flush(id).await;
        tracing::info!(subscription = id, "halt lifted, resuming at the cursor");
    }

    /// The events the operator passed over for this subscription.
    pub async fn skips(&self, id: &str) -> Vec<String> {
        self.row(id).await.ok().flatten().map(|row| row.skips.into_iter().map(|s| s.id).collect()).unwrap_or_default()
    }

    // ------------------------------------------------------------ the repair CLI's side (D5)

    /// The halted row of a subscription the app declares, or why the repair CLI cannot act on it.
    async fn halted_row(&self, id: &str) -> Result<(Row, Slot), Refused> {
        let row = self.row(id).await?;
        let known = row.is_some() || self.subscriptions.iter().any(|s| s == id);
        let Some(row) = row.filter(Row::halted) else {
            return Err(if known { Refused::new("NOT_HALTED", format!("subscription {id} is not halted")) } else { Refused::new("UNKNOWN_SUBSCRIPTION", format!("no subscription {id}")) });
        };
        let slot = Slot { id: row.event_id.clone().unwrap_or_default(), ty: row.event_type.clone().unwrap_or_default() };
        Ok((row, slot))
    }

    /// M6 `retry`: lifts a halt; the slot it halted on gets its tries anew.
    pub async fn retry(&self, id: &str) -> Result<Value, Refused> {
        let (_, slot) = self.halted_row(id).await?;
        self.lift(id, &slot, None).await?;
        Ok(json!({ "retried": id, "event": { "id": slot.id, "type": slot.ty } }))
    }

    /// M6 `skip`: lifts a halt on `event_id` and passes that event over; a halted read cannot be skipped.
    pub async fn skip(&self, id: &str, event_id: &str) -> Result<Value, Refused> {
        let (_, slot) = self.halted_row(id).await?;
        if slot.ty == READ_AFTER {
            return Err(Refused::new("WRONG_EVENT", format!("subscription {id} halted reading after {:?}, which no skip gets past: fix the store and retry", slot.id)));
        }
        if slot.id != event_id {
            return Err(Refused::new("WRONG_EVENT", format!("subscription {id} halted on event {}, not on {event_id}", slot.id)));
        }
        self.lift(id, &slot, Some(Skip { id: event_id.to_owned(), seq: event_id.parse().unwrap_or(-1) })).await?;
        tracing::error!(critical = true, subscription = id, event = event_id, r#type = %slot.ty, "event passed over by `ops skip`");
        Ok(json!({ "skipped": id, "event": { "id": slot.id, "type": slot.ty } }))
    }

    async fn lift(&self, id: &str, slot: &Slot, skip: Option<Skip>) -> Result<(), Refused> {
        let since = now();
        match &self.store {
            Statuses::Memory(memory) => {
                let mut memory = memory.lock().unwrap_or_else(|e| e.into_inner());
                let row = memory.rows.get_mut(id).ok_or_else(|| Refused::new("UNKNOWN_SUBSCRIPTION", id))?;
                row.counts.clear();
                row.skips.extend(skip);
                (row.state, row.event_id, row.event_type, row.error, row.attempts, row.since) = (Some(SubscriptionState::Running), None, None, None, Some(0), Some(since));
                Ok(())
            }
            Statuses::Mongo(db) => {
                let mut update = doc! {
                    "$set": { "state": "running", "event_id": Bson::Null, "event_type": Bson::Null, "error": Bson::Null, "attempts": 0_i64, "since": since },
                    "$unset": { "counts": "" },
                };
                if let Some(skip) = skip {
                    update.insert("$addToSet", doc! { "skips": { "id": skip.id, "seq": skip.seq } });
                }
                let filter = doc! { "_id": id, "state": "halted", "event_id": &slot.id };
                let done = db.collection::<Document>(SUBSCRIPTIONS).update_one(filter, update).await?;
                if done.matched_count == 0 { Err(Refused::new("NOT_HALTED", format!("subscription {id} changed meanwhile, read `ops status` again"))) } else { Ok(()) }
            }
        }
    }

    // ------------------------------------------------------------ the read side (/health, `ops status`)

    async fn row(&self, id: &str) -> Result<Option<Row>, Failure> {
        match &self.store {
            Statuses::Memory(memory) => Ok(memory.lock().unwrap_or_else(|e| e.into_inner()).rows.get(id).cloned()),
            Statuses::Mongo(db) => {
                let found = db.collection::<Document>(SUBSCRIPTIONS).find_one(doc! { "_id": id }).await?;
                found.map(|d| mongodb::bson::from_document(d).map_err(|e| Failure::fatal(e.to_string()))).transpose()
            }
        }
    }

    /// The rows of the subscriptions the app declares or this process runs, in id order; a row a
    /// removed subscription left behind is not shown.
    async fn rows(&self) -> Result<Vec<Row>, Failure> {
        let mut known: std::collections::BTreeSet<String> = self.subscriptions.iter().cloned().collect();
        known.extend(self.model.lock().unwrap_or_else(|e| e.into_inner()).keys().cloned());
        let mut rows: BTreeMap<String, Row> = match &self.store {
            Statuses::Memory(memory) => memory.lock().unwrap_or_else(|e| e.into_inner()).rows.clone(),
            Statuses::Mongo(db) => {
                use futures::TryStreamExt;
                let ids: Vec<&String> = known.iter().collect();
                let found: Vec<Document> = db.collection::<Document>(SUBSCRIPTIONS).find(doc! { "_id": { "$in": ids } }).await?.try_collect().await?;
                found.into_iter().filter_map(|d| mongodb::bson::from_document::<Row>(d).ok()).map(|r| (r.id.clone(), r)).collect()
            }
        };
        rows.retain(|id, _| known.contains(id));
        for id in known {
            rows.entry(id.clone()).or_insert_with(|| Row { id, ..Row::default() });
        }
        Ok(rows.into_values().collect())
    }

    /// M6 `statuses`: every subscription in the 1002 section 3 shape.
    pub async fn statuses(&self) -> Result<Vec<Value>, Failure> {
        Ok(self.rows().await?.iter().map(Row::entry).collect())
    }

    /// M6 `halted`: the halted entries.
    pub async fn halted(&self) -> Result<Vec<Value>, Failure> {
        Ok(self.rows().await?.iter().filter(|r| r.halted()).map(Row::entry).collect())
    }

    /// M6 `degraded`: every subscription retrying for longer than five minutes, `{ id, since, error }`.
    pub async fn degraded(&self) -> Result<Vec<Value>, Failure> {
        let limit = chrono::Utc::now() - chrono::TimeDelta::from_std(DEGRADED_AFTER).unwrap_or_default();
        Ok(self
            .rows()
            .await?
            .into_iter()
            .filter(|r| r.state == Some(SubscriptionState::Retrying))
            .filter(|r| r.since.as_deref().and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok()).is_some_and(|s| s < limit))
            .map(|r| json!({ "id": r.id, "since": r.since, "error": r.error }))
            .collect())
    }

    /// M6 `halt_process`: an instance halted (0006 section 8, 1002 section 12). Its instance record
    /// already holds the halt on the read store; the in-memory store keeps the entry here.
    pub fn halt_process(&self, entry: Value) {
        tracing::error!(critical = true, process = %entry["id"], instance = %entry["instance"], error = %entry["error"], "process instance halted; `ops retry-instance` or `ops skip-instance` resumes it after a fix");
        if let Statuses::Memory(memory) = &self.store {
            let key = (entry["id"].as_str().unwrap_or_default().to_owned(), entry["instance"].as_str().unwrap_or_default().to_owned());
            memory.lock().unwrap_or_else(|e| e.into_inner()).processes.entry(key).or_insert(entry);
        }
    }

    /// The read store, for the process instance commands of the repair CLI.
    pub fn db(&self) -> Option<&Database> {
        match &self.store {
            Statuses::Mongo(db) => Some(db),
            Statuses::Memory(_) => None,
        }
    }

    /// The model name of the process manager `pm_<name>_1`.
    pub fn process(&self, id: &str) -> Result<String, Refused> {
        self.processes.iter().find(|name| process_id(name) == id).cloned().ok_or_else(|| Refused::new("UNKNOWN_PROCESS", format!("no process manager {id}")))
    }

    /// M6 `halted_processes`: `{ id, instance, command, error, attempts, since }` per halted instance
    /// (D10), in instance-id order and at most `cap` per manager (`/health`); `ops status` lists all.
    pub async fn halted_processes(&self, cap: Option<usize>) -> Result<Vec<Value>, Failure> {
        match &self.store {
            Statuses::Memory(memory) => {
                let mut all: Vec<Value> = memory.lock().unwrap_or_else(|e| e.into_inner()).processes.values().cloned().collect();
                all.sort_by(|a, b| (a["id"].as_str(), a["instance"].as_str()).cmp(&(b["id"].as_str(), b["instance"].as_str())));
                let mut kept: Vec<Value> = Vec::new();
                for entry in all {
                    if cap.is_none_or(|cap| kept.iter().filter(|k| k["id"] == entry["id"]).count() < cap) {
                        kept.push(entry);
                    }
                }
                Ok(kept)
            }
            Statuses::Mongo(db) => {
                let mut out = Vec::new();
                for process in self.processes.iter() {
                    out.extend(crate::process::halted_instances(db, process, cap).await?);
                }
                Ok(out)
            }
        }
    }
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
            "NOT_HALTED" | "WRONG_EVENT" | "WRONG_COMMAND" => 1,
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
        } else if failure.transient {
            Self::store(failure.message)
        } else {
            Self::store(format!("the read store failed: {}", failure.message))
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

#[cfg(test)]
mod tests {
    use super::*;

    fn real(message: &str) -> Failure {
        Failure::fatal(message)
    }

    #[tokio::test]
    async fn a_real_failure_counts_in_the_store_and_a_transient_one_changes_nothing() {
        let registry = Registry::memory();
        let slot = Slot::event("7", "t");
        registry.register("s").await;
        assert!(registry.failed("s", &slot, &real("boom")).await);
        assert!(registry.failed("s", &slot, &Failure::transient("lost race")).await);
        assert_eq!(registry.row("s").await.unwrap().unwrap().counts["e7"], 1, "a transient failure counted");
        let entry = &registry.statuses().await.unwrap()[0];
        assert_eq!((&entry["state"], &entry["attempts"], &entry["event"]["id"]), (&json!("retrying"), &json!(1), &json!("7")));
        assert!(registry.failed("s", &slot, &real("boom")).await);
        assert!(!registry.failed("s", &slot, &real("boom")).await, "the third real failure halts");
        let halted = registry.halted().await.unwrap();
        assert_eq!((&halted[0]["attempts"], &halted[0]["error"]), (&json!(3), &json!("boom")));
    }

    /// The registries the status tests run on: in memory, and on the read store when one is named.
    async fn registries() -> Vec<Registry> {
        let mut all = vec![Registry::memory()];
        if let Ok(url) = std::env::var("STORE_TEST_MONGODB_URL") {
            let client = mongodb::Client::with_uri_str(&url).await.expect("the test read store");
            let db = client.database(&format!("registry_test_{}", uuid::Uuid::new_v4().simple()));
            all.push(Registry::mongo(db, vec!["s".to_owned()], Vec::new()));
        }
        all
    }

    #[tokio::test]
    async fn two_lanes_report_the_oldest_stuck_event_never_the_last_one_updated() {
        for registry in registries().await {
            registry.register("s").await;
            let (early, late) = (Slot::event("7", "t"), Slot::event("12", "t"));
            let shown = |registry: Registry| async move {
                let entry = registry.statuses().await.unwrap().into_iter().find(|e| e["id"] == "s").unwrap();
                (entry["state"].clone(), entry["event"]["id"].clone())
            };
            // The later lane fails first, then the earlier one: the earlier one is what holds the cursor.
            registry.failed("s", &late, &Failure::transient("lost race")).await;
            registry.failed("s", &early, &real("boom")).await;
            assert_eq!(shown(registry.clone()).await, (json!("retrying"), json!("7")));
            // The later lane passing leaves the earlier one stuck, not an OK subscription.
            registry.failed("s", &late, &real("boom")).await;
            registry.passed("s", &late).await;
            assert_eq!(shown(registry.clone()).await, (json!("retrying"), json!("7")));
            registry.failed("s", &late, &real("again")).await;
            registry.passed("s", &early).await;
            assert_eq!(shown(registry.clone()).await, (json!("retrying"), json!("12")));
            registry.passed("s", &late).await;
            assert_eq!(shown(registry.clone()).await.0, json!("running"));
            if let Some(db) = registry.db() {
                db.drop().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn when_two_lanes_halt_the_older_event_is_the_halt_on_record() {
        for registry in registries().await {
            registry.register("s").await;
            registry.halt("s", &Slot::event("12", "t"), "later lane", 3).await;
            registry.halt("s", &Slot::event("7", "t"), "earlier lane", 3).await;
            registry.halt("s", &Slot::event("15", "t"), "third lane", 3).await;
            let halted = registry.halted().await.unwrap();
            assert_eq!((&halted[0]["event"]["id"], &halted[0]["error"]), (&json!("7"), &json!("earlier lane")));
            if let Some(db) = registry.db() {
                db.drop().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn a_restart_keeps_the_count_and_the_halt() {
        let registry = Registry::memory();
        let slot = Slot::event("9", "t");
        registry.register("s").await;
        registry.failed("s", &slot, &real("boom")).await;
        registry.failed("s", &slot, &real("boom")).await;
        // A new process on the same store: one more real failure halts, the count did not start over.
        let restarted = registry.restarted();
        restarted.register("s").await;
        assert!(!restarted.failed("s", &slot, &real("boom")).await);
        let again = registry.restarted();
        again.register("s").await;
        assert!(again.is_halted("s"), "a restart cleared the halt");
        assert_eq!(again.halted().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn the_first_halt_stays_and_only_the_repair_cli_lifts_it() {
        let registry = Registry::memory();
        registry.register("s").await;
        registry.retrying("s", &Slot::event("7", "t"), "lost race", 0).await;
        registry.halt("s", &Slot::event("9", "t"), "boom", 3).await;
        // Neither a pass, a retry, a lost feed nor a second halt may hide the first halt.
        registry.passed("s", &Slot::event("7", "t")).await;
        registry.retrying("s", &Slot::event("11", "t"), "lost race", 1).await;
        registry.retrying("s", &Slot::read(Some("11")), "the feed ended", 0).await;
        registry.halt("s", &Slot::event("12", "t"), "later", 3).await;
        let halted = registry.halted().await.unwrap();
        assert_eq!((&halted[0]["event"], &halted[0]["error"]), (&json!({ "id": "9", "type": "t" }), &json!("boom")));
        assert_eq!(registry.skip("s", "12").await.unwrap_err().code, "WRONG_EVENT", "a skip names the event it halted on");
        assert_eq!(registry.retry("other").await.unwrap_err().exit(), 2);
        registry.skip("s", "9").await.unwrap();
        assert!(registry.halted().await.unwrap().is_empty());
        assert_eq!(registry.skips("s").await, ["9"]);
        // The worker's later writes do not bring the lifted halt back.
        registry.retrying("s", &Slot::event("13", "t"), "lost race", 0).await;
        assert!(registry.halted().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_halted_read_is_retried_but_never_skipped() {
        let registry = Registry::memory();
        registry.register("s").await;
        let read = Slot::read(Some("41"));
        for _ in 0..DETERMINISTIC_ATTEMPTS {
            registry.failed("s", &read, &real("the cursor is no event id")).await;
        }
        let halted = registry.halted().await.unwrap();
        assert_eq!(halted[0]["event"], json!({ "id": "41", "type": READ_AFTER }));
        assert_eq!(registry.skip("s", "41").await.unwrap_err().code, "WRONG_EVENT");
        assert_eq!(registry.retry("s").await.unwrap(), json!({ "retried": "s", "event": { "id": "41", "type": READ_AFTER } }));
        assert_eq!(registry.retry("s").await.unwrap_err().code, "NOT_HALTED");
        assert!(registry.row("s").await.unwrap().unwrap().counts.is_empty(), "a retry gives the read its tries anew");
    }

    #[tokio::test]
    async fn a_subscription_retrying_for_five_minutes_is_degraded() {
        let registry = Registry::memory();
        registry.register("s").await;
        registry.retrying("s", &Slot::read(None), "dns error", 0).await;
        assert!(registry.degraded().await.unwrap().is_empty());
        if let Statuses::Memory(memory) = &registry.store {
            let old = (chrono::Utc::now() - chrono::TimeDelta::minutes(6)).to_rfc3339();
            memory.lock().unwrap().rows.get_mut("s").unwrap().since = Some(old);
        }
        let degraded = registry.degraded().await.unwrap();
        assert_eq!((degraded.len(), &degraded[0]["error"]), (1, &json!("dns error")));
    }

    #[test]
    fn a_read_before_the_first_event_is_shown_at_start() {
        assert_eq!(Slot::read(None), Slot { id: "start".to_owned(), ty: READ_AFTER.to_owned() });
    }

    #[tokio::test]
    async fn a_retry_gives_every_event_of_the_subscription_its_tries_anew() {
        for registry in registries().await {
            registry.register("s").await;
            registry.failed("s", &Slot::event("7", "t"), &real("other lane")).await;
            for _ in 0..DETERMINISTIC_ATTEMPTS {
                registry.failed("s", &Slot::event("5", "t"), &real("boom")).await;
            }
            registry.retry("s").await.unwrap();
            assert!(registry.row("s").await.unwrap().unwrap().counts.is_empty(), "a count of another event outlived the retry");
            if let Some(db) = registry.db() {
                db.drop().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn a_retry_of_the_same_outage_is_written_once() {
        let Some(registry) = registries().await.pop().filter(|r| r.db().is_some()) else { return };
        let db = registry.db().unwrap().clone();
        let read = Slot::read(Some("4"));
        registry.register("s").await;
        registry.failed("s", &read, &Failure::transient("down")).await;
        db.collection::<Document>(SUBSCRIPTIONS).delete_one(doc! { "_id": "s" }).await.unwrap();
        registry.failed("s", &read, &Failure::transient("still down")).await;
        assert!(registry.row("s").await.unwrap().is_none(), "each retry of one outage wrote the status again");
        registry.failed("s", &read, &real("refused")).await;
        assert_eq!(registry.row("s").await.unwrap().unwrap().attempts, Some(1), "a counted failure is a new status");
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn the_app_shows_only_the_subscriptions_it_declares() {
        let Some(registry) = registries().await.pop().filter(|r| r.db().is_some()) else { return };
        let db = registry.db().unwrap().clone();
        let gone = doc! { "_id": "projection_gone_1", "state": "halted", "event_id": "3", "event_type": "t", "error": "old", "attempts": 3_i64, "since": now() };
        db.collection::<Document>(SUBSCRIPTIONS).insert_one(gone).await.unwrap();
        let ids: Vec<Value> = registry.statuses().await.unwrap().iter().map(|s| s["id"].clone()).collect();
        assert_eq!(ids, [json!("s")], "a row the app no longer declares is shown");
        assert!(registry.halted().await.unwrap().is_empty(), "a row the app no longer declares halts it");
        db.drop().await.unwrap();
    }

    /// A read store behind a door: shut, it drops every connection, open or new; open, it reaches the real one.
    async fn door(real: &str) -> (String, tokio::sync::watch::Sender<bool>) {
        let target = real.trim_start_matches("mongodb://").split(['/', '?']).next().unwrap().to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("mongodb://{}/?directConnection=true&serverSelectionTimeoutMS=300&heartbeatFrequencyMS=500", listener.local_addr().unwrap());
        let (open, watch) = tokio::sync::watch::channel(true);
        tokio::spawn(async move {
            while let Ok((mut inbound, _)) = listener.accept().await {
                let mut shut = watch.clone();
                if !*shut.borrow_and_update() {
                    continue;
                }
                let target = target.clone();
                tokio::spawn(async move {
                    let Ok(mut outbound) = tokio::net::TcpStream::connect(&target).await else { return };
                    tokio::select! {
                        _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                        _ = shut.wait_for(|open| !*open) => {}
                    }
                });
            }
        });
        (url, open)
    }

    // A count or a halt lost to an outage would give the event fresh tries after a restart.
    #[tokio::test]
    async fn a_count_and_a_halt_are_stored_before_the_step_goes_on_even_through_an_outage() {
        let Ok(real_url) = std::env::var("STORE_TEST_MONGODB_URL") else { return };
        let (url, open) = door(&real_url).await;
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("registry_test_{}", uuid::Uuid::new_v4().simple()));
        let registry = Registry::mongo(db.clone(), vec!["s".to_owned()], Vec::new());
        registry.register("s").await;
        let slot = Slot::event("7", "t");
        assert!(registry.failed("s", &slot, &real("boom")).await);
        for halts in [false, true] {
            open.send_replace(false);
            let (r, s) = (registry.clone(), slot.clone());
            let pending = tokio::spawn(async move { r.failed("s", &s, &real("boom")).await });
            tokio::time::sleep(Duration::from_millis(1500)).await;
            assert!(!pending.is_finished(), "the step went on before its count was stored (halts: {halts})");
            open.send_replace(true);
            assert_eq!(pending.await.unwrap(), !halts);
        }
        let stored = registry.row("s").await.unwrap().unwrap();
        assert_eq!((stored.state, stored.attempts), (Some(SubscriptionState::Halted), Some(3)));
        db.drop().await.unwrap();
    }

    /// 101 halted instances written in reverse id order: `/health` lists the first 100 by
    /// instance id, `ops status` every one.
    #[tokio::test]
    async fn health_lists_at_most_100_halted_instances_per_manager_ops_status_all() {
        let Ok(url) = std::env::var("STORE_TEST_MONGODB_URL") else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("registry_test_{}", uuid::Uuid::new_v4().simple()));
        let rows = db.collection::<Document>(&crate::process::instances("loan-watch"));
        let halted = |n: usize| doc! { "_id": format!("i{n:03}"), "state": {}, "position": 0_i64, "retired": false, "retiredAt": null, "timers": {}, "nextDue": null, "outbox": [],
            "halted": { "command": { "id": format!("c{n}"), "type": "charge-fine" }, "event": null, "error": "refused", "attempts": 3_i64, "since": "2026-12-01T00:00:00.000Z" }, "parked": false };
        rows.insert_many((0..=100).rev().map(halted)).await.unwrap();
        let registry = Registry::mongo(db.clone(), Vec::new(), vec!["loan-watch".to_owned()]);
        let health: Vec<String> = registry.halted_processes(Some(HALTED_LIST_CAP)).await.unwrap().iter().map(|e| e["instance"].as_str().unwrap().to_owned()).collect();
        assert_eq!((health.len(), health[0].as_str(), health[99].as_str()), (100, "i000", "i099"));
        assert_eq!(registry.halted_processes(None).await.unwrap().len(), 101);
        db.drop().await.unwrap();
    }
}
