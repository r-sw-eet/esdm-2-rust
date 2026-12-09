//! The engine of loan-watch on a read store of its own, with steps and sends that do what a test says.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
use mongodb::Collection;
use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use crate::AppState;
use crate::failure::Failure;
use crate::kit::{App, Watched, eventually};
use crate::process::{self, Engine, FeedEvent, Instance, Process, Reacted, Step, Trigger};
use crate::processes::LoanWatch;

#[derive(Clone)]
pub enum Does {
    Works,
    Fails(Failure),
    Panics,
    /// A panic whose payload has no text.
    Unreadable,
    /// A send that takes effect, and whose answer is lost.
    LosesTheAnswer,
}

impl Does {
    pub fn boom() -> Self {
        Self::Fails(Failure::fatal("boom"))
    }

    pub fn away() -> Self {
        Self::Fails(Failure::transient("away"))
    }

    fn go(self) -> Result<(), Failure> {
        match self {
            Self::Works => Ok(()),
            Self::Fails(failure) => Err(failure),
            Self::Panics => panic!("boom"),
            Self::Unreadable => std::panic::panic_any(7_u8),
            Self::LosesTheAnswer => Err(Failure::transient("no answer")),
        }
    }
}

type Aside = Box<dyn FnMut() + Send>;
type Meanwhile = Box<dyn FnMut() -> BoxFuture<'static, ()> + Send>;

/// What happens in turn, then for ever; every run is counted.
#[derive(Clone)]
pub struct Plan(Arc<Mutex<(VecDeque<Does>, Does)>>);

impl Plan {
    fn new() -> Self {
        Self(Arc::new(Mutex::new((VecDeque::new(), Does::Works))))
    }

    pub fn set(&self, turns: impl IntoIterator<Item = Does>, then: Does) {
        *self.0.lock().expect("a plan") = (turns.into_iter().collect(), then);
    }

    fn next(&self) -> Does {
        let mut plan = self.0.lock().expect("a plan");
        plan.0.pop_front().unwrap_or_else(|| plan.1.clone())
    }
}

#[derive(Clone, Default)]
pub struct Newest(pub Arc<Mutex<(Option<Answers>, usize)>>);

pub type Answers = Box<dyn FnMut() -> Result<Option<i64>, Failure> + Send>;

impl Newest {
    pub fn is(&self, answers: impl FnMut() -> Result<Option<i64>, Failure> + Send + 'static) {
        self.0.lock().expect("the log").0 = Some(Box::new(answers));
    }

    pub fn asked(&self) -> usize {
        self.0.lock().expect("the log").1
    }
}

/// loan-watch with a plan for its steps and a receiver for its commands.
#[derive(Clone)]
pub struct Acts {
    pub steps: Plan,
    pub sends: Plan,
    pub stepped: Arc<Mutex<usize>>,
    pub sent: Arc<Mutex<Vec<(String, String, Value)>>>,
    /// The commands that took effect, each id once.
    pub effects: Arc<Mutex<Vec<(String, String, Value)>>>,
    pub in_step: Arc<Mutex<Option<Aside>>>,
    pub in_send: Arc<Mutex<Option<Meanwhile>>>,
    /// The step of an event of this type takes so long.
    pub slow: Option<(&'static str, Duration)>,
    /// The commands go to the write side of the app.
    pub really: bool,
    /// What the log answers for its newest position, in turn and then for ever.
    pub newest: Newest,
}

impl Acts {
    pub fn new() -> Self {
        Self { steps: Plan::new(), sends: Plan::new(), stepped: Arc::default(), sent: Arc::default(), effects: Arc::default(), in_step: Arc::default(), in_send: Arc::default(), slow: None, really: false, newest: Newest::default() }
    }

    pub fn ids(&self) -> Vec<String> {
        self.sent.lock().expect("the sends").iter().map(|(id, _, _)| id.clone()).collect()
    }

    fn takes_effect(&self, command: (String, String, Value)) {
        let mut effects = self.effects.lock().expect("the effects");
        match effects.iter().find(|(id, _, _)| *id == command.0) {
            Some(earlier) => assert_eq!(*earlier, command, "a command sent again is another one"),
            None => effects.push(command),
        }
    }

    pub fn stepped(&self) -> usize {
        *self.stepped.lock().expect("the steps")
    }
}

impl Process for Acts {
    fn name(&self) -> &'static str {
        LoanWatch.name()
    }

    fn handles(&self, ty: &str) -> bool {
        LoanWatch.handles(ty)
    }

    fn starts(&self, ty: &str) -> bool {
        LoanWatch.starts(ty)
    }

    fn key(&self, data: &Value) -> Option<String> {
        LoanWatch.key(data)
    }

    fn initial(&self, key: &str) -> Value {
        LoanWatch.initial(key)
    }

    fn react(&self, trigger: &Trigger, state: &Value, time: chrono::DateTime<chrono::Utc>) -> Result<Reacted, Failure> {
        *self.stepped.lock().expect("the steps") += 1;
        if let Some(meanwhile) = self.in_step.lock().expect("a hook").as_mut() {
            meanwhile();
        }
        if let (Some((slow, time)), Trigger::Event { ty, .. }) = (self.slow, trigger)
            && *ty == slow
        {
            std::thread::sleep(time);
        }
        self.steps.next().go()?;
        LoanWatch.react(trigger, state, time)
    }

    fn ends(&self, state: &Value) -> bool {
        LoanWatch.ends(state)
    }

    async fn newest(&self, app: &AppState) -> Result<Option<i64>, Failure> {
        {
            let mut log = self.newest.0.lock().expect("the log");
            log.1 += 1;
            if let Some(answers) = log.0.as_mut() {
                return answers();
            }
        }
        app.store.head().await
    }

    async fn dispatch(&self, app: &AppState, command: &str, id: &str, data: Value) -> Result<(), Failure> {
        self.sent.lock().expect("the sends").push((id.to_owned(), command.to_owned(), data.clone()));
        let meanwhile = self.in_send.lock().expect("a hook").as_mut().map(|hook| hook());
        if let Some(meanwhile) = meanwhile {
            meanwhile.await;
        }
        let does = self.sends.next();
        if matches!(does, Does::Works | Does::LosesTheAnswer) {
            self.takes_effect((id.to_owned(), command.to_owned(), data.clone()));
        }
        does.go()?;
        match command {
            _ if !self.really => Ok(()),
            // No reaction of the model emits it, and its own event does not forbid it a second time.
            "renew-loan" => crate::circulation::loan::run_renew_loan(app, data, id, Some(id)).await.map(|_| ()).map_err(Failure::from),
            _ => LoanWatch.dispatch(app, command, id, data).await,
        }
    }
}

pub struct Stage {
    pub app: App,
    /// The read store as the engine uses it.
    pub store: Watched,
    pub acts: Acts,
    pub engine: Arc<Engine<Acts>>,
}

pub const NAME: &str = "loan-watch";
pub const PM: &str = "pm_loan_watch_1";

impl Stage {
    pub async fn new() -> Self {
        Self::with(Acts::new()).await
    }

    /// Its feed is at the end of the log, so a due timer may fire.
    pub async fn with(acts: Acts) -> Self {
        Self::on(App::ready().await, acts).await
    }

    pub async fn on(app: App, acts: Acts) -> Self {
        acts.newest.is(|| Ok(Some(1_000)));
        app.state.subscriptions.set_reached(PM, Some(1_000));
        let store = Watched::on(&app.settings).await;
        let engine = engine(&app, &store, &acts);
        Self { app, store, acts, engine }
    }

    /// The instances as another client sees them.
    pub fn rows(&self) -> Collection<Document> {
        self.app.state.db.collection("pm_loan_watch")
    }

    pub fn inbox(&self) -> Collection<Document> {
        self.app.state.db.collection("pm_loan_watch_inbox")
    }

    pub async fn put(&self, record: &Value) {
        let document = mongodb::bson::to_document(record).expect("a document");
        self.rows().replace_one(doc! { "_id": document.get("_id").cloned() }, document).upsert(true).await.expect("a stored record");
    }

    pub async fn read(&self) -> Value {
        self.record("l1").await
    }

    pub async fn record(&self, id: &str) -> Value {
        let found = self.rows().find_one(doc! { "_id": id }).await.expect("the read store");
        found.map_or(Value::Null, |d| mongodb::bson::from_document(d).expect("a record"))
    }

    /// The record as a step reads it.
    pub async fn instance(&self) -> Option<Instance> {
        let found = self.rows().find_one(doc! { "_id": "l1" }).await.expect("the read store");
        found.map(|d| process::stored(&self.acts, d).expect("an instance"))
    }

    pub async fn parked(&self) -> Vec<String> {
        let mut ids = self.inbox().distinct("_id", doc! {}).await.expect("the inbox").iter().filter_map(|id| id.as_str().map(str::to_owned)).collect::<Vec<_>>();
        ids.sort();
        ids
    }

    pub async fn halts(&self) -> Vec<Value> {
        process::halted_instances(&self.app.state.db, NAME, None).await.expect("the halts")
    }

    /// One event, in the lane of its instance as the feed gives it.
    pub async fn feed(&self, event: FeedEvent) -> Result<(), Failure> {
        feed(&self.engine, event).await
    }

    /// One tick and all the work it gave out.
    pub async fn tick(&self) {
        self.tick_of(&self.engine).await;
    }

    async fn tick_of(&self, engine: &Arc<Engine<Acts>>) {
        engine.tick().await.expect("a tick");
        eventually("the lanes are empty", || async { !engine.is_busy() }).await;
    }

    /// Ticks until nothing changes any more; the pauses of the rule have to be short.
    pub async fn quiet(&self) {
        self.quiet_of(&self.engine).await;
    }

    pub async fn quiet_of(&self, engine: &Arc<Engine<Acts>>) {
        let mut before = (usize::MAX, String::new());
        loop {
            self.tick_of(engine).await;
            tokio::time::sleep(Duration::from_millis(3)).await;
            let records: Vec<Document> = futures::TryStreamExt::try_collect(self.rows().find(doc! {}).await.expect("the records")).await.expect("the records");
            let now = (self.acts.ids().len(), format!("{records:?} {:?}", self.parked().await));
            if now == before {
                return;
            }
            before = now;
        }
    }

    pub async fn retry(&self) -> Value {
        process::retry_instance(&self.app.state.db, NAME, "l1").await.expect("a repair")
    }
}

pub fn engine(app: &App, store: &Watched, acts: &Acts) -> Arc<Engine<Acts>> {
    let state = AppState { db: store.db.clone(), ..app.state.clone() };
    Engine::new(state, acts.clone(), Arc::new(tokio::sync::Semaphore::new(process::MAX_DISPATCHES)))
}

pub async fn feed(engine: &Arc<Engine<Acts>>, event: FeedEvent) -> Result<(), Failure> {
    let instance = event.data["id"].as_str().expect("an instance").to_owned();
    let (engine, lanes) = (engine.clone(), engine.lanes.clone());
    lanes.queue(&instance, async move { engine.handle(&event).await }).await
}

/// BASE of the test catalog with these fields; a field of the list is left out.
pub fn base_without(left_out: &[&str], fields: Value) -> Value {
    let mut record = json!({
        "_id": "l1", "state": { "id": "l1" }, "position": 1, "retired": false, "retiredAt": null, "timers": {}, "nextDue": null, "outbox": [], "halted": null
    });
    for (name, value) in fields.as_object().expect("fields") {
        record[name] = value.clone();
    }
    for name in left_out {
        record.as_object_mut().expect("a record").remove(*name);
    }
    record
}

pub fn base(fields: Value) -> Value {
    base_without(&[], fields)
}

pub fn halt() -> Value {
    json!({ "error": "x", "command": null, "event": { "id": "1", "type": "library.loan.loan-renewed" }, "attempts": 3, "since": "2026-01-01T00:00:00.000Z" })
}

pub fn halt_on(field: &str, id: &str, ty: &str) -> Value {
    let mut record = halt();
    record["event"] = Value::Null;
    record[field] = json!({ "id": id, "type": ty });
    record
}

pub fn charge_as(id: &str) -> Value {
    json!({ "id": id, "command": "charge-fine", "type": "library.fine.charge-fine", "data": { "id": "f1", "loanId": "l1", "readerId": "r1", "amount": 200 } })
}

pub fn charge() -> Value {
    charge_as("loan-watch:l1:1:0")
}

pub fn due() -> Value {
    json!({ "armingId": "a1", "due": "2020-01-01T00:00:00.000Z" })
}

fn event(n: i64, name: &str, data: Value) -> FeedEvent {
    let time = "2026-01-01T00:00:00.000Z".to_owned();
    FeedEvent { id: n.to_string(), position: n, ty: format!("library.loan.{name}"), time, data }
}

pub fn renewed(n: i64) -> FeedEvent {
    event(n, "loan-renewed", json!({ "id": "l1", "remindAt": "2099-01-01T00:00:00.000Z", "dueAt": "2099-02-01T00:00:00.000Z" }))
}

pub fn overdue(n: i64) -> FeedEvent {
    event(n, "loan-overdue", json!({ "id": "l1" }))
}

pub fn held(n: i64) -> FeedEvent {
    event(n, "hold-placed", json!({ "id": "l1", "heldFor": "r2" }))
}

pub fn returned(n: i64) -> FeedEvent {
    event(n, "loan-returned", json!({ "id": "l1" }))
}

pub fn opened(n: i64) -> FeedEvent {
    let data = json!({ "id": "l1", "copyId": "c1", "readerId": "r1", "remindAt": "2099-01-01T00:00:00.000Z", "dueAt": "2099-02-01T00:00:00.000Z" });
    event(n, "loan-opened", data)
}

pub fn of(instance: &str, mut event: FeedEvent) -> FeedEvent {
    event.data["id"] = json!(instance);
    event
}

/// The step of an event from the record as it was read, not yet committed.
pub fn step(acts: &Acts, instance: Option<&Instance>, event: &FeedEvent) -> Step {
    process::on_event(acts, instance, event).expect("a step").expect("the event applies")
}

pub fn outbox_ids(record: &Value) -> Vec<&str> {
    record["outbox"].as_array().expect("an outbox").iter().map(|c| c["id"].as_str().expect("an id")).collect()
}

pub fn has(record: &Value, field: &str) -> bool {
    record.as_object().is_some_and(|r| r.contains_key(field))
}

/// Something another writer does each time a command is sent.
pub fn meanwhile<F: Future<Output = ()> + Send + 'static>(mut step: impl FnMut() -> F + Send + 'static) -> Option<Meanwhile> {
    Some(Box::new(move || step().boxed()))
}
