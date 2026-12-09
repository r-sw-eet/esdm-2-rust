//! A subscription over a real feed that notes what it handles.

use std::sync::{Arc, Mutex};
use std::time::Instant;

use futures::stream::BoxStream;
use mongodb::Database;
use mongodb::bson::{Bson, doc};
use serde_json::Value;

use crate::failure::Failure;
use crate::kit::eventually;
use crate::registry::{Registry, Slot};
use crate::store::{Event, Store};
use crate::subscription::{self, Subscription};

pub const ID: &str = "rows_1";

struct Notes {
    store: Store,
    seen: Arc<Mutex<Vec<(i64, Instant)>>>,
}

impl Subscription for Notes {
    type Event = Event;

    fn place(event: &Event) -> (i64, Slot) {
        crate::projection::place(event)
    }

    fn mark(event: &Event) -> (Option<String>, usize) {
        crate::projection::mark(event)
    }

    async fn same_store(&self, after: Option<i64>, last: Option<&crate::cursor::Last>) -> Result<(), Failure> {
        crate::cursor::same_store(&self.store, after, last).await
    }

    async fn feed(&self, after: Option<i64>) -> Result<BoxStream<'static, Result<Event, Failure>>, Failure> {
        self.store.observe(after).await
    }

    fn key(&self, _: &Event) -> Result<Option<String>, Failure> {
        Ok(Some("row".to_owned()))
    }

    async fn handle(&self, event: &Event) -> Result<(), Failure> {
        self.seen.lock().expect("the notes").push((Self::place(event).0, Instant::now()));
        Ok(())
    }
}

pub struct Follower {
    pub registry: Registry,
    id: String,
    seen: Arc<Mutex<Vec<(i64, Instant)>>>,
    task: tokio::task::JoinHandle<()>,
    db: Database,
    /// Every state and count of attempts the store showed, each once in a row.
    shown: Arc<Mutex<Vec<(String, i64)>>>,
    watch: tokio::task::JoinHandle<()>,
}

impl Follower {
    pub async fn start(store: &Store, db: &Database) -> Self {
        Self::named(ID, store, db).await
    }

    pub async fn named(id: &str, store: &Store, db: &Database) -> Self {
        Self::stored(id, store, db, doc! {}).await
    }

    /// The subscription with a stored document that has these fields.
    pub async fn stored(id: &str, store: &Store, db: &Database, fields: mongodb::bson::Document) -> Self {
        let registry = Registry::new(db.clone(), vec![id.to_owned()], Vec::new());
        let mut row = crate::registry::running();
        row.extend(doc! { "_id": id, "position": Bson::Null });
        row.extend(fields);
        db.collection("subscriptions").insert_one(row).await.expect("a document");
        let seen = Arc::<Mutex<Vec<_>>>::default();
        let notes = Arc::new(Notes { store: store.clone(), seen: seen.clone() });
        let task = tokio::spawn(subscription::run(registry.clone(), id.to_owned(), Arc::default(), notes));
        let shown = Arc::<Mutex<Vec<(String, i64)>>>::default();
        let (watched, shows) = (registry.clone(), shown.clone());
        let watch = tokio::spawn(async move {
            loop {
                if let Ok(rows) = watched.all().await {
                    let row = rows[0].entry();
                    let now = (row["state"].as_str().unwrap_or_default().to_owned(), row["attempts"].as_i64().unwrap_or_default());
                    let mut shown = shows.lock().expect("the states");
                    if shown.last() != Some(&now) {
                        shown.push(now);
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        });
        Self { registry, id: id.to_owned(), seen, task, db: db.clone(), shown, watch }
    }

    /// The status once it has the state and, where one is given, the cursor is there.
    pub async fn until(&self, state: &str, cursor: Option<i64>) -> Value {
        eventually(&format!("{} is {state} at {cursor:?}", self.id), || async {
            self.status().await["state"] == state && (cursor.is_none() || crate::cursor::load(&self.db, &self.id).await.ok().flatten() == cursor)
        })
        .await;
        self.status().await
    }

    pub async fn status(&self) -> Value {
        self.registry.all().await.expect("the status")[0].entry()
    }

    pub fn seen(&self) -> Vec<i64> {
        self.seen.lock().expect("the notes").iter().map(|(position, _)| *position).collect()
    }

    /// When the last event was handled.
    pub fn last(&self) -> Option<Instant> {
        self.seen.lock().expect("the notes").last().map(|(_, at)| *at)
    }

    pub fn shown(&self) -> Vec<(String, i64)> {
        self.shown.lock().expect("the states").clone()
    }

    pub async fn row(&self) -> mongodb::bson::Document {
        self.db.collection("subscriptions").find_one(doc! { "_id": &self.id }).await.expect("the read store").expect("a document")
    }

    pub fn stop(&self) {
        self.task.abort();
        self.watch.abort();
    }
}

impl Drop for Follower {
    fn drop(&mut self) {
        self.stop();
    }
}
