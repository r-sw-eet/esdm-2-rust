//! M8 subscriptions of the generated handlers (projections, policies, outbound handlers): the
//! store's feed, the cursor of M7 and one handler function, with no state of their own.

use std::sync::Arc;

use mongodb::bson::{Bson, Document};
use serde_json::Value;

use crate::AppState;
use crate::cursor::{Last, same_store};
use crate::failure::{Failure, classify};
use crate::registry::Slot;
use crate::store::{Event, Feed};
use crate::subscription::{self, Subscription};

/// Runs one subscription for as long as the app runs: up to `subscription::IN_FLIGHT` events at
/// once, the events of one key (`key`) in log order; the cursor moves over the prefix handled
/// without a gap. A reaction replayed after a crash is told by its causation on the write side.
pub async fn run<F, Fut, E>(app: AppState, id: &'static str, handle: F, key: fn(&Event) -> Option<String>)
where
    F: Fn(AppState, Event) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), E>> + Send,
    E: Into<Failure>,
{
    let registry = app.subscriptions.clone();
    let handler = Handler { app, handle, key };
    subscription::run(registry, id.to_owned(), Arc::default(), Arc::new(handler)).await;
}

/// A row's key as the lanes name it; a string key stays as it is.
#[allow(dead_code, reason = "a model without read models projects nothing")]
pub fn row_key(value: &Value) -> Option<String> {
    Some(value.as_str().map_or_else(|| value.to_string(), str::to_owned))
}

struct Handler<F> {
    app: AppState,
    handle: F,
    key: fn(&Event) -> Option<String>,
}

impl<F, Fut, E> Subscription for Handler<F>
where
    F: Fn(AppState, Event) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), E>> + Send,
    E: Into<Failure>,
{
    type Event = Event;

    fn place(event: &Event) -> (i64, Slot) {
        place(event)
    }

    fn mark(event: &Event) -> (Option<String>, usize) {
        mark(event)
    }

    async fn same_store(&self, after: Option<i64>, last: Option<&Last>) -> Result<(), Failure> {
        same_store(&self.app.store, after, last).await
    }

    async fn feed(&self, after: Option<i64>) -> Result<Feed, Failure> {
        self.app.store.observe(after).await
    }

    fn key(&self, event: &Event) -> Result<Option<String>, Failure> {
        // A payload that breaks its schema is a failed attempt, never a row or a command.
        fitting(event, (self.key)(event))
    }

    async fn handle(&self, event: &Event) -> Result<(), Failure> {
        (self.handle)(self.app.clone(), event.clone()).await.map_err(classify)
    }
}

/// The lane of an event the subscription takes; a payload that breaks its schema is a failed attempt.
pub fn fitting(event: &Event, key: Option<String>) -> Result<Option<String>, Failure> {
    if key.is_some() {
        crate::write::readable(event.id(), event.ty(), payload(event)).map_err(Failure::fatal)?;
    }
    Ok(key)
}

/// Where an event stands in the log, and what a failure names.
pub fn place(event: &Event) -> (i64, Slot) {
    (event.id().parse().unwrap_or(-1), Slot::event(event.id(), event.ty()))
}

/// The hash of an event, and the bytes of its payload as the store holds it.
pub fn mark(event: &Event) -> (Option<String>, usize) {
    (Some(event.hash().to_owned()).filter(|hash| !hash.is_empty()), crate::store::payload_bytes(event))
}

pub fn payload(event: &Event) -> &Value {
    &event.data()["payload"]
}

pub fn bson(value: &Value) -> Bson {
    Bson::try_from(value.clone()).unwrap_or(Bson::Null)
}

/// A JSON object as a Mongo document; non-objects give an empty one.
#[allow(dead_code, reason = "a model without read models stores no row")]
pub fn document(value: Value) -> Document {
    match bson(&value) {
        Bson::Document(document) => document,
        _ => Document::new(),
    }
}

/// A stored row as the family's JSON: every column in model order, without Mongo's `_id` and the
/// hidden `_sort`, `_words` and `_second` fields the query side keeps next to it.
#[allow(dead_code, reason = "a model without read models stores no row")]
pub fn row_to_json(row: Document) -> Value {
    Value::Object(
        row.into_iter()
            .filter(|(key, _)| !key.starts_with('_'))
            .map(|(key, value)| (key, value.into_relaxed_extjson()))
            .collect(),
    )
}
