//! M8 subscriptions of the generated handlers (projections, policies, outbound handlers): the
//! store's feed, the cursor of M7 and one handler function, with no state of their own.

use std::future::Future;
use std::sync::Arc;

use futures::stream::BoxStream;
use mongodb::bson::{Bson, Document};
use serde_json::Value;

use crate::AppState;
use crate::failure::{Failure, Pace, classify};
use crate::store::Event;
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
    let handler = Handler { app, id, handle, key };
    subscription::run(registry, id.to_owned(), Pace::DEFAULT, Arc::default(), Arc::new(handler)).await;
}

/// A row's key as the lanes name it; a string key stays as it is.
#[allow(dead_code, reason = "a model without read models projects nothing")]
pub fn row_key(value: &Value) -> Option<String> {
    Some(value.as_str().map_or_else(|| value.to_string(), str::to_owned))
}

struct Handler<F> {
    app: AppState,
    id: &'static str,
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

    fn position(event: &Event) -> (String, String) {
        (event.id().to_owned(), event.ty().to_owned())
    }

    async fn cursor(&self) -> Result<Option<String>, Failure> {
        crate::cursor::load(&self.app.db, self.id).await
    }

    async fn feed(&self, after: Option<String>) -> Result<BoxStream<'static, Result<Event, Failure>>, Failure> {
        self.app.store.observe(after).await
    }

    fn key(&self, event: &Event) -> Option<String> {
        (self.key)(event)
    }

    async fn handle(&self, event: &Event) -> Result<(), Failure> {
        // A payload that breaks its schema is a failed attempt, never a row or a command (D7).
        crate::conforms(event.ty(), &event.data()["payload"]).map_err(Failure::fatal)?;
        (self.handle)(self.app.clone(), event.clone()).await.map_err(classify)
    }

    async fn save(&self, position: &str) -> Result<(), Failure> {
        crate::cursor::save(&self.app.db, self.id, position).await
    }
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

#[cfg(test)]
#[allow(dead_code, reason = "only an app with policies tests its lanes")]
pub mod testing {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use futures::StreamExt;
    use futures::stream::BoxStream;

    use crate::failure::{Failure, Pace};
    use crate::registry::Registry;
    use crate::store::Event;
    use crate::subscription::{self, Subscription};

    const GIVE_WAY: Duration = Duration::from_millis(200);

    struct Probe {
        events: Vec<Event>,
        key: fn(&Event) -> Option<String>,
        finished: Arc<Mutex<Vec<String>>>,
    }

    impl Subscription for Probe {
        type Event = Event;

        fn position(event: &Event) -> (String, String) {
            (event.id().to_owned(), event.ty().to_owned())
        }

        async fn cursor(&self) -> Result<Option<String>, Failure> {
            Ok(None)
        }

        async fn feed(&self, _: Option<String>) -> Result<BoxStream<'static, Result<Event, Failure>>, Failure> {
            Ok(futures::stream::iter(self.events.clone().into_iter().map(Ok)).chain(futures::stream::pending()).boxed())
        }

        fn key(&self, event: &Event) -> Option<String> {
            (self.key)(event)
        }

        async fn handle(&self, event: &Event) -> Result<(), Failure> {
            // An event lets every later one go first for a while, so only a shared lane finishes it first.
            let later: Vec<&str> = self.events.iter().rev().take_while(|e| e.id() != event.id()).filter(|e| (self.key)(e).is_some()).map(Event::id).collect();
            let start = std::time::Instant::now();
            while start.elapsed() < GIVE_WAY && !later.iter().all(|id| self.finished.lock().unwrap().iter().any(|f| f == id)) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            self.finished.lock().unwrap().push(event.id().to_owned());
            Ok(())
        }

        async fn save(&self, _: &str) -> Result<(), Failure> {
            Ok(())
        }
    }


    /// The ids of `events` in the order a subscription keyed by `key` finishes them.
    pub async fn finish_order(events: Vec<Event>, key: fn(&Event) -> Option<String>) -> Vec<String> {
        let keyed = events.iter().filter(|e| key(e).is_some()).count();
        let finished = Arc::new(Mutex::new(Vec::new()));
        let probe = Probe { events, key, finished: finished.clone() };
        let run = tokio::spawn(subscription::run(Registry::memory(), "probe".to_owned(), Pace::DEFAULT, Arc::default(), Arc::new(probe)));
        let start = std::time::Instant::now();
        while finished.lock().unwrap().len() < keyed && start.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        run.abort();
        finished.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn events_of_one_lane_finish_in_log_order_and_other_lanes_overtake() {
        use crate::store::test_event;
        let events = || (1..=3).map(|i| test_event(i, &format!("/source/{i}"), "test.ticked", serde_json::json!({}))).collect::<Vec<_>>();
        assert_eq!(finish_order(events(), |_| Some("/target/t".to_owned())).await, ["1", "2", "3"]);
        // A lane per source subject lets a later event finish first, whatever target the events share.
        assert_eq!(finish_order(events(), |e| Some(e.subject().to_owned())).await, ["3", "2", "1"]);
    }
}
