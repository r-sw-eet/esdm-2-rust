use std::future::Future;
use std::time::Duration;

use eventsourcingdb::Event;
use eventsourcingdb::request_options::{Bound, BoundType, ObserveEventsOptions};
use futures::StreamExt;
use mongodb::Database;
use mongodb::bson::{Document, doc};
use mongodb::options::ReplaceOptions;
use serde_json::Value;

use crate::store::Store;

const PROGRESS: &str = "event_handling_progress";

/// Runs one projection group forever: catch up from its stored cursor, then follow live events.
pub async fn run<F, Fut>(store: Store, db: Database, group: &'static str, handle: F)
where
    F: Fn(Database, Event) -> Fut,
    Fut: Future<Output = mongodb::error::Result<()>>,
{
    loop {
        if let Err(error) = follow(&store, &db, group, &handle).await {
            tracing::warn!(group, %error, "projection stopped, retrying");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

async fn follow<F, Fut>(store: &Store, db: &Database, group: &str, handle: &F) -> Result<(), String>
where
    F: Fn(Database, Event) -> Fut,
    Fut: Future<Output = mongodb::error::Result<()>>,
{
    let progress = db.collection::<Document>(PROGRESS);
    let cursor = progress
        .find_one(doc! { "_id": group })
        .await
        .map_err(|e| e.to_string())?
        .and_then(|d| d.get_str("eventId").ok().map(str::to_owned));
    let options = ObserveEventsOptions {
        recursive: true,
        lower_bound: cursor.as_deref().map(|id| Bound { bound_type: BoundType::Exclusive, id }),
        from_latest_event: None,
    };
    let mut stream = store.client().observe_events("/", Some(options)).await.map_err(|e| e.to_string())?;
    while let Some(event) = stream.next().await {
        let event = event.map_err(|e| e.to_string())?;
        let id = event.id().to_owned();
        handle(db.clone(), event).await.map_err(|e| e.to_string())?;
        progress
            .replace_one(doc! { "_id": group }, doc! { "_id": group, "eventId": id })
            .with_options(ReplaceOptions::builder().upsert(true).build())
            .await
            .map_err(|e| e.to_string())?;
    }
    Err("observe stream ended".to_owned())
}

pub fn payload(event: &Event) -> &Value {
    &event.data()["payload"]
}

/// A Mongo row as the family's JSON: `_id` comes back out under the key column's name, first.
pub fn row_to_json(mut row: Document, key: &str) -> Value {
    let mut out = serde_json::Map::new();
    if let Some(id) = row.remove("_id") {
        out.insert(key.to_owned(), id.into_relaxed_extjson());
    }
    for (key, value) in row {
        out.insert(key, value.into_relaxed_extjson());
    }
    Value::Object(out)
}
