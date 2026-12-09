//! M7 `cursor`: one durable document per subscription in the read store, holding its position and its status.

use mongodb::Database;
use mongodb::bson::{Bson, Document, doc};

use crate::app::Answered;
use crate::failure::Failure;
use crate::registry::{Row, SUBSCRIPTIONS, running};

/// The collection the cursors lived in before the 1001 names, read once by `ensure`.
const LEGACY: &str = "event_handling_progress";

/// Where a new subscription starts (1001 section 4): projections replay, reactions do not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    #[allow(dead_code, reason = "an app without read models replays nothing")]
    Beginning,
    End,
}

/// M7 `load`: the position of the last event the subscription is done with, `None` before the first.
pub async fn load(db: &Database, id: &str) -> Result<Option<i64>, mongodb::error::Error> {
    let row = db.collection::<Document>(SUBSCRIPTIONS).find_one(doc! { "_id": id }).projection(doc! { "position": 1 }).answered().await?;
    Ok(row.as_ref().and_then(position))
}

/// The position of a subscription document.
pub fn position(row: &Document) -> Option<i64> {
    row.get("position").and_then(number)
}

/// A position as any writer may have stored it; the text is the form of an older release.
fn number(value: &Bson) -> Option<i64> {
    match value {
        Bson::Int32(n) => Some(i64::from(*n)),
        Bson::Int64(n) => Some(*n),
        Bson::Double(n) if n.fract() == 0.0 => Some(*n as i64),
        Bson::String(text) => text.parse().ok(),
        _ => None,
    }
}

/// The newest event a cursor has passed: it tells the store the cursor comes from from any other one.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
pub struct Last {
    pub id: String,
    pub hash: String,
}

/// Where a feed starts: its position, the event that proves the store is the same one, and what it passes over.
#[derive(Debug, Clone, Default)]
pub struct Resumed {
    pub position: Option<i64>,
    pub last: Option<Last>,
    pub skipped: Vec<String>,
}

/// M7 `resume`.
pub async fn resume(db: &Database, id: &str) -> Result<Resumed, mongodb::error::Error> {
    let row = db.collection::<Document>(SUBSCRIPTIONS).find_one(doc! { "_id": id }).projection(doc! { "position": 1, "last": 1, "skipped": 1 }).answered().await?.unwrap_or_default();
    let skipped = row.get_array("skipped").into_iter().flatten().filter_map(|event| event.as_str().map(str::to_owned)).collect();
    let last = row.get_document("last").ok().and_then(|last| mongodb::bson::from_document(last.clone()).ok());
    Ok(Resumed { position: position(&row), last, skipped })
}

/// M7 `save`: moves the cursor forward, its event with it; a late save of an older position does nothing. The skipped
/// events it has `passed` are forgotten.
pub async fn save(db: &Database, id: &str, position: i64, last: Option<&Last>, passed: &[String]) -> Result<(), mongodb::error::Error> {
    let mut set = doc! { "position": position };
    if let Some(last) = last {
        set.insert("last", doc! { "id": &last.id, "hash": &last.hash });
    }
    let mut update = doc! { "$set": set };
    if !passed.is_empty() {
        update.insert("$pull", doc! { "skipped": { "$in": passed } });
    }
    // A null in the query matches a missing position too.
    let behind = doc! { "_id": id, "$or": [{ "position": { "$lt": position } }, { "position": Bson::Null }] };
    db.collection::<Document>(SUBSCRIPTIONS).update_one(behind, update).answered().await.map(|_| ())
}

/// Says that the event store is another one, or a backup older than the read store: its new events would lie at
/// positions the subscriptions have passed already, and none of them be handled.
pub fn other_store(found: &str) -> Failure {
    Failure { misconfigured: true, ..Failure::fatal(format!("the event store is not the one this read store has read: {found}")) }
}

/// Whether the event store still holds what a cursor has passed.
pub async fn same_store(store: &crate::store::Store, position: Option<i64>, last: Option<&Last>) -> Result<(), Failure> {
    let Some(position) = position else { return Ok(()) };
    let head = store.head().await?;
    if head < Some(position) {
        return Err(other_store(&format!("the cursor is at {position}, and the newest event is {}", head.map_or_else(|| "none".to_owned(), |h| h.to_string()))));
    }
    match last {
        Some(last) if store.hash_at(&last.id).await?.as_ref() != Some(&last.hash) => Err(other_store(&format!("event {} is another one", last.id))),
        _ => Ok(()),
    }
}

/// M7 `check_store`: at boot, before any feed runs.
pub async fn check_store(app: &crate::AppState, id: &str) -> Result<(), Failure> {
    let stored = resume(&app.db, id).await?;
    same_store(&app.store, stored.position, stored.last.as_ref()).await
}

/// M7 `ensure`: gives a subscription its document once: at the cursor an older release kept for it, else at the
/// beginning of the log or at its head. The worker alone runs it, before it reads its feeds.
pub async fn ensure(app: &crate::AppState, id: &str, legacy: &str, start: Start) -> Result<(), Failure> {
    let rows = app.db.collection::<Document>(SUBSCRIPTIONS);
    if let Some(row) = rows.find_one(doc! { "_id": id }).answered().await?
        && row.contains_key("position")
    {
        return carry_over(&app.db, &row).await;
    }
    let position = match app.db.collection::<Document>(LEGACY).find_one(doc! { "_id": legacy }).answered().await? {
        Some(old) => old.get("eventId").and_then(number),
        None if start == Start::End => app.store.head().await?,
        None => None,
    };
    let mut fresh = running();
    fresh.insert("position", position);
    match rows.update_one(doc! { "_id": id, "position": { "$exists": false } }, doc! { "$set": fresh }).upsert(true).answered().await {
        Ok(_) => Ok(()),
        // Another worker was first, and its position stays.
        Err(error) if crate::rows::duplicate_key(&error) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// The document of an older release in today's shape: a text position beside its number `seq`, the failures under
/// `counts` with a letter before the id, and the events `ops skip` passed over as a list.
async fn carry_over(db: &Database, row: &Document) -> Result<(), Failure> {
    let old_position = matches!(row.get("position"), Some(Bson::String(_)));
    if !old_position && !["seq", "counts", "skips"].iter().any(|field| row.contains_key(field)) {
        return Ok(());
    }
    let skipped = row.get_array("skips").into_iter().flatten().filter_map(|skip| skip.as_document()?.get("seq").and_then(number)).max();
    let position = row.get("position").and_then(number).max(skipped);
    let mut set = doc! { "position": position };
    if let Ok(counts) = row.get_document("counts") {
        let failures: Document = counts
            .iter()
            .map(|(slot, count)| (slot.strip_prefix('r').map_or_else(|| slot.trim_start_matches('e').to_owned(), |id| format!("read:{id}")), count.clone()))
            .collect();
        set.insert("failures", failures);
    }
    let same = doc! { "_id": row.get("_id").cloned(), "position": row.get("position").cloned() };
    let update = doc! { "$set": set, "$unset": { "seq": "", "counts": "", "skips": "" } };
    db.collection::<Row>(SUBSCRIPTIONS).update_one(same, update).answered().await?;
    Ok(())
}
