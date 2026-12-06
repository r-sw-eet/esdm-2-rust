//! M7 `cursor`: where each subscription stands, one row per subscription in the `subscriptions`
//! collection beside its status. A save never moves a cursor back, and every role makes sure the
//! row exists before it serves, so a subscription that starts at the end misses no early event.

use mongodb::Database;
use mongodb::bson::{Bson, Document, doc};

use crate::failure::Failure;
use crate::registry::SUBSCRIPTIONS;

/// The collection the cursors lived in before the 1001 names, read once by `carry_over`.
const LEGACY: &str = "event_handling_progress";

/// Where a new subscription starts (1001 section 4): projections replay, reactions do not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    #[allow(dead_code, reason = "an app without read models replays nothing")]
    Beginning,
    End,
}

/// An event id as the order the store gives it; ids that are no number sort first.
fn seq(id: &str) -> i64 {
    id.parse().unwrap_or(-1)
}

/// M7 `load`: the id of the last event the subscription is done with, `None` before the first.
pub async fn load(db: &Database, id: &str) -> Result<Option<String>, Failure> {
    let row = db.collection::<Document>(SUBSCRIPTIONS).find_one(doc! { "_id": id }).projection(doc! { "position": 1 }).await?;
    Ok(row.and_then(|r| r.get_str("position").ok().map(str::to_owned)))
}

/// M7 `save`: moves the cursor forward to `position`, never back; skips it passed are dropped.
pub async fn save(db: &Database, id: &str, position: &str) -> Result<(), Failure> {
    let seq = seq(position);
    let behind = doc! { "_id": id, "$or": [{ "seq": { "$lt": seq } }, { "seq": { "$exists": false } }, { "seq": Bson::Null }] };
    let update = doc! { "$set": { "position": position, "seq": seq }, "$pull": { "skips": { "seq": { "$lte": seq } } } };
    db.collection::<Document>(SUBSCRIPTIONS).update_one(behind, update).await?;
    Ok(())
}

/// M7 `ensure`: gives a subscription its cursor once: the old one if `carry_over` finds it,
/// else the start of the log or the store's head. An existing cursor is never touched.
pub async fn ensure(app: &crate::AppState, id: &str, legacy: &str, start: Start) -> Result<(), String> {
    let rows = app.db.collection::<Document>(SUBSCRIPTIONS);
    let has = rows.find_one(doc! { "_id": id, "position": { "$exists": true } }).await.map_err(|e| e.to_string())?;
    if has.is_some() {
        return Ok(());
    }
    let position = match carry_over(&app.db, legacy).await? {
        Some(position) => position,
        None if start == Start::End => app.store.head().await?,
        None => None,
    };
    let set = match &position {
        Some(p) => doc! { "position": p, "seq": seq(p) },
        None => doc! { "position": Bson::Null, "seq": Bson::Null },
    };
    // Two roles may race here; the one that sets the cursor first wins, the other changes nothing.
    let unset = doc! { "_id": id, "position": { "$exists": false } };
    match rows.update_one(unset, doc! { "$set": set }).upsert(true).await {
        Ok(_) => Ok(()),
        Err(error) if duplicate(&error) => Ok(()),
        Err(error) => Err(error.to_string()),
    }
}

/// M7 `carry_over`: the cursor a subscription kept under its id before the 1001 names (the old
/// collection and id), so a deploy of the new names neither replays nor skips an event.
pub async fn carry_over(db: &Database, legacy: &str) -> Result<Option<Option<String>>, String> {
    let old = db.collection::<Document>(LEGACY).find_one(doc! { "_id": legacy }).await.map_err(|e| e.to_string())?;
    Ok(old.map(|row| row.get_str("eventId").ok().map(str::to_owned)))
}

use crate::rows::duplicate_key as duplicate;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_order_by_their_number_not_their_text() {
        // Compared as text, "10" would sort before "9" and a save of 9 would move the cursor back.
        assert!(seq("10") > seq("9"));
        assert_eq!(seq("not a number"), -1);
    }

    /// Runs against the read store of `STORE_TEST_MONGODB_URL`; skipped without it.
    async fn live() -> Option<Database> {
        let url = std::env::var("STORE_TEST_MONGODB_URL").ok()?;
        let client = mongodb::Client::with_uri_str(&url).await.ok()?;
        Some(client.database(&format!("cursor_test_{}", uuid::Uuid::new_v4().simple())))
    }

    #[tokio::test]
    async fn a_save_never_moves_the_cursor_back_and_drops_the_skips_it_passed() {
        let Some(db) = live().await else { return };
        let rows = db.collection::<Document>(SUBSCRIPTIONS);
        rows.insert_one(doc! { "_id": "s", "position": Bson::Null, "skips": [{ "id": "5", "seq": 5_i64 }, { "id": "12", "seq": 12_i64 }] }).await.unwrap();
        save(&db, "s", "9").await.unwrap();
        save(&db, "s", "7").await.unwrap();
        assert_eq!(load(&db, "s").await.unwrap().as_deref(), Some("9"));
        let skips = rows.find_one(doc! { "_id": "s" }).await.unwrap().unwrap().get_array("skips").unwrap().len();
        assert_eq!(skips, 1, "the skip at 5 is behind the cursor, the one at 12 still ahead");
        save(&db, "s", "10").await.unwrap();
        assert_eq!(load(&db, "s").await.unwrap().as_deref(), Some("10"));
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn the_old_cursor_carries_over_once() {
        let Some(db) = live().await else { return };
        db.collection::<Document>(LEGACY).insert_one(doc! { "_id": "library.books", "eventId": "41" }).await.unwrap();
        assert_eq!(carry_over(&db, "library.books").await.unwrap(), Some(Some("41".to_owned())));
        assert_eq!(carry_over(&db, "policy.other").await.unwrap(), None);
        db.drop().await.unwrap();
    }
}
