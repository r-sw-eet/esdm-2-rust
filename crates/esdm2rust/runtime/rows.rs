//! M13 `rows` (1001): the read store port of the projections and queries, over MongoDB. A write
//! carries the position of its event in `_position` and lands only on a row that is older, so a
//! replay after a crash never puts an older state over a newer one.
#![allow(dead_code, reason = "an app uses the row operations its read models need")]

use futures::TryStreamExt;
use mongodb::bson::{Bson, Document, doc};
use mongodb::options::{FindOptions, ReplaceOptions};
use mongodb::{Collection, Database, IndexModel};

use crate::store::Event;

const POSITION: &str = "_position";

/// The position a row write carries: the event's place in the log.
pub fn position(event: &Event) -> i64 {
    event.id().parse().unwrap_or(-1)
}

/// The row `key`, when it is absent or was last written by an event before `position`.
fn older(key: &Bson, position: i64) -> Document {
    doc! { "_id": key.clone(), "$or": [{ POSITION: { "$exists": false } }, { POSITION: { "$lt": position } }] }
}

pub fn duplicate_key(error: &mongodb::error::Error) -> bool {
    matches!(error.kind.as_ref(), mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(e)) if e.code == 11000)
}

/// M13 `upsert`: the whole row, unless a newer event wrote it already.
pub async fn upsert(rows: &Collection<Document>, key: Bson, mut row: Document, position: i64) -> mongodb::error::Result<()> {
    row.insert("_id", key.clone());
    row.insert(POSITION, position);
    let options = ReplaceOptions::builder().upsert(true).build();
    match rows.replace_one(older(&key, position), row).with_options(options).await {
        // The row exists with a newer position: the insert the upsert tried collides with it.
        Err(error) if duplicate_key(&error) => Ok(()),
        other => other.map(|_| ()),
    }
}

/// Some columns of an existing row, under the same rule as `upsert`.
pub async fn update(rows: &Collection<Document>, key: Bson, mut set: Document, position: i64) -> mongodb::error::Result<()> {
    set.insert(POSITION, position);
    rows.update_one(older(&key, position), doc! { "$set": set }).await.map(|_| ())
}

/// M13 `delete`: removes the row, unless a newer event wrote it.
pub async fn delete(rows: &Collection<Document>, key: Bson, position: i64) -> mongodb::error::Result<()> {
    rows.delete_one(older(&key, position)).await.map(|_| ())
}

/// M13 `find`: one row by its key.
pub async fn find(db: &Database, collection: &str, key: &str) -> mongodb::error::Result<Option<Document>> {
    db.collection::<Document>(collection).find_one(doc! { "_id": key }).await
}

/// M13 `page`: the rows of one page in `sort` order, and how many match across all pages. One
/// aggregate serves both: `$match`, `$sort` (so an index serves it), then one `$facet` split into
/// the page and the count, so a write landing between the halves is invisible to both or neither.
pub async fn page(db: &Database, collection: &str, filter: Document, sort: Document, limit: u64, offset: u64) -> mongodb::error::Result<(Vec<Document>, u64)> {
    let mut items = vec![doc! { "$skip": i64::try_from(offset).unwrap_or(i64::MAX) }];
    if limit > 0 {
        items.push(doc! { "$limit": i64::try_from(limit).unwrap_or(i64::MAX) });
    }
    let pipeline = vec![
        doc! { "$match": filter },
        doc! { "$sort": sort },
        doc! { "$facet": { "items": items, "total": [{ "$count": "n" }] } },
    ];
    let answered: Vec<Document> = db.collection::<Document>(collection).aggregate(pipeline).await?.try_collect().await?;
    let Some(answer) = answered.into_iter().next() else { return Ok((Vec::new(), 0)) };
    let found = facet_rows(&answer, "items");
    let total = facet_count(&answer, "total");
    Ok((found, total))
}

/// The documents of one `$facet` branch.
pub fn facet_rows(answer: &Document, branch: &str) -> Vec<Document> {
    answer.get_array(branch).map(|a| a.iter().filter_map(|b| b.as_document().cloned()).collect()).unwrap_or_default()
}

/// The `{ "$count": "n" }` result of one `$facet` branch; an empty branch counts zero.
pub fn facet_count(answer: &Document, branch: &str) -> u64 {
    let n = answer.get_array(branch).ok().and_then(|t| t.first()).and_then(Bson::as_document).and_then(|d| d.get("n"));
    n.and_then(|b| b.as_i64().or_else(|| b.as_i32().map(i64::from))).and_then(|n| u64::try_from(n).ok()).unwrap_or(0)
}

/// M13 `distinct`: the values one field takes over the matching rows.
pub async fn distinct(db: &Database, collection: &str, field: &str, filter: Document) -> mongodb::error::Result<Vec<Bson>> {
    db.collection::<Document>(collection).distinct(field, filter).await
}

/// M13 `candidates`: the rows a search pre-filter lets through, in key order, with the fields
/// `projection` keeps.
pub async fn candidates(db: &Database, collection: &str, filter: Document, projection: Option<Document>) -> mongodb::error::Result<Vec<Document>> {
    let options = FindOptions::builder().sort(doc! { "_id": 1 }).projection(projection).build();
    db.collection::<Document>(collection).find(filter).with_options(options).await?.try_collect().await
}

/// M13 `ensure_indexes`: one single-field index per field; creating one twice is a no-op.
pub async fn ensure_indexes(db: &Database, collection: &str, fields: &[&str]) -> mongodb::error::Result<()> {
    let models: Vec<IndexModel> = fields.iter().map(|field| IndexModel::builder().keys(doc! { *field: 1 }).build()).collect();
    db.collection::<Document>(collection).create_indexes(models).await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs against the read store of `STORE_TEST_MONGODB_URL`; skipped without it.
    async fn live() -> Option<Database> {
        let url = std::env::var("STORE_TEST_MONGODB_URL").ok()?;
        let client = mongodb::Client::with_uri_str(&url).await.ok()?;
        Some(client.database(&format!("rows_test_{}", uuid::Uuid::new_v4().simple())))
    }

    #[tokio::test]
    async fn a_replayed_older_event_never_overwrites_a_newer_row() {
        let Some(db) = live().await else { return };
        let rows = db.collection::<Document>("rm_books");
        upsert(&rows, Bson::from("b1"), doc! { "title": "first" }, 1).await.unwrap();
        update(&rows, Bson::from("b1"), doc! { "title": "second" }, 2).await.unwrap();
        // A crash before the cursor moved replays both events.
        upsert(&rows, Bson::from("b1"), doc! { "title": "first" }, 1).await.unwrap();
        update(&rows, Bson::from("b1"), doc! { "title": "second-old" }, 2).await.unwrap();
        let row = find(&db, "rm_books", "b1").await.unwrap().unwrap();
        assert_eq!(row.get_str("title").unwrap(), "second");
        assert_eq!(row.get_i64(POSITION).unwrap(), 2);
        delete(&rows, Bson::from("b1"), 1).await.unwrap();
        assert!(find(&db, "rm_books", "b1").await.unwrap().is_some(), "an older delete leaves a newer row");
        delete(&rows, Bson::from("b1"), 3).await.unwrap();
        assert!(find(&db, "rm_books", "b1").await.unwrap().is_none());
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn an_event_handled_again_after_a_restart_does_not_set_the_row_back() {
        let Some(db) = live().await else { return };
        let rows = db.collection::<Document>("rm_books");
        upsert(&rows, Bson::from("b3"), doc! { "state": "five" }, 5).await.unwrap();
        upsert(&rows, Bson::from("b3"), doc! { "state": "seven" }, 7).await.unwrap();
        upsert(&rows, Bson::from("b3"), doc! { "state": "five" }, 5).await.unwrap();
        update(&rows, Bson::from("b3"), doc! { "state": "five" }, 5).await.unwrap();
        let row = find(&db, "rm_books", "b3").await.unwrap().unwrap();
        assert_eq!((row.get_str("state").unwrap(), row.get_i64(POSITION).unwrap()), ("seven", 7));
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn a_stale_index_of_the_same_name_is_refused_not_passed_over() {
        let Some(db) = live().await else { return };
        let stale = IndexModel::builder().keys(doc! { "status": 1 }).options(mongodb::options::IndexOptions::builder().unique(true).build()).build();
        db.collection::<Document>("rm_books").create_index(stale).await.unwrap();
        // The boot turns this error into exit 78.
        assert!(ensure_indexes(&db, "rm_books", &["status"]).await.is_err());
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn a_row_written_before_positions_takes_the_next_event() {
        let Some(db) = live().await else { return };
        let rows = db.collection::<Document>("rm_books");
        rows.insert_one(doc! { "_id": "b2", "title": "old" }).await.unwrap();
        update(&rows, Bson::from("b2"), doc! { "title": "new" }, 7).await.unwrap();
        assert_eq!(find(&db, "rm_books", "b2").await.unwrap().unwrap().get_str("title").unwrap(), "new");
        let (found, total) = page(&db, "rm_books", doc! {}, doc! { "_id": 1 }, 10, 0).await.unwrap();
        assert_eq!((found.len(), total), (1, 1));
        assert_eq!(distinct(&db, "rm_books", "title", doc! {}).await.unwrap(), vec![Bson::from("new")]);
        db.drop().await.unwrap();
    }

    /// A row inserted after the items half was read shows in the total too: both halves come from
    /// one aggregate, so no page ever disagrees with its own total (blueprint rows.page: one
    /// `$facet` read, no count call in the read side).
    #[tokio::test]
    async fn page_and_total_come_from_one_read() {
        let Some(db) = live().await else { return };
        let rows = db.collection::<Document>("rm_books");
        for i in 0..5 {
            upsert(&rows, Bson::from(format!("k{i}")), doc! { "title": i }, i + 1).await.unwrap();
        }
        db.run_command(doc! { "profile": 0 }).await.unwrap();
        db.run_command(doc! { "profile": 2, "slowms": i64::MAX, "sampleRate": 1.0 }).await.unwrap();
        let (found, total) = page(&db, "rm_books", doc! { "title": { "$gte": 2 } }, doc! { "_id": 1 }, 2, 0).await.unwrap();
        db.run_command(doc! { "profile": 0 }).await.unwrap();
        assert_eq!((found.len(), total as usize), (2, 3), "items and total agree");
        let profile = db.collection::<Document>("system.profile");
        let ops: Vec<Document> = profile.find(doc! { "ns": format!("{}.rm_books", db.name()) }).await.unwrap().try_collect().await.unwrap();
        assert_eq!(ops.len(), 1, "one store read serves the page, saw {:?}", ops.iter().map(|d| d.get("op")).collect::<Vec<_>>());
        let command = ops[0].get_document("command").unwrap();
        assert!(command.contains_key("aggregate"), "the one read is the $facet aggregate, saw {command:?}");
        let stages: Vec<&str> = command.get_array("pipeline").unwrap().iter().filter_map(|s| s.as_document()?.keys().next().map(String::as_str)).collect();
        assert_eq!(stages, ["$match", "$sort", "$facet"], "items and total come from the $facet stages after the sort");
        db.drop().await.unwrap();
    }
}
