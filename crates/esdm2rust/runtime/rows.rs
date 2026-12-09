//! M13 `rows` (1001): the read store port of the projections and queries, over MongoDB. A write carries the position of
//! its event in `_position` and lands only on a row that is older, so an event handled again never sets a row back.
#![allow(dead_code, reason = "an app uses the row operations its read models need")]

use std::time::Duration;

use futures::TryStreamExt;
use futures::future::BoxFuture;
use mongodb::bson::{Bson, Document, doc};
use mongodb::error::Result;
use mongodb::{Collection, Database, IndexModel};
use serde_json::Value;

use crate::app::Answered;
use crate::store::Event;

const POSITION: &str = "_position";
/// More rows than any store holds, and still a number MongoDB takes as a count.
pub const MAX_ROWS: u64 = 1 << 50;
/// Rows of one batch of an upgrade.
pub const UPGRADE_BATCH: usize = 500;
/// Per collection the definition its derived fields follow, and how far an upgrade is.
pub const MARKS: &str = "derived_fields";
/// How long a delete is remembered at least, and how often the worker looks for older ones.
pub const DELETED_KEEP: Duration = Duration::from_secs(86_400);
pub const DELETED_SWEEP: Duration = Duration::from_secs(3_600);

/// A read model as the app keeps it.
pub struct ReadModel {
    pub collection: &'static str,
    pub subscription: &'static str,
    /// The columns an answer shows, the key first.
    pub columns: &'static [&'static str],
    /// The fields a query filters by.
    pub indexed: &'static [&'static str],
    /// An event removes rows, so the positions of the deletes are kept.
    pub deletes: bool,
    pub derived: Option<Derived>,
}

pub type Settle = fn(Database) -> BoxFuture<'static, Result<()>>;

/// The fields a query sorts or searches by, computed from a row before it is written.
pub struct Derived {
    /// What they follow: rows with the mark of another definition are upgraded.
    pub definition: &'static str,
    pub of: fn(&Document) -> Document,
    /// What is done at every start of the worker, before the mark is set.
    pub settle: Option<Settle>,
}

impl ReadModel {
    pub fn rows(&self, db: &Database) -> Collection<Document> {
        db.collection(self.collection)
    }

    /// The ids of removed rows, each with the position of its delete and when that was handled.
    pub fn deleted(&self, db: &Database) -> Collection<Document> {
        db.collection(&format!("{}_deleted", self.collection))
    }

    fn derive(&self, row: &mut Document) {
        if let Some(derived) = &self.derived {
            let fields = (derived.of)(row);
            row.extend(fields);
        }
    }
}

/// The position a row write carries: the event's place in the log.
pub fn position(event: &Event) -> i64 {
    event.id().parse().unwrap_or(-1)
}

/// The row `key`, when it was last written by an event before `position`.
fn older(key: &Bson, position: i64) -> Document {
    doc! { "_id": key.clone(), "$or": [{ POSITION: { "$exists": false } }, { POSITION: { "$lt": position } }] }
}

/// The same write by someone who read this state of the row, and nothing once another one wrote it.
fn unchanged(row: &Document) -> Document {
    doc! { "_id": row.get("_id").cloned(), POSITION: row.get(POSITION).cloned() }
}

pub fn duplicate_key(error: &mongodb::error::Error) -> bool {
    matches!(error.kind.as_ref(), mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(e)) if e.code == 11000)
}

/// One call of a projection to the read store; a test may lose it, or its answer.
pub async fn call<T>(call: impl IntoFuture<Output = Result<T>, IntoFuture: Send>) -> Result<T> {
    #[cfg(test)]
    faults::lose()?;
    let answer = call.answered().await;
    #[cfg(test)]
    faults::lose()?;
    answer
}

/// M13 `upsert`: the whole row, unless a newer event wrote or removed it already.
pub async fn upsert(db: &Database, model: &ReadModel, key: Bson, mut row: Document, position: i64) -> Result<()> {
    let rows = model.rows(db);
    if removed_later(db, model, &key, position).await? {
        return Ok(());
    }
    model.derive(&mut row);
    row.insert("_id", key.clone());
    row.insert(POSITION, position);
    match call(rows.replace_one(older(&key, position), row).upsert(true)).await {
        // The row exists with a newer position: the insert the upsert tried collides with it.
        Err(error) if !duplicate_key(&error) => return Err(error),
        _ => {}
    }
    // Again, since another worker may have removed it while it was written.
    removed_later(db, model, &key, position).await.map(|_| ())
}

/// Whether a later event removed the row. A worker may have written it after that delete and ended, so it goes here.
async fn removed_later(db: &Database, model: &ReadModel, key: &Bson, position: i64) -> Result<bool> {
    if !model.deletes {
        return Ok(false);
    }
    let removed = call(model.deleted(db).find_one(doc! { "_id": key.clone() })).await?.and_then(|d| d.get_i64("position").ok());
    let Some(removed) = removed.filter(|removed| *removed >= position) else { return Ok(false) };
    call(model.rows(db).delete_one(older(key, removed))).await?;
    Ok(true)
}

/// What an event states of an optional field; without it the column starts at its default.
#[allow(dead_code, reason = "only events with optional fields ask for it")]
pub fn given(event: &Value, field: &str, default: Value) -> Value {
    event.get(field).cloned().unwrap_or(default)
}

/// The columns an event changes: a field that is absent says nothing, a null that is there clears.
#[allow(dead_code, reason = "a read model that only inserts changes nothing")]
pub fn stated(event: &Value, fields: &[&str]) -> Document {
    fields.iter().filter_map(|name| Some(((*name).to_owned(), crate::projection::bson(event.get(name)?)))).collect()
}

/// Some columns of an existing row, under the same rule as `upsert`, and then the fields derived from the whole row.
pub async fn update(db: &Database, model: &ReadModel, key: Bson, mut set: Document, position: i64) -> Result<()> {
    let rows = model.rows(db);
    set.insert(POSITION, position);
    call(rows.update_one(older(&key, position), doc! { "$set": set })).await?;
    let Some(derived) = &model.derived else { return Ok(()) };
    // Also for an event handled again: the attempt before may have ended between the two writes.
    let Some(row) = call(rows.find_one(doc! { "_id": key })).await? else { return Ok(()) };
    let fields = (derived.of)(&row);
    if follows(&row, &fields) {
        return Ok(());
    }
    call(rows.update_one(unchanged(&row), doc! { "$set": fields })).await.map(|_| ())
}

/// M13 `delete`: removes the row, unless a newer event wrote it, and keeps the position of the delete.
pub async fn delete(db: &Database, model: &ReadModel, key: Bson, position: i64) -> Result<()> {
    let memory = doc! { "$max": { "position": position }, "$set": { "at": crate::process::iso(chrono::Utc::now()) } };
    call(model.deleted(db).update_one(doc! { "_id": key.clone() }, memory).upsert(true)).await?;
    call(model.rows(db).delete_one(older(&key, position))).await.map(|_| ())
}

/// Drops the deletes no redelivery can ask for any more: old ones, below the stored cursor.
pub async fn forget_deletes(db: &Database, model: &ReadModel) -> std::result::Result<(), crate::failure::Failure> {
    let Some(position) = crate::cursor::load(db, model.subscription).await? else { return Ok(()) };
    let at = crate::process::iso(chrono::Utc::now() - DELETED_KEEP);
    model.deleted(db).delete_many(doc! { "at": { "$lt": at }, "position": { "$lt": position } }).answered().await?;
    Ok(())
}

/// In the worker, at its start and once an hour, until it stops.
pub async fn forgetting(db: Database, models: &'static [&'static ReadModel], stopping: crate::registry::Ended) {
    let mut every = tokio::time::interval(DELETED_SWEEP);
    loop {
        tokio::select! {
            _ = every.tick() => {}
            () = stopping.ended() => return,
        }
        for model in models.iter().filter(|m| m.deletes) {
            if let Err(error) = forget_deletes(&db, model).await {
                tracing::warn!(collection = model.collection, error = %error.message, "old deletes not removed, the next round tries again");
            }
        }
    }
}

/// M13 `find`: one row by its key.
pub async fn find(db: &Database, model: &ReadModel, key: &str) -> Result<Option<Document>> {
    model.rows(db).find_one(doc! { "_id": key }).answered().await
}

/// M13 `page`: the rows of one page in `sort` order, and how many match across all pages, from one read. Two reads would
/// let a row projected in between sit in only one of the two.
pub async fn page(db: &Database, model: &ReadModel, filter: Document, sort: Document, limit: u64, offset: u64) -> Result<(Vec<Document>, u64)> {
    let mut items = vec![doc! { "$skip": count(offset) }];
    if limit > 0 {
        items.push(doc! { "$limit": count(limit) });
    }
    let read = async |items: Vec<Document>| {
        // The order sits before the split, so the store can take it from an index. The rows leave it one by one: a page of
        // large ones is no document the store could answer.
        let each = doc! { "$unwind": { "path": "$items", "preserveNullAndEmptyArrays": true } };
        let pipeline = vec![doc! { "$match": filter.clone() }, doc! { "$sort": sort.clone() }, doc! { "$facet": { "items": items, "total": [{ "$count": "n" }] } }, each];
        aggregate(db, model, pipeline).await.map(|answer| split(answer, "items"))
    };
    match read(items.clone()).await {
        Err(error) if too_large(&error) => {}
        other => return other,
    }
    // More than the store splits at once: first which rows in which version, then those versions, each in its own document.
    items.push(doc! { "$project": { POSITION: 1 } });
    for _ in 0..PAGE_READS {
        let (place, total) = read(items.clone()).await?;
        let mut rows = Vec::with_capacity(place.len());
        for versions in place.chunks(1000) {
            let wanted = doc! { "$or": versions.iter().map(unchanged).collect::<Vec<_>>() };
            rows.extend(candidates(db, model, wanted, Document::new()).await?);
        }
        if rows.len() == place.len() {
            let order: std::collections::HashMap<String, usize> = place.iter().enumerate().map(|(at, row)| (row.get("_id").map(Bson::to_string).unwrap_or_default(), at)).collect();
            rows.sort_by_key(|row| row.get("_id").and_then(|id| order.get(&id.to_string()).copied()));
            return Ok((rows, total));
        }
    }
    Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "the rows of the page changed during each read").into())
}

/// Reads of a page of very large rows, when some of them change in between.
const PAGE_READS: usize = 3;

/// More than 100 MB in one `$facet`.
fn too_large(error: &mongodb::error::Error) -> bool {
    matches!(error.kind.as_ref(), mongodb::error::ErrorKind::Command(error) if error.code == 4_031_700)
}

/// A number of rows as MongoDB takes it.
pub fn count(rows: u64) -> i64 {
    rows.min(MAX_ROWS) as i64
}

pub fn number(value: Option<&Bson>) -> Option<i64> {
    value.and_then(|v| v.as_i64().or_else(|| v.as_i32().map(i64::from)))
}

/// The rows and the count of an aggregate that ends with a `$facet` of both, its rows unwound.
pub fn split(answer: Vec<Document>, branch: &str) -> (Vec<Document>, u64) {
    let total = answer.first().and_then(|first| number(first.get_array("total").ok()?.first()?.as_document()?.get("n"))).unwrap_or(0);
    let rows = answer.into_iter().filter_map(|mut row| if let Some(Bson::Document(row)) = row.remove(branch) { Some(row) } else { None }).collect();
    (rows, u64::try_from(total).unwrap_or(0))
}

pub async fn aggregate(db: &Database, model: &ReadModel, pipeline: Vec<Document>) -> Result<Vec<Document>> {
    async { model.rows(db).aggregate(pipeline).await?.try_collect().await }.answered().await
}

/// M13 `distinct`: the texts one list field takes over all rows.
pub async fn distinct(db: &Database, model: &ReadModel, field: &str) -> Result<Vec<String>> {
    match model.rows(db).distinct(field, Document::new()).answered().await {
        Ok(values) => Ok(values.into_iter().filter_map(|value| if let Bson::String(text) = value { Some(text) } else { None }).collect()),
        // More than one document holds.
        Err(error) if matches!(error.kind.as_ref(), mongodb::error::ErrorKind::Command(e) if e.code == 17_217) => Ok(texts(db, model, &[field]).await?.into_iter().collect()),
        Err(error) => Err(error),
    }
}

/// Rows of one step of `texts`.
const TEXTS_STEP: i64 = 10_000;

/// The texts in the lists at these paths over all rows, however many there are.
pub async fn texts(db: &Database, model: &ReadModel, paths: &[&str]) -> Result<std::collections::BTreeSet<String>> {
    let projection: Document = paths.iter().map(|path| ((*path).to_owned(), Bson::Int32(1))).collect();
    let (mut found, mut after) = (std::collections::BTreeSet::new(), Bson::Null);
    loop {
        let rest = if after == Bson::Null { Document::new() } else { doc! { "_id": { "$gt": &after } } };
        let mut rows: mongodb::Cursor<Document> = model.rows(db).find(rest).sort(doc! { "_id": 1 }).limit(TEXTS_STEP).projection(projection.clone()).answered().await?;
        let mut seen = 0;
        while let Some(row) = rows.try_next().answered().await? {
            seen += 1;
            for path in paths {
                let value = path.split('.').try_fold(&Bson::Null, |at, name| if *at == Bson::Null { row.get(name) } else { at.as_document()?.get(name) });
                found.extend(value.and_then(Bson::as_array).into_iter().flatten().filter_map(Bson::as_str).map(str::to_owned));
            }
            after = row.get("_id").cloned().unwrap_or(Bson::Null);
        }
        if seen < TEXTS_STEP {
            return Ok(found);
        }
    }
}

/// M13 `candidates`: the rows a search can match, with only the fields `projection` keeps.
pub async fn candidates(db: &Database, model: &ReadModel, filter: Document, projection: Document) -> Result<Vec<Document>> {
    async { model.rows(db).find(filter).projection(projection).await?.try_collect().await }.answered().await
}

/// M13 `ensure_indexes`: one index for each field a query filters by; an existing one of the same definition is kept.
pub async fn ensure_indexes(db: &Database, model: &ReadModel, words: &[String]) -> Result<()> {
    let fields = model.indexed.iter().copied().chain(words.iter().map(String::as_str));
    let indexes: Vec<IndexModel> = fields.map(|field| IndexModel::builder().keys(doc! { field: 1 }).build()).collect();
    if indexes.is_empty() { Ok(()) } else { model.rows(db).create_indexes(indexes).await.map(|_| ()) }
}

/// Bytes of updates in one request; a command takes 16 MB.
const BULK_BYTES: usize = 7 * 1_048_576;

/// Many updates in as few requests as their size allows, each for itself; how many documents they inserted.
pub async fn bulk(rows: &Collection<Document>, updates: Vec<Document>) -> Result<usize> {
    let mut requests = Requests::to(rows);
    for update in updates {
        requests.add(update).await?;
    }
    requests.sent().await
}

/// Updates that go out as soon as they fill a request, so never more than one request of them is held.
struct Requests<'a> {
    rows: &'a Collection<Document>,
    part: Vec<Document>,
    size: usize,
    inserted: usize,
}

impl<'a> Requests<'a> {
    fn to(rows: &'a Collection<Document>) -> Self {
        Self { rows, part: Vec::new(), size: 0, inserted: 0 }
    }

    async fn add(&mut self, update: Document) -> Result<()> {
        let bytes = mongodb::bson::to_vec(&update).map_or(0, |bytes| bytes.len());
        if self.size + bytes > BULK_BYTES {
            self.flush().await?;
        }
        self.size += bytes;
        self.part.push(update);
        Ok(())
    }

    async fn flush(&mut self) -> Result<()> {
        self.size = 0;
        if !self.part.is_empty() {
            self.inserted += send(self.rows, std::mem::take(&mut self.part)).await?;
        }
        Ok(())
    }

    async fn sent(mut self) -> Result<usize> {
        self.flush().await?;
        Ok(self.inserted)
    }
}

async fn send(rows: &Collection<Document>, updates: Vec<Document>) -> Result<usize> {
    let namespace = rows.namespace();
    let answer = call(rows.client().database(&namespace.db).run_command(doc! { "update": &namespace.coll, "updates": updates, "ordered": false })).await?;
    match answer.get_array("writeErrors") {
        Ok(errors) if !errors.is_empty() => Err(mongodb::error::Error::custom(format!("{} updates of {namespace} failed: {}", errors.len(), errors[0]))),
        _ => Ok(answer.get_array("upserted").map_or(0, Vec::len)),
    }
}

fn follows(row: &Document, derived: &Document) -> bool {
    derived.iter().all(|(part, fields)| row.get(part) == Some(fields))
}

/// Gives every row the derived fields of this release, unless the mark of the collection says they have them. It goes on
/// where an upgrade before it stopped; two workers may do it at once.
pub async fn upgrade(db: &Database, model: &ReadModel) -> Result<()> {
    let Some(derived) = &model.derived else { return Ok(()) };
    let settle = async || match derived.settle {
        Some(settle) => settle(db.clone()).await,
        None => Ok(()),
    };
    let (marks, id, definition) = (db.collection::<Document>(MARKS), model.collection, derived.definition);
    let mark = async || marks.find_one(doc! { "_id": id }).answered().await;
    if mark().await?.is_some_and(|mark| mark.get_str("definition") == Ok(definition)) {
        return settle().await;
    }
    let fresh = doc! { "definition": definition, "after": null };
    let started = marks.update_one(doc! { "_id": id }, doc! { "$setOnInsert": { "upgrading": &fresh } }).upsert(true).answered().await;
    if let Err(error) = started && !duplicate_key(&error) {
        return Err(error);
    }
    marks.update_one(doc! { "_id": id, "upgrading.definition": { "$ne": definition } }, doc! { "$set": { "upgrading": fresh } }).answered().await?;
    let mut after = mark().await?.and_then(|mark| mark.get_document("upgrading").ok()?.get("after").cloned()).unwrap_or(Bson::Null);
    let (rows, mut seen) = (model.rows(db), 0);
    tracing::info!(collection = id, definition, %after, "upgrade of the rows starts");
    loop {
        let rest = if after == Bson::Null { Document::new() } else { doc! { "_id": { "$gt": &after } } };
        let mut batch: mongodb::Cursor<Document> = rows.find(rest).sort(doc! { "_id": 1 }).limit(UPGRADE_BATCH as i64).batch_size(UPGRADE_BATCH as u32).answered().await?;
        let (mut requests, mut looked) = (Requests::to(&rows), 0);
        while let Some(row) = batch.try_next().answered().await? {
            let fields = (derived.of)(&row);
            if !follows(&row, &fields) {
                // A row that a projection wrote since the read has its derived fields already.
                requests.add(doc! { "q": unchanged(&row), "u": { "$set": fields } }).await?;
            }
            looked += 1;
            after = row.get("_id").cloned().unwrap_or(Bson::Null);
        }
        requests.sent().await?;
        seen += looked;
        if looked < UPGRADE_BATCH {
            break;
        }
        marks.update_one(doc! { "_id": id, "upgrading.definition": definition }, doc! { "$max": { "upgrading.after": &after } }).answered().await?;
        if seen % (20 * UPGRADE_BATCH) == 0 {
            tracing::info!(collection = id, seen, "rows looked at");
        }
    }
    settle().await?;
    // Another release that upgrades to its own definition keeps its progress.
    marks.update_one(doc! { "_id": id, "upgrading.definition": definition }, doc! { "$set": { "definition": definition }, "$unset": { "upgrading": "" } }).answered().await?;
    tracing::info!(collection = id, seen, "upgrade done");
    Ok(())
}

/// Whether the worker has given every row the fields this release sorts and searches by.
pub async fn upgraded(db: &Database, models: &[&ReadModel]) -> Result<bool> {
    let wanted: Vec<Document> = models.iter().filter_map(|m| m.derived.as_ref().map(|d| doc! { "_id": m.collection, "definition": d.definition })).collect();
    if wanted.is_empty() {
        return Ok(true);
    }
    let many = wanted.len() as u64;
    db.collection::<Document>(MARKS).count_documents(doc! { "$or": wanted }).answered().await.map(|found| found == many)
}

#[cfg(test)]
#[allow(dead_code, reason = "only tests of lost answers draw one")]
pub mod faults {
    use std::cell::Cell;

    tokio::task_local! {
        /// The state of the generator that decides which calls of this task are lost.
        pub static DRAWN: Cell<u64>;
    }

    /// The next number of the sequence, below `n`.
    pub fn pick(state: &Cell<u64>, n: u64) -> u64 {
        state.set(state.get() * 48_271 % 2_147_483_647);
        state.get() % n
    }

    pub fn lose() -> mongodb::error::Result<()> {
        if DRAWN.try_with(|state| pick(state, 12) == 0).unwrap_or(false) { Err(crate::app::no_answer()) } else { Ok(()) }
    }
}
