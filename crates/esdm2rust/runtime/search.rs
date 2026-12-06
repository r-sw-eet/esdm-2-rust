//! The search index (proposal 0009): words in `q`, the relevance score, facet counts and the
//! distance from `near`, on top of the query parameters of proposal 0008. The store only holds
//! the words and narrows the rows to the candidates; matching, scoring and ordering run here, so
//! every store gives the same page.
#![allow(dead_code, reason = "an app uses only the search settings its model asks for")]

use std::cmp::Ordering;
use std::future::IntoFuture;
use std::collections::{BTreeMap, BTreeSet, HashMap};

use futures::TryStreamExt;
use mongodb::bson::{Bson, Document, doc};
use mongodb::options::FindOptions;
use mongodb::{Collection, Database, IndexModel};
use serde_json::{Map, Value, json};

use crate::error::ApiError;
use crate::query_runtime::{Filter, combined};
use crate::projection::{document, row_to_json};
use crate::text_runtime as text;

/// Word factors kept: a factor depends only on the spec, the query word and the stored word.
pub const FACTOR_LIMIT: usize = 200_000;
static FACTORS: std::sync::LazyLock<text::Memo<f64>> = std::sync::LazyLock::new(|| text::Memo::new(FACTOR_LIMIT));
/// The stored words per collection, kept while its vocabulary version stays.
type Words = std::sync::Arc<(BTreeSet<String>, BTreeSet<String>)>;
static VOCABULARIES: std::sync::LazyLock<std::sync::Mutex<HashMap<String, (i64, Words)>>> = std::sync::LazyLock::new(Default::default);

/// How a read model's words match (0009 section 1).
pub struct Spec {
    /// Search fields with their weights, in annotation order.
    pub fields: &'static [(&'static str, f64)],
    /// `search-prefix`: the shortest query word that also matches a word start; `None` is off.
    pub prefix: Option<usize>,
    /// `search-typos`: the lengths from which 1 and 2 typos are allowed; `None` is off.
    pub typos: Option<(usize, usize)>,
    pub second_spelling: bool,
    /// `search-synonyms`, one `(a, [b, c])` per line, as written.
    pub synonyms: &'static [(&'static str, &'static [&'static str])],
    pub stemming: bool,
    /// `search-prefixes`: the branch fields whose words a cut prefix may leave; `None` is off.
    pub branch_fields: Option<&'static [&'static str]>,
    /// `geo-point`: the latitude and longitude fields.
    pub geo: Option<(&'static str, &'static str)>,
}

/// One field of a sort value, resolved by the generator.
pub enum SortKey {
    Relevance,
    Distance,
    /// A read-model field; `text` sorts by the sort copy, then the bytes (0008 section 4).
    Field { name: &'static str, descending: bool, text: bool },
}

const VERB_PREFIXES: [&str; 7] = ["be", "ge", "ver", "zer", "ent", "er", "miss"];
const EXACT: f64 = 1.0;
const PREFIX: f64 = 0.5;
const TYPO: f64 = 0.25;

impl Spec {
    fn normalize(&self, word: String) -> String {
        if self.stemming { text::stem(&word) } else { word }
    }

    /// The hidden `_words` and `_second` of a row: per search field, its words and second spellings.
    pub fn index(&self, row: &Value) -> (Value, Value) {
        let mut words = Map::new();
        let mut second = Map::new();
        for (field, _) in self.fields {
            let texts: Vec<&str> = match row.get(*field) {
                Some(Value::String(s)) => vec![s.as_str()],
                Some(Value::Array(items)) => items.iter().filter_map(Value::as_str).collect(),
                _ => Vec::new(),
            };
            let mut first = Vec::new();
            let mut alt = Vec::new();
            for text in texts {
                for (w, s) in text::words_with_second(text) {
                    first.push(Value::from(self.normalize(w)));
                    if let Some(s) = s.filter(|_| self.second_spelling) {
                        alt.push(Value::from(self.normalize(s)));
                    }
                }
            }
            words.insert((*field).to_owned(), Value::Array(first));
            second.insert((*field).to_owned(), Value::Array(alt));
        }
        (Value::Object(words), Value::Object(second))
    }

    fn query_words(&self, q: &str) -> Vec<String> {
        let mut seen = BTreeSet::new();
        text::words(q).into_iter().map(|w| self.normalize(w)).filter(|w| seen.insert(w.clone())).collect()
    }

    /// Query word to the stored words it also matches exactly, both directions of every line.
    fn synonym_map(&self) -> HashMap<String, BTreeSet<String>> {
        let mut map: HashMap<String, BTreeSet<String>> = HashMap::new();
        let fold = |w: &str| text::words(w).into_iter().next().map(|w| self.normalize(w));
        for (a, targets) in self.synonyms {
            let Some(a) = fold(a) else { continue };
            for b in targets.iter().filter_map(|b| fold(b)) {
                map.entry(a.clone()).or_default().insert(b.clone());
                map.entry(b).or_default().insert(a.clone());
            }
        }
        map
    }

    /// The best match of one query word against a list of stored words: 1, 0.5, 0.25 or 0.
    fn best(&self, word: &str, stored: &[String], synonyms: Option<&BTreeSet<String>>) -> f64 {
        let length = word.chars().count();
        let allowed = match self.typos {
            Some((_, two)) if length >= two => 2,
            Some((one, _)) if length >= one => 1,
            _ => 0,
        };
        let mut best: f64 = 0.0;
        for s in stored {
            if s == word || synonyms.is_some_and(|set| set.contains(s)) {
                return EXACT;
            }
            if self.prefix.is_some_and(|p| length >= p) && s.starts_with(word) {
                best = best.max(PREFIX);
            } else if allowed > 0 && best < TYPO && s.chars().count().abs_diff(length) <= allowed && text::osa_distance(word, s, allowed) <= allowed {
                best = best.max(TYPO);
            }
        }
        best
    }
}

/// One row's words per field, read from its hidden fields.
struct Indexed {
    id: Bson,
    row: Value,
    words: Vec<Vec<String>>,
    second: Vec<Vec<String>>,
}

fn list_of(doc: &Document, outer: &str, field: &str) -> Vec<String> {
    doc.get_document(outer)
        .ok()
        .and_then(|d| d.get_array(field).ok())
        .map(|items| items.iter().filter_map(|b| b.as_str().map(str::to_owned)).collect())
        .unwrap_or_default()
}

fn indexed(spec: &Spec, doc: Document) -> Indexed {
    let words = spec.fields.iter().map(|(f, _)| list_of(&doc, "_words", f)).collect();
    let second = spec.fields.iter().map(|(f, _)| list_of(&doc, "_second", f)).collect();
    let id = doc.get("_id").cloned().unwrap_or(Bson::Null);
    Indexed { id, row: row_to_json(doc), words, second }
}

/// What one query word means for a search: itself, its synonyms, and maybe a cut verb prefix.
struct QueryWord {
    word: String,
    synonyms: Option<BTreeSet<String>>,
    /// The rest after a cut prefix; a match through it counts half (0009 section 1).
    cut: Option<String>,
}

struct Hit {
    score: f64,
    matched: Vec<bool>,
}

fn hit(spec: &Spec, row: &Indexed, words: &[QueryWord]) -> Option<Hit> {
    let mut score = 0.0;
    let mut matched = vec![false; spec.fields.len()];
    for word in words {
        let mut best: f64 = 0.0;
        for (i, (_, weight)) in spec.fields.iter().enumerate() {
            let mut field = spec.best(&word.word, &row.words[i], word.synonyms.as_ref());
            field = field.max(spec.best(&word.word, &row.second[i], word.synonyms.as_ref()) / 2.0);
            if let Some(cut) = &word.cut {
                field = field.max(spec.best(cut, &row.words[i], None) / 2.0);
                field = field.max(spec.best(cut, &row.second[i], None) / 4.0);
            }
            if field > 0.0 {
                matched[i] = true;
                best = best.max(field * weight);
            }
        }
        if best == 0.0 {
            return None;
        }
        score += best;
    }
    Some(Hit { score, matched })
}

/// `near` as a point, or `400` (0009 section 6).
pub fn point(query: &str, near: &str) -> Result<(f64, f64), ApiError> {
    let refuse = |message: &str| ApiError::bad_parameter(query, "near", message, "INVALID_PARAMETER");
    let decimal = |t: &str| {
        let t = t.trim();
        let t = t.strip_prefix('-').unwrap_or(t);
        let (whole, fraction) = t.split_once('.').unwrap_or((t, "0"));
        let digits = |p: &str| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit());
        (digits(whole) && digits(fraction)).then(|| t.to_owned())
    };
    let shape = || refuse("near must be a point <lat>,<lng>");
    let (lat, lng) = near.split_once(',').ok_or_else(shape)?;
    decimal(lat).zip(decimal(lng)).ok_or_else(shape)?;
    let lat: f64 = lat.trim().parse().map_err(|_| shape())?;
    let lng: f64 = lng.trim().parse().map_err(|_| shape())?;
    if !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lng) {
        return Err(refuse("near must lie within latitude -90 to 90 and longitude -180 to 180"));
    }
    Ok((lat, lng))
}

/// The haversine distance on a sphere of 6,371,000 m, in whole meters, a half rounding up.
pub fn distance_m((lat1, lng1): (f64, f64), (lat2, lng2): (f64, f64)) -> i64 {
    let (p1, p2) = (lat1.to_radians(), lat2.to_radians());
    let dp = (lat2 - lat1).to_radians();
    let dl = (lng2 - lng1).to_radians();
    let a = (dp / 2.0).sin().powi(2) + p1.cos() * p2.cos() * (dl / 2.0).sin().powi(2);
    let d = 2.0 * 6_371_000.0 * a.min(1.0).sqrt().asin();
    (d + 0.5).floor() as i64
}

fn compare_field(a: &Value, b: &Value, text: bool) -> Ordering {
    match (a, b) {
        (Value::String(x), Value::String(y)) if text => {
            text::sort_copy(x).cmp(&text::sort_copy(y)).then_with(|| x.as_bytes().cmp(y.as_bytes()))
        }
        (Value::String(x), Value::String(y)) => x.as_bytes().cmp(y.as_bytes()),
        (Value::Number(x), Value::Number(y)) => {
            x.as_f64().unwrap_or(0.0).partial_cmp(&y.as_f64().unwrap_or(0.0)).unwrap_or(Ordering::Equal)
        }
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        _ => Ordering::Equal,
    }
}

struct Scored {
    id: Bson,
    row: Value,
    key: String,
    score: f64,
    matched: Vec<bool>,
    distance: Option<i64>,
    /// Per sort key the sort copy of a text field's string, worked out once instead of per comparison.
    copies: Vec<Option<String>>,
}

fn copies(row: &Value, sort: &[SortKey]) -> Vec<Option<String>> {
    sort.iter()
        .map(|k| match k {
            SortKey::Field { name, text: true, .. } => row[*name].as_str().map(text::sort_copy),
            _ => None,
        })
        .collect()
}

fn order(a: &Scored, b: &Scored, sort: &[SortKey]) -> Ordering {
    for (i, key) in sort.iter().enumerate() {
        let ordering = match key {
            SortKey::Relevance => b.score.partial_cmp(&a.score).unwrap_or(Ordering::Equal),
            SortKey::Distance => a.distance.cmp(&b.distance),
            SortKey::Field { name, descending, text } => {
                let o = match (&a.copies[i], &b.copies[i], a.row[*name].as_str(), b.row[*name].as_str()) {
                    (Some(x), Some(y), Some(p), Some(q)) => x.cmp(y).then_with(|| p.as_bytes().cmp(q.as_bytes())),
                    _ => compare_field(&a.row[*name], &b.row[*name], *text),
                };
                if *descending { o.reverse() } else { o }
            }
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    a.key.as_bytes().cmp(b.key.as_bytes())
}

/// Which hidden word lists a candidate carries: none, or only the words a query can match.
enum WordLists {
    Skip,
    Only(Vec<String>),
}

/// What scoring, order and facets read of a candidate; the page's rows are read whole afterwards.
fn slim(spec: &Spec, fields: &[&str], lists: &WordLists) -> Document {
    let mut projection = Document::new();
    for field in fields {
        projection.insert(*field, 1);
    }
    for outer in ["_words", "_second"] {
        match lists {
            WordLists::Skip => {}
            WordLists::Only(wanted) => {
                // A stored word no query word matches adds nothing to a score, so it stays in the store.
                let mut inner = Document::new();
                for (field, _) in spec.fields {
                    let input = doc! { "$ifNull": [format!("${outer}.{field}"), []] };
                    inner.insert(*field, doc! { "$filter": { "input": input, "cond": { "$in": ["$$this", wanted.clone()] } } });
                }
                projection.insert(outer, inner);
            }
        }
    }
    projection
}

/// The row fields a candidate needs: the key, the sort fields, the position for `near`, the facets.
fn candidate_fields<'a>(spec: &Spec, key: &'a str, sort: &[SortKey], near: bool, facets: &[&'a str]) -> Vec<&'a str> {
    let mut fields = vec![key];
    for k in sort {
        if let SortKey::Field { name, .. } = k {
            fields.push(name);
        }
    }
    if let Some((lat, lng)) = spec.geo.filter(|_| near) {
        fields.extend([lat, lng]);
    }
    fields.extend(facets);
    fields
}

async fn rows(db: &Database, collection: &str, filter: Document, projection: Document, spec: &Spec) -> Result<Vec<Indexed>, ApiError> {
    let found = crate::rows::candidates(db, collection, filter, Some(projection)).await?;
    Ok(found.into_iter().map(|d| indexed(spec, d)).collect())
}

/// A distance in meters from `near` as a store expression, unrounded and within a meter of
/// `distance`; a position that is not a number counts as 0, as it does there.
fn store_distance((lat, lng): (f64, f64), (lat_field, lng_field): (&str, &str)) -> Document {
    let rad = std::f64::consts::PI / 180.0;
    let at = |field: &str| doc! { "$cond": [{ "$isNumber": format!("${field}") }, format!("${field}"), 0.0] };
    let half = |field: &str, from: f64| doc! { "$sin": { "$divide": [{ "$multiply": [{ "$subtract": [at(field), from] }, rad] }, 2.0] } };
    let a = doc! { "$add": [
        { "$pow": [half(lat_field, lat), 2.0] },
        { "$multiply": [lat.to_radians().cos(), { "$cos": { "$multiply": [at(lat_field), rad] } }, { "$pow": [half(lng_field, lng), 2.0] }] },
    ] };
    doc! { "$multiply": [2.0 * 6_371_000.0, { "$asin": { "$sqrt": { "$min": [1.0, a] } } }] }
}

/// The rows of a word-less search sorted by distance first that can reach the page, with the total
/// from the same aggregate: the store ranks by `store_distance`, and every row within 2 m of the
/// page's last one comes back, so ties stay whole. One `$facet` read serves the rows and the count.
async fn nearest(db: &Database, collection: &str, filter: &Document, mut projection: Document, spec: &Spec, (from, geo): ((f64, f64), (&str, &str)), reach: usize) -> Result<(Vec<Indexed>, usize), ApiError> {
    projection.insert("_reach", 1);
    let reach = reach.max(1);
    let mut limit = reach + 32;
    loop {
        let pipeline = vec![
            doc! { "$match": filter.clone() },
            doc! { "$addFields": { "_reach": store_distance(from, geo) } },
            doc! { "$facet": {
                "ranked": [
                    doc! { "$sort": { "_reach": 1, "_id": 1 } },
                    doc! { "$limit": i64::try_from(limit).unwrap_or(i64::MAX) },
                    doc! { "$project": projection.clone() },
                ],
                "total": [{ "$count": "n" }],
            } },
        ];
        let answered: Vec<Document> = db.collection::<Document>(collection).aggregate(pipeline).await?.try_collect().await?;
        let Some(answer) = answered.into_iter().next() else { return Ok((Vec::new(), 0)) };
        let total = usize::try_from(crate::rows::facet_count(&answer, "total")).unwrap_or(usize::MAX);
        let ranked = crate::rows::facet_rows(&answer, "ranked");
        let reach_of = |d: &Document| d.get_f64("_reach").unwrap_or(f64::INFINITY);
        let cut = if ranked.len() >= reach { reach_of(&ranked[reach - 1]) + 2.0 } else { f64::INFINITY };
        if ranked.len() < limit || ranked.last().is_some_and(|d| reach_of(d) > cut) {
            let rows = ranked.into_iter().filter(|d| reach_of(d) <= cut).map(|d| indexed(spec, d)).collect();
            return Ok((rows, total));
        }
        limit = limit.saturating_mul(2);
    }
}

fn id_text(id: &Bson) -> String {
    id.clone().into_relaxed_extjson().to_string()
}

/// The page's rows whole, in page order, each with what it scored. A row that was removed since
/// it was scored, or no longer passes the filter or holds the words, is no row of this page.
async fn whole<'a>(
    db: &Database,
    collection: &str,
    page: &[&'a Scored],
    filter: &Document,
    spec: &Spec,
    words: &[QueryWord],
) -> Result<Vec<(&'a Scored, Value)>, ApiError> {
    if page.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<Bson> = page.iter().map(|s| s.id.clone()).collect();
    // The word lists come along only when there are words to check the row against.
    let hidden = if words.is_empty() { doc! { "_words": 0, "_second": 0, "_sort": 0 } } else { doc! { "_sort": 0 } };
    let found: Vec<Document> = db
        .collection::<Document>(collection)
        .find(both(&doc! { "_id": { "$in": ids } }, filter.clone()))
        .with_options(FindOptions::builder().projection(hidden).build())
        .await?
        .try_collect()
        .await?;
    let mut by_id: HashMap<String, Value> = found
        .into_iter()
        .map(|d| indexed(spec, d))
        .filter(|row| hit(spec, row, words).is_some())
        .map(|row| (id_text(&row.id), row.row))
        .collect();
    Ok(page.iter().filter_map(|s| by_id.remove(&id_text(&s.id)).map(|row| (*s, row))).collect())
}

/// The hidden word arrays a search reads: `_words` always, `_second` only when it is filled.
fn word_paths(spec: &Spec) -> Vec<String> {
    let mut paths: Vec<String> = spec.fields.iter().map(|(f, _)| format!("_words.{f}")).collect();
    if spec.second_spelling {
        paths.extend(spec.fields.iter().map(|(f, _)| format!("_second.{f}")));
    }
    paths
}

/// The multikey indexes the candidate filter and the vocabulary read; creating one twice is a no-op.
pub async fn ensure_indexes(db: &Database, collection: &str, spec: &Spec) -> mongodb::error::Result<()> {
    let models: Vec<IndexModel> = word_paths(spec).into_iter().map(|path| IndexModel::builder().keys(doc! { path: 1 }).build()).collect();
    db.collection::<Document>(collection).create_indexes(models).await.map(|_| ())
}

// ---- the vocabulary of a search index (0009) ----

/// A word is a string, so the version document can never be taken for one.
const VERSION_ID: i32 = 0;

/// What this process remembers of one vocabulary between a row write and its settled words.
#[derive(Default)]
struct VocabularyState {
    /// Per row whose write is not settled yet: the words it gave up. A failed attempt leaves its entry.
    open: HashMap<String, BTreeSet<String>>,
    /// The word set changed, or may have, since the version last moved.
    changed: bool,
}

static VOCABULARY_STATES: std::sync::LazyLock<std::sync::Mutex<HashMap<String, VocabularyState>>> = std::sync::LazyLock::new(Default::default);

fn with_state<R>(vocabulary: &Collection<Document>, f: impl FnOnce(&mut VocabularyState) -> R) -> R {
    let namespace = vocabulary.namespace().to_string();
    f(VOCABULARY_STATES.lock().unwrap_or_else(|e| e.into_inner()).entry(namespace).or_default())
}

/// `<collection>_vocabulary`: one document per word the rows hold, beside the version document.
fn vocabulary_of(rows: &Collection<Document>) -> Collection<Document> {
    let namespace = rows.namespace();
    crate::query_runtime::vocabulary_versions(&rows.client().database(&namespace.db), &namespace.coll)
}

fn stored_words_of(hidden: Option<&Document>) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for part in ["_words", "_second"] {
        let Some(Bson::Document(fields)) = hidden.and_then(|h| h.get(part)) else { continue };
        for list in fields.values() {
            if let Bson::Array(words) = list {
                out.extend(words.iter().filter_map(|w| w.as_str().map(str::to_owned)));
            }
        }
    }
    out
}

fn key_text(key: &Bson) -> String {
    match key {
        Bson::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// Moves the version after a change of the word set, so every reader drops its copy.
async fn announce(vocabulary: &Collection<Document>) -> mongodb::error::Result<()> {
    if !with_state(vocabulary, |state| std::mem::take(&mut state.changed)) {
        return Ok(());
    }
    let moved = vocabulary.update_one(doc! { "_id": VERSION_ID }, doc! { "$inc": { "version": 1_i64 } }).upsert(true).await;
    if moved.is_err() {
        with_state(vocabulary, |state| state.changed = true);
    }
    moved.map(|_| ())
}

// Called by the lane that just wrote the row holding the words; it also clears the mark of a drop
// in flight, which then finds its mark gone and keeps the word.
async fn add_words(vocabulary: &Collection<Document>, words: Vec<String>) -> mongodb::error::Result<()> {
    if words.is_empty() {
        return Ok(());
    }
    let answers = futures::future::join_all(words.iter().map(|word| {
        vocabulary.update_one(doc! { "_id": word }, doc! { "$unset": { "leaving": "" } }).upsert(true).into_future()
    }))
    .await;
    // An answer that never came may have added words all the same.
    let added = answers.iter().any(|a| a.as_ref().map_or(true, |r| r.upserted_id.is_some()));
    if added {
        with_state(vocabulary, |state| state.changed = true);
    }
    answers.into_iter().find_map(Result::err).map_or(Ok(()), Err)
}

/// Drops a word no row holds any more. A row that takes the word in between clears the mark and keeps it.
async fn drop_word(rows: &Collection<Document>, vocabulary: &Collection<Document>, paths: &[String], word: &str) -> mongodb::error::Result<()> {
    let held = || async {
        let holders: Vec<Document> = paths.iter().map(|path| doc! { path.as_str(): word }).collect();
        rows.find_one(doc! { "$or": holders }).projection(doc! { "_id": 1 }).await.map(|row| row.is_some())
    };
    if held().await? {
        return Ok(());
    }
    let mark = uuid::Uuid::new_v4().to_string();
    let marked = vocabulary.update_one(doc! { "_id": word }, doc! { "$set": { "leaving": &mark } }).await?;
    if marked.matched_count == 0 || held().await? {
        return Ok(());
    }
    let dropped = vocabulary.delete_one(doc! { "_id": word, "leaving": &mark }).await;
    if dropped.as_ref().map_or(true, |d| d.deleted_count != 0) {
        with_state(vocabulary, |state| state.changed = true);
    }
    dropped.map(|_| ())
}

// Every drop runs to its end before a failure is told, so a retry never meets one still in flight.
async fn drop_words(rows: &Collection<Document>, vocabulary: &Collection<Document>, spec: &Spec, words: Vec<String>) -> mongodb::error::Result<()> {
    let paths = word_paths(spec);
    let drops = futures::future::join_all(words.iter().map(|word| drop_word(rows, vocabulary, &paths, word))).await;
    drops.into_iter().find_map(Result::err).map_or(Ok(()), Err)
}

/// One write of a row's stored words: `before` and `after` hold its hidden fields (`None` without a
/// row), and `write` changes the row in one step. Then the vocabulary gains the row's new words and
/// loses those no row holds.
pub async fn write_words(
    rows: &Collection<Document>,
    spec: &Spec,
    key: &str,
    before: Option<&Document>,
    after: Option<&Document>,
    write: impl std::future::Future<Output = mongodb::error::Result<()>>,
) -> mongodb::error::Result<()> {
    let vocabulary = vocabulary_of(rows);
    let (old, now) = (stored_words_of(before), stored_words_of(after));
    // An entry still open is a failed attempt: its write may have landed, so every word settles again.
    let (retried, lost) = with_state(&vocabulary, |state| {
        let retried = state.open.get(key).cloned();
        let mut lost = retried.clone().unwrap_or_default();
        lost.extend(old.iter().filter(|w| !now.contains(*w)).cloned());
        state.open.insert(key.to_owned(), lost.clone());
        (retried.is_some(), lost)
    });
    write.await?;
    add_words(&vocabulary, now.iter().filter(|w| retried || !old.contains(*w)).cloned().collect()).await?;
    drop_words(rows, &vocabulary, spec, lost.into_iter().filter(|w| !now.contains(w)).collect()).await?;
    with_state(&vocabulary, |state| state.open.remove(key));
    announce(&vocabulary).await
}

/// Rewrites a search row's hidden fields after a write (sort copies, `_words`, `_second`) and
/// settles the vocabulary with it.
pub async fn reindex_words(rows: &Collection<Document>, id: Bson, sorted: &[&str], spec: &Spec, before: Option<Document>) -> mongodb::error::Result<()> {
    let Some(row) = rows.find_one(doc! { "_id": id.clone() }).await? else {
        return Ok(());
    };
    let json = row_to_json(row.clone());
    let (words, second) = spec.index(&json);
    let mut hidden = Document::new();
    hidden.insert("_sort", document(Value::Object(crate::query_runtime::sort_copies(&json, sorted))));
    hidden.insert("_words", document(words));
    hidden.insert("_second", document(second));
    let write = rows.update_one(doc! { "_id": id.clone() }, doc! { "$set": hidden.clone() });
    write_words(rows, spec, &key_text(&id), before.as_ref(), Some(&hidden), async { write.await.map(|_| ()) }).await
}

/// The stored words of a row before a projection writes it (a replaced row loses them).
pub async fn hidden_of(rows: &Collection<Document>, id: Bson) -> mongodb::error::Result<Option<Document>> {
    rows.find_one(doc! { "_id": id }).projection(doc! { "_words": 1, "_second": 1 }).await
}

/// M13 `delete` of a search row: its words leave the vocabulary once no other row holds them.
pub async fn delete_words(rows: &Collection<Document>, id: Bson, position: i64, spec: &Spec) -> mongodb::error::Result<()> {
    let before = hidden_of(rows, id.clone()).await?;
    write_words(rows, spec, &key_text(&id), before.as_ref(), None, crate::rows::delete(rows, id.clone(), position)).await
}

/// Makes the vocabulary equal to the words the rows hold; both roles run it at start, before the
/// projections write.
pub async fn reconcile_words(db: &Database, collection: &str, spec: &Spec) -> mongodb::error::Result<()> {
    let rows = db.collection::<Document>(collection);
    let vocabulary = vocabulary_of(&rows);
    let lists = futures::future::try_join_all(word_paths(spec).into_iter().map(|path| {
        let rows = rows.clone();
        async move { rows.distinct(path, Document::new()).await }
    }))
    .await?;
    let held: BTreeSet<String> = lists.into_iter().flatten().filter_map(|w| w.as_str().map(str::to_owned)).collect();
    let known: Vec<String> = vocabulary
        .find(doc! { "_id": { "$type": "string" } })
        .projection(doc! { "_id": 1 })
        .await?
        .try_collect::<Vec<Document>>()
        .await?
        .iter()
        .filter_map(|d| d.get_str("_id").ok().map(str::to_owned))
        .collect();
    let missing: Vec<String> = held.iter().filter(|w| !known.contains(w)).cloned().collect();
    for chunk in missing.chunks(1000) {
        add_words(&vocabulary, chunk.to_vec()).await?;
    }
    let stale: Vec<String> = known.into_iter().filter(|w| !held.contains(w)).collect();
    for chunk in stale.chunks(16) {
        drop_words(&rows, &vocabulary, spec, chunk.to_vec()).await?;
    }
    with_state(&vocabulary, |state| state.changed = true);
    announce(&vocabulary).await
}

/// Every stored word (the vocabulary documents) and the words of the branch fields, read once per
/// vocabulary version. The version is read before the words, so a copy is never kept too long.
async fn vocabulary(db: &Database, collection: &str, spec: &Spec) -> Result<Words, ApiError> {
    let versions = crate::query_runtime::vocabulary_versions(db, collection);
    let version_doc = versions.find_one(doc! { "_id": VERSION_ID }).await?;
    let version = version_doc.and_then(|d| d.get("version").and_then(|v| v.as_i64().or_else(|| v.as_i32().map(i64::from)))).unwrap_or(0);
    let cache_key = format!("{}.{collection}", db.name());
    if let Some((known, words)) = VOCABULARIES.lock().unwrap_or_else(|e| e.into_inner()).get(&cache_key)
        && *known == version
    {
        return Ok(words.clone());
    }
    let rows = db.collection::<Document>(collection);
    let branch_paths: Vec<String> = spec.branch_fields.unwrap_or_default().iter().map(|f| format!("_words.{f}")).collect();
    let stored_read = async {
        let docs: Vec<Document> = versions.find(doc! { "_id": { "$type": "string" } }).projection(doc! { "_id": 1 }).await?.try_collect().await?;
        Ok::<_, mongodb::error::Error>(docs.iter().filter_map(|d| d.get_str("_id").ok().map(str::to_owned)).collect::<BTreeSet<String>>())
    };
    let branch_read = futures::future::try_join_all(branch_paths.iter().map(|path| rows.distinct(path, Document::new()).into_future()));
    let (stored, lists) = futures::try_join!(stored_read, branch_read)?;
    let branch: BTreeSet<String> = lists.into_iter().flatten().filter_map(|b| match b {
        Bson::String(s) => Some(s),
        _ => None,
    }).collect();
    let words: Words = std::sync::Arc::new((stored, branch));
    VOCABULARIES.lock().unwrap_or_else(|e| e.into_inner()).insert(cache_key, (version, words.clone()));
    Ok(words)
}

/// Per query word the stored words it matches, as `$in` over the word arrays: exactly the rows
/// `hit` admits, plus every stored word some query word matches. `None` when some word matches nothing.
fn word_filter(spec: &Spec, words: &[QueryWord], stored: &BTreeSet<String>) -> Option<(Document, Vec<String>)> {
    let paths = word_paths(spec);
    let mut parts = Vec::new();
    let mut wanted = BTreeSet::new();
    for word in words {
        let one = |w: &String, target: &str, synonyms: Option<&BTreeSet<String>>| {
            let listed = synonyms.map(|s| s.iter().cloned().collect::<Vec<_>>().join("\u{0}")).unwrap_or_default();
            let key = format!("{:p}\u{0}{target}\u{0}{listed}\u{0}{w}", spec);
            FACTORS.get_or(&key, || spec.best(target, std::slice::from_ref(w), synonyms)) > 0.0
        };
        let matching: Vec<&String> = stored
            .iter()
            .filter(|w| one(w, &word.word, word.synonyms.as_ref()) || word.cut.as_deref().is_some_and(|c| one(w, c, None)))
            .collect();
        if matching.is_empty() {
            return None;
        }
        wanted.extend(matching.iter().map(|w| (*w).clone()));
        let any: Vec<Document> = paths.iter().map(|path| doc! { path.as_str(): { "$in": matching.clone() } }).collect();
        parts.push(doc! { "$or": any });
    }
    let filter = if parts.len() == 1 { parts.remove(0) } else { doc! { "$and": parts } };
    Some((filter, wanted.into_iter().collect()))
}

fn both(a: &Document, b: Document) -> Document {
    match (a.is_empty(), b.is_empty()) {
        (true, _) => b,
        (_, true) => a.clone(),
        _ => doc! { "$and": [a.clone(), b] },
    }
}

/// The facet values of rows: each row counts each of its string values once.
fn tally<'a>(rows: impl Iterator<Item = &'a Indexed>, facet: &str) -> BTreeMap<String, u64> {
    let mut tally: BTreeMap<String, u64> = BTreeMap::new();
    for row in rows {
        let values: BTreeSet<String> = match &row.row[facet] {
            Value::String(s) => BTreeSet::from([s.clone()]),
            Value::Array(items) => items.iter().filter_map(Value::as_str).map(str::to_owned).collect(),
            _ => BTreeSet::new(),
        };
        for value in values {
            *tally.entry(value).or_default() += 1;
        }
    }
    tally
}

/// The same count as `tally` over every row the filter admits, counted in the store.
async fn tally_in_store(db: &Database, collection: &str, facet: &str, filter: Document) -> Result<BTreeMap<String, u64>, ApiError> {
    let field = format!("${facet}");
    let pipeline = vec![
        doc! { "$match": filter },
        doc! { "$project": { "_id": 0, "v": { "$cond": [{ "$isArray": [field.as_str()] }, { "$setUnion": [field.as_str()] }, [field.as_str()]] } } },
        doc! { "$unwind": "$v" },
        doc! { "$match": { "v": { "$type": "string" } } },
        doc! { "$group": { "_id": "$v", "count": { "$sum": 1 } } },
    ];
    let groups: Vec<Document> = db.collection::<Document>(collection).aggregate(pipeline).await?.try_collect().await?;
    Ok(groups
        .into_iter()
        .filter_map(|g| {
            let value = g.get_str("_id").ok()?.to_owned();
            let count = g.get("count").and_then(|c| c.as_i64().or_else(|| c.as_i32().map(i64::from)))?;
            Some((value, u64::try_from(count).unwrap_or(0)))
        })
        .collect())
}

fn facet_list(tally: BTreeMap<String, u64>) -> Value {
    let mut entries: Vec<(String, u64)> = tally.into_iter().collect();
    entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.as_bytes().cmp(b.0.as_bytes())));
    Value::Array(entries.into_iter().map(|(value, count)| json!({ "value": value, "count": count })).collect())
}

/// The answer to a search that matches nothing in `q`, or asks with no word at all.
fn empty(facets: &[&str]) -> Value {
    let mut out = json!({ "items": [], "total": 0 });
    if !facets.is_empty() {
        out["facets"] = Value::Object(facets.iter().map(|f| ((*f).to_owned(), json!([]))).collect());
    }
    out
}

/// A search over the read model: `{ items, total }`, plus `facets` and `hits` (0009 section 7).
/// `total` and `facets` count the rows as they were scored.
#[allow(clippy::too_many_arguments, reason = "one call per generated query handler")]
pub async fn run(
    db: &Database,
    query: &str,
    collection: &str,
    key: &str,
    spec: &Spec,
    params: &Map<String, Value>,
    filters: &[Filter],
    facets: &[&str],
    sort: &[SortKey],
) -> Result<Value, ApiError> {
    let near = match params.get("near").and_then(Value::as_str) {
        Some(text) => Some(point(query, text)?),
        None => None,
    };
    if near.is_none() && sort.iter().any(|k| matches!(k, SortKey::Distance)) {
        return Err(ApiError::bad_parameter(query, "near", "sort by distance needs near", "INVALID_PARAMETER"));
    }
    let q = params.get("q").and_then(Value::as_str).filter(|q| !q.trim().is_empty());
    let words = q.map(|q| spec.query_words(q));
    if words.as_ref().is_some_and(Vec::is_empty) {
        return Ok(empty(facets));
    }
    let words = words.unwrap_or_default();
    let (query_words, words_filter) = prepare(db, collection, spec, &words).await?;
    let (narrow, lists) = match words_filter {
        _ if words.is_empty() => (Some(Document::new()), WordLists::Skip),
        Some((filter, wanted)) => (Some(filter), WordLists::Only(wanted)),
        None => (None, WordLists::Skip),
    };
    let filter = combined(filters, None);
    let fields = candidate_fields(spec, key, sort, near.is_some(), facets);
    let page = params.get("page").and_then(Value::as_u64).unwrap_or(1).max(1) as usize;
    let size = params.get("pageSize").and_then(Value::as_u64).unwrap_or(50) as usize;
    // With no word every row scores alike, so a leading distance decides which rows can reach the page.
    let ranked = match (near, spec.geo, sort.iter().find(|k| !matches!(k, SortKey::Relevance))) {
        (Some(from), Some(geo), Some(SortKey::Distance)) if words.is_empty() => Some((from, geo)),
        _ => None,
    };
    let mut ranked_total = None;
    let candidates = match (&narrow, ranked) {
        (Some(_), Some(around)) => {
            let (found, total) = nearest(db, collection, &filter, slim(spec, &fields, &lists), spec, around, page.saturating_mul(size)).await?;
            ranked_total = Some(total);
            found
        }
        (Some(narrow), None) => rows(db, collection, both(narrow, filter.clone()), slim(spec, &fields, &lists), spec).await?,
        (None, _) => Vec::new(),
    };
    let mut scored: Vec<Scored> = candidates
        .iter()
        .filter_map(|row| {
            let hit = hit(spec, row, &query_words)?;
            let distance = near.zip(spec.geo).map(|(point, (lat, lng))| {
                distance_m(point, (row.row[lat].as_f64().unwrap_or(0.0), row.row[lng].as_f64().unwrap_or(0.0)))
            });
            let key_text = match &row.row[key] {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            let copies = copies(&row.row, sort);
            Some(Scored { id: row.id.clone(), key: key_text, score: hit.score, matched: hit.matched, distance, row: row.row.clone(), copies })
        })
        .collect();
    scored.sort_by(|a, b| order(a, b, sort));

    let total = ranked_total.unwrap_or(scored.len());
    let slice: Vec<&Scored> = scored.iter().skip((page - 1).saturating_mul(size)).take(size).collect();
    // The page read and the facet counts are independent reads of one request: they run at once.
    let (candidates, narrow, filter, query_words, lists) = (&candidates, &narrow, &filter, &query_words, &lists);
    let counts = futures::future::try_join_all(facets.iter().map(|facet| async move {
        let own = combined(filters, Some(facet));
        let counted = match narrow {
            _ if own == *filter && ranked.is_none() => tally(candidates.iter().filter(|r| hit(spec, r, query_words).is_some()), facet),
            // With no query word every row is a hit, so the store can count.
            Some(narrow) if query_words.is_empty() => tally_in_store(db, collection, facet, both(narrow, own)).await?,
            Some(narrow) => {
                let fetched = rows(db, collection, both(narrow, own), slim(spec, &[*facet], lists), spec).await?;
                tally(fetched.iter().filter(|r| hit(spec, r, query_words).is_some()), facet)
            }
            None => BTreeMap::new(),
        };
        Ok::<_, ApiError>(((*facet).to_owned(), facet_list(counted)))
    }));
    let (paged, counts) = futures::try_join!(whole(db, collection, &slice, filter, spec, query_words), counts)?;
    let (slice, items): (Vec<&Scored>, Vec<Value>) = paged.into_iter().unzip();
    let mut out = json!({ "items": items, "total": total });
    if !facets.is_empty() {
        out["facets"] = Value::Object(counts.into_iter().collect());
    }
    if !words.is_empty() || near.is_some() {
        let hits: Vec<Value> = slice
            .iter()
            .map(|s| {
                let matched: Vec<&str> =
                    spec.fields.iter().zip(&s.matched).filter(|(_, m)| **m).map(|((f, _), _)| *f).collect();
                let mut entry = json!({ "matchedIn": matched });
                if let Some(d) = s.distance {
                    entry["distance"] = Value::from(d);
                }
                entry
            })
            .collect();
        out["hits"] = Value::Array(hits);
    }
    Ok(out)
}

/// Synonyms and prefix cuts for each query word, plus the filter that narrows the rows to the
/// candidates and the stored words they can match: empty for no words, `None` when no stored word can match.
async fn prepare(
    db: &Database,
    collection: &str,
    spec: &Spec,
    words: &[String],
) -> Result<(Vec<QueryWord>, Option<(Document, Vec<String>)>), ApiError> {
    if words.is_empty() {
        return Ok((Vec::new(), Some((Document::new(), Vec::new()))));
    }
    let synonyms = spec.synonym_map();
    let words_now = vocabulary(db, collection, spec).await?;
    let (stored, branch) = (&words_now.0, &words_now.1);
    let query_words: Vec<QueryWord> = words
        .iter()
        .map(|word| {
            let cut = (spec.branch_fields.is_some() && !stored.contains(word))
                .then(|| {
                    VERB_PREFIXES
                        .iter()
                        .filter_map(|p| word.strip_prefix(p))
                        .find(|rest| !rest.is_empty() && branch.contains(*rest))
                        .map(str::to_owned)
                })
                .flatten();
            QueryWord { word: word.clone(), synonyms: synonyms.get(word).cloned(), cut }
        })
        .collect();
    let narrow = word_filter(spec, &query_words, stored);
    Ok((query_words, narrow))
}

/// Against a real MongoDB, only when `SEARCH_TEST_MONGO_URL` names one; otherwise each test passes empty.
#[cfg(test)]
mod live {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use futures::TryStreamExt;
    use mongodb::bson::{Bson, Document, doc};
    use mongodb::event::EventHandler;
    use mongodb::event::command::CommandEvent;
    use mongodb::options::ClientOptions;
    use serde_json::{Map, Value, json};

    use super::reference::search as reference;
    use super::{SortKey, Spec, ensure_indexes, run};

    /// Rows inserted straight into the store, then the boot's indexes and vocabulary, as a restart would.
    async fn seeded(db: &mongodb::Database, collection: &str, spec: &Spec) {
        ensure_indexes(db, collection, spec).await.unwrap();
        super::reconcile_words(db, collection, spec).await.unwrap();
    }
    use crate::projection::document;

    static SPEC: Spec = Spec {
        fields: &[("title", 2.0), ("tags", 1.0)],
        prefix: Some(3),
        typos: Some((5, 9)),
        second_spelling: true,
        synonyms: &[("roman", &["novel"])],
        stemming: true,
        branch_fields: None,
        geo: None,
    };
    const FILLER: [&str; 10] = ["Haus", "Garten", "Meer", "Stadt", "Wald", "Fluss", "Berg", "Nacht", "Sommer", "Winter"];

    /// What a client's finds, getMores and aggregates hand back: documents and their BSON bytes.
    #[derive(Clone, Default)]
    struct Fetched {
        docs: Arc<AtomicUsize>,
        bytes: Arc<AtomicUsize>,
    }

    impl Fetched {
        fn reset(&self) {
            self.docs.store(0, Ordering::SeqCst);
            self.bytes.store(0, Ordering::SeqCst);
        }
    }

    async fn counted() -> Option<(mongodb::Database, Arc<AtomicUsize>, Fetched)> {
        let url = std::env::var("SEARCH_TEST_MONGO_URL").ok()?;
        let fetched = Fetched::default();
        let mut options = ClientOptions::parse(url).await.expect("the test MongoDB is reachable");
        let counter = fetched.clone();
        options.command_event_handler = Some(EventHandler::callback(move |event: CommandEvent| {
            if let CommandEvent::Succeeded(done) = event
                && let Ok(cursor) = done.reply.get_document("cursor")
                && let Ok(batch) = cursor.get_array("firstBatch").or_else(|_| cursor.get_array("nextBatch"))
            {
                counter.docs.fetch_add(batch.len(), Ordering::SeqCst);
                let bytes: usize = batch.iter().filter_map(|b| b.as_document()).map(|d| mongodb::bson::to_vec(d).map_or(0, |v| v.len())).sum();
                counter.bytes.fetch_add(bytes, Ordering::SeqCst);
            }
        }));
        let db = mongodb::Client::with_options(options).unwrap().database(&format!("search_test_{}", uuid::Uuid::new_v4().simple()));
        Some((db, fetched.docs.clone(), fetched))
    }

    async fn corpus(db: &mongodb::Database) {
        let mut docs = Vec::new();
        for i in 0..5000 {
            let title = match i {
                1234 => "Die Zauberflöte im Moor".to_owned(),
                4321 => "Zauberflöten für Kinder".to_owned(),
                _ => format!("{} {} Nummer {i}", FILLER[i % 10], FILLER[(i * 7) % 10]),
            };
            let row = json!({ "id": format!("c-{i:04}"), "title": title, "tags": ["roman"], "branch": format!("B{}", i % 3) });
            let (words, second) = SPEC.index(&row);
            let mut doc = document(row);
            doc.insert("_id", format!("c-{i:04}"));
            doc.insert("_words", document(words));
            doc.insert("_second", document(second));
            docs.push(doc);
        }
        db.collection::<Document>("rm_books").insert_many(docs).await.unwrap();
        seeded(db, "rm_books", &SPEC).await;
    }

    #[tokio::test]
    async fn a_search_fetches_only_its_candidates_and_answers_like_a_full_scan() {
        let Some((db, fetched, _)) = counted().await else { return };
        corpus(&db).await;
        for q in ["Zauberflöte", "zauberflote", "zauberf", "Zauberflöhte", "zauberflöte moor", "quantenphysik"] {
            for branches in [None, Some(json!(["B1"])), Some(json!(["B0", "B2"]))] {
                let mut params: Map<String, Value> = Map::new();
                params.insert("q".into(), json!(q));
                let filters: Vec<crate::query_runtime::Filter> = match &branches {
                    Some(list) => vec![(&["branch"][..], json!({ "branch": { "$in": list } }))],
                    None => Vec::new(),
                };
                let sort = [SortKey::Relevance];
                let full = reference(&db, "q", "rm_books", "id", &SPEC, &params, &filters, &["branch"], &sort, true).await.unwrap();
                fetched.store(0, Ordering::SeqCst);
                let narrow = run(&db, "q", "rm_books", "id", &SPEC, &params, &filters, &["branch"], &sort).await.unwrap();
                // A search that loads the read model with only the constraint filters fetches thousands here.
                let count = fetched.load(Ordering::SeqCst);
                assert!(count <= 8, "{q} {branches:?}: fetched {count} of 5000 documents");
                assert_eq!(narrow, full, "{q} {branches:?}");
            }
        }
        let hits = run(&db, "q", "rm_books", "id", &SPEC, &[("q".to_owned(), json!("zauberflöte"))].into_iter().collect(), &[], &[], &[SortKey::Relevance]).await.unwrap();
        assert_eq!(hits["total"], json!(2));
        db.drop().await.unwrap();
    }

    static PLACES: Spec = Spec {
        fields: &[("name", 3.0), ("branchTitles", 1.5), ("city", 1.0)],
        prefix: Some(3),
        typos: Some((5, 9)),
        second_spelling: true,
        synonyms: &[],
        stemming: false,
        branch_fields: None,
        geo: Some(("lat", "lng")),
    };
    static TUNED: Spec = Spec {
        fields: &[("name", 3.0), ("branchTitles", 1.5), ("city", 1.0)],
        prefix: Some(4),
        typos: Some((4, 8)),
        second_spelling: false,
        synonyms: &[("zerspanung", &["fraesen", "drehen"])],
        stemming: true,
        branch_fields: Some(&["branchTitles"]),
        geo: None,
    };
    const NAMES: [&str; 16] = [
        "Müller Fräsen", "Mueller Fräsen", "Muller Fräsen", "baco Metall", "Baco Metall", "10 Achsen", "2 Achsen",
        "007 Werkzeug", "Öhler Stahl", "Gießerei Siegal", "GIESSEREI Siegal", "Café Drehen", "Müller Fräsen", "++", "", "Zerspanung Nord",
    ];

    /// Rows that tie on name, score and distance, lack fields, repeat facet values and hold no words.
    async fn tricky(db: &mongodb::Database, collection: &str, spec: &Spec) {
        let mut docs = Vec::new();
        for i in 0..240usize {
            let mut row = json!({
                "id": format!("t-{:03}", (i * 37) % 240),
                "name": (NAMES[i % NAMES.len()]),
                "branchTitles": ([json!(["Fräsen", "Drehen"]), json!(["Gießerei"]), json!(["Werkzeugbau", "Werkzeugbau"]), json!([])][i % 4].clone()),
                "city": (["Siegal", "Lüdenbracht", "Olda", "Bad Berlinger"][i % 3]),
                "district": (["SJ", "ML", "OQ"][i % 3]),
                "branchCodes": ([json!(["25.62", "25.62", "24.51"]), json!(["24.51"]), json!([]), json!("28.41")][i % 4].clone()),
                "listedOn": format!("2026-0{}-1{}", 1 + i % 9, i % 7),
                "lat": 50.8 + (i % 5) as f64 * 0.1,
                "lng": -12.1 + (i % 4) as f64 * 0.1,
            });
            match i % 29 {
                0 => {
                    row.as_object_mut().unwrap().remove("name");
                }
                1 => {
                    row.as_object_mut().unwrap().remove("lat");
                }
                2 => {
                    row.as_object_mut().unwrap().remove("district");
                }
                3 => row["name"] = Value::Null,
                _ => {}
            }
            let (words, second) = spec.index(&row);
            let id = row["id"].clone();
            let mut doc = document(row);
            doc.insert("_id", id.as_str().unwrap());
            doc.insert("_words", document(words));
            doc.insert("_second", document(second));
            docs.push(doc);
        }
        db.collection::<Document>(collection).insert_many(docs).await.unwrap();
        seeded(db, collection, spec).await;
    }

    fn sorts() -> Vec<Vec<SortKey>> {
        let name = || SortKey::Field { name: "name", descending: false, text: true };
        vec![
            vec![SortKey::Relevance, name()],
            vec![name()],
            vec![SortKey::Field { name: "name", descending: true, text: true }],
            vec![SortKey::Field { name: "listedOn", descending: true, text: false }],
            vec![SortKey::Distance],
            Vec::new(),
        ]
    }

    #[tokio::test]
    async fn a_search_answers_exactly_like_the_old_full_row_path_on_tricky_rows() {
        let Some((db, _, _)) = counted().await else { return };
        tricky(&db, "rm_places", &PLACES).await;
        tricky(&db, "rm_tuned", &TUNED).await;
        let queries = [
            None, Some("müller"), Some("muller"), Some("mueller fräsen"), Some("fräs"), Some("Fraesn"), Some("gieserei siegal"),
            Some("achsen"), Some("007"), Some("7"), Some("baco"), Some("café"), Some("cafe"), Some("lüdenbracht"), Some("xylophon"),
            Some("++"), Some("werkzeug"), Some("zerspanung"), Some("gefräsen"), Some("verdrehen"), Some("werkzeugbaus"),
        ];
        let mut compared = 0;
        for (collection, spec) in [("rm_places", &PLACES), ("rm_tuned", &TUNED)] {
            for q in queries {
                for sort in sorts() {
                    for near in [None, Some("50.95,-11.95")] {
                        for (page, size) in [(1, 50), (3, 7)] {
                            for filters in [None, Some(json!(["SJ", "ML"]))] {
                                let mut params: Map<String, Value> = Map::new();
                                if let Some(q) = q {
                                    params.insert("q".into(), json!(q));
                                }
                                if let Some(near) = near {
                                    params.insert("near".into(), json!(near));
                                }
                                params.insert("page".into(), json!(page));
                                params.insert("pageSize".into(), json!(size));
                                let mut list: Vec<crate::query_runtime::Filter> = Vec::new();
                                if let Some(districts) = &filters {
                                    list.push((&["district"][..], json!({ "district": { "$in": districts } })));
                                }
                                list.push((&["branchCodes"][..], json!({ "branchCodes": { "$ne": "99.99" } })));
                                let facets = ["district", "branchCodes"];
                                let old = reference(&db, "q", collection, "id", spec, &params, &list, &facets, &sort, false).await;
                                let new = run(&db, "q", collection, "id", spec, &params, &list, &facets, &sort).await;
                                match (old, new) {
                                    (Ok(old), Ok(new)) => assert_eq!(
                                        serde_json::to_string(&new).unwrap(),
                                        serde_json::to_string(&old).unwrap(),
                                        "{collection} {q:?} {near:?} page {page}/{size} {filters:?}"
                                    ),
                                    (Err(_), Err(_)) => {}
                                    (old, new) => panic!("{collection} {q:?} {near:?}: old {:?} new {:?}", old.is_ok(), new.is_ok()),
                                }
                                compared += 1;
                            }
                        }
                    }
                }
            }
        }
        assert_eq!(compared, 2016);
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn a_browse_or_a_nearest_search_reads_the_page_whole_and_the_rest_slim() {
        let Some((db, _, fetched)) = counted().await else { return };
        let description = "Lohnfertigung von Präzisionsteilen aus Stahl, Aluminium und Kunststoff für den Maschinenbau. ".repeat(6);
        let mut docs = Vec::new();
        for i in 0..3000 {
            let row = json!({
                "id": format!("p-{i:04}"), "name": format!("{} {} {i}", FILLER[i % 10], FILLER[(i * 3) % 10]),
                "branchTitles": ["Fräsen"], "city": "Siegal", "district": (["SJ", "ML", "OQ"][i % 3]), "branchCodes": ["25.62"],
                "description": description, "lat": 50.0 + (i % 100) as f64 * 0.01, "lng": -12.0 + (i % 70) as f64 * 0.01,
            });
            let (words, second) = PLACES.index(&row);
            let mut doc = document(row);
            doc.insert("_id", format!("p-{i:04}"));
            doc.insert("_words", document(words));
            doc.insert("_second", document(second));
            docs.push(doc);
        }
        db.collection::<Document>("rm_wide").insert_many(docs).await.unwrap();
        let whole: usize = db
            .collection::<Document>("rm_wide")
            .find(Document::new())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(|d| mongodb::bson::to_vec(d).unwrap().len())
            .sum();
        let browse: Vec<crate::query_runtime::Filter> = vec![(&["district"][..], json!({ "district": { "$in": ["SJ"] } }))];
        let cases: [(&str, Value, &[crate::query_runtime::Filter], Vec<SortKey>); 2] = [
            ("browse by name", json!({ "page": 2, "pageSize": 15 }), &browse, vec![SortKey::Field { name: "name", descending: false, text: true }]),
            ("nearest", json!({ "near": "50.3,-11.8", "pageSize": 15 }), &[], vec![SortKey::Distance]),
        ];
        for (name, params, filters, sort) in cases {
            let params: Map<String, Value> = params.as_object().unwrap().clone();
            let old = reference(&db, "q", "rm_wide", "id", &PLACES, &params, filters, &["district"], &sort, false).await.unwrap();
            fetched.reset();
            let new = run(&db, "q", "rm_wide", "id", &PLACES, &params, filters, &["district"], &sort).await.unwrap();
            let bytes = fetched.bytes.load(Ordering::SeqCst);
            // The full-row path fetched the whole matching rows, and all of them again for the district facet.
            assert!(bytes * 10 < whole, "{name}: fetched {bytes} bytes of a {whole}-byte read model");
            assert_eq!(serde_json::to_string(&new).unwrap(), serde_json::to_string(&old).unwrap(), "{name}");
            assert_eq!(new["items"].as_array().unwrap().len(), 15);
        }
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn a_row_removed_between_scoring_and_the_page_read_leaves_the_page() {
        let Ok(url) = std::env::var("SEARCH_TEST_MONGO_URL") else { return };
        let name = format!("search_test_{}", uuid::Uuid::new_v4().simple());
        let armed = Arc::new(AtomicBool::new(false));
        let mut options = ClientOptions::parse(&url).await.expect("the test MongoDB is reachable");
        let (trigger, other, database) = (armed.clone(), url.clone(), name.clone());
        options.command_event_handler = Some(EventHandler::callback(move |event: CommandEvent| {
            // Once armed, the first find to answer is the candidate read; the row goes before the page read starts.
            if let CommandEvent::Succeeded(done) = event
                && done.command_name == "find"
                && done.reply.get_document("cursor").ok().and_then(|c| c.get_str("ns").ok()).is_some_and(|ns| ns.ends_with(".rm_books"))
                && trigger.swap(false, Ordering::SeqCst)
            {
                let (other, database) = (other.clone(), database.clone());
                let remove = async move {
                    let db = mongodb::Client::with_uri_str(other).await.unwrap().database(&database);
                    db.collection::<Document>("rm_books").delete_one(mongodb::bson::doc! { "_id": "c-2" }).await.unwrap();
                };
                std::thread::spawn(move || tokio::runtime::Runtime::new().unwrap().block_on(remove)).join().unwrap();
            }
        }));
        let db = mongodb::Client::with_options(options).unwrap().database(&name);
        let mut docs = Vec::new();
        for i in 1..=5 {
            let row = json!({ "id": format!("c-{i}"), "title": format!("Haus Nummer {i}"), "tags": ["roman"], "branch": "B1", "blurb": "kept out of the candidates" });
            let (words, second) = SPEC.index(&row);
            let mut doc = document(row);
            doc.insert("_id", format!("c-{i}"));
            doc.insert("_words", document(words));
            doc.insert("_second", document(second));
            docs.push(doc);
        }
        db.collection::<Document>("rm_books").insert_many(docs).await.unwrap();
        seeded(&db, "rm_books", &SPEC).await;
        let params: Map<String, Value> = [("q".to_owned(), json!("haus"))].into_iter().collect();
        armed.store(true, Ordering::SeqCst);
        let answer = run(&db, "q", "rm_books", "id", &SPEC, &params, &[], &["branch"], &[SortKey::Relevance]).await.unwrap();
        assert!(!armed.load(Ordering::SeqCst), "the candidate read never ran");
        let items = answer["items"].as_array().unwrap();
        let ids: Vec<&str> = items.iter().map(|row| row["id"].as_str().unwrap()).collect();
        // The removed row once stayed on the page with only the fields its candidate carried.
        assert_eq!(ids, ["c-1", "c-3", "c-4", "c-5"]);
        assert!(items.iter().all(|row| row["blurb"] == "kept out of the candidates" && row["title"].is_string()), "{items:?}");
        assert_eq!(answer["hits"].as_array().unwrap().len(), items.len(), "hits must line up with items");
        // The counts are the ones the scoring saw.
        assert_eq!((&answer["total"], &answer["facets"]["branch"]), (&json!(5), &json!([{ "value": "B1", "count": 5 }])));
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn a_row_that_stops_matching_between_scoring_and_the_page_read_leaves_the_page() {
        let Ok(url) = std::env::var("SEARCH_TEST_MONGO_URL") else { return };
        let name = format!("search_test_{}", uuid::Uuid::new_v4().simple());
        let armed = Arc::new(AtomicBool::new(false));
        let mut options = ClientOptions::parse(&url).await.expect("the test MongoDB is reachable");
        let (trigger, other, database) = (armed.clone(), url.clone(), name.clone());
        options.command_event_handler = Some(EventHandler::callback(move |event: CommandEvent| {
            // Once armed, the first find to answer is the candidate read; the rows change before the page read starts.
            if let CommandEvent::Succeeded(done) = event
                && done.command_name == "find"
                && done.reply.get_document("cursor").ok().and_then(|c| c.get_str("ns").ok()).is_some_and(|ns| ns.ends_with(".rm_books"))
                && trigger.swap(false, Ordering::SeqCst)
            {
                let (other, database) = (other.clone(), database.clone());
                let change = async move {
                    let books = mongodb::Client::with_uri_str(other).await.unwrap().database(&database).collection::<Document>("rm_books");
                    // c-2 leaves the filter; c-3 is renamed as its projector would write it, and loses the word.
                    books.update_one(mongodb::bson::doc! { "_id": "c-2" }, mongodb::bson::doc! { "$set": { "branch": "B2" } }).await.unwrap();
                    let (words, second) = SPEC.index(&json!({ "title": "Garten Nummer 3", "tags": ["roman"] }));
                    let renamed = mongodb::bson::doc! { "title": "Garten Nummer 3", "_words": document(words), "_second": document(second) };
                    books.update_one(mongodb::bson::doc! { "_id": "c-3" }, mongodb::bson::doc! { "$set": renamed }).await.unwrap();
                };
                std::thread::spawn(move || tokio::runtime::Runtime::new().unwrap().block_on(change)).join().unwrap();
            }
        }));
        let db = mongodb::Client::with_options(options).unwrap().database(&name);
        let mut docs = Vec::new();
        for i in 1..=5 {
            let row = json!({ "id": format!("c-{i}"), "title": format!("Haus Nummer {i}"), "tags": ["roman"], "branch": "B1" });
            let (words, second) = SPEC.index(&row);
            let mut doc = document(row);
            doc.insert("_id", format!("c-{i}"));
            doc.insert("_words", document(words));
            doc.insert("_second", document(second));
            docs.push(doc);
        }
        db.collection::<Document>("rm_books").insert_many(docs).await.unwrap();
        seeded(&db, "rm_books", &SPEC).await;
        let params: Map<String, Value> = [("q".to_owned(), json!("haus"))].into_iter().collect();
        let only_b1: Vec<crate::query_runtime::Filter> = vec![(&["branch"][..], json!({ "branch": { "$in": ["B1"] } }))];
        armed.store(true, Ordering::SeqCst);
        let answer = run(&db, "q", "rm_books", "id", &SPEC, &params, &only_b1, &["tags"], &[SortKey::Relevance]).await.unwrap();
        assert!(!armed.load(Ordering::SeqCst), "the candidate read never ran");
        let items = answer["items"].as_array().unwrap();
        let ids: Vec<&str> = items.iter().map(|row| row["id"].as_str().unwrap()).collect();
        // The page once showed c-2 from branch B2 under the B1 filter, and c-3 without the word that was asked for.
        assert_eq!(ids, ["c-1", "c-4", "c-5"], "{items:?}");
        assert!(items.iter().all(|row| row["branch"] == "B1" && row["title"].as_str().unwrap().starts_with("Haus")));
        assert!(items.iter().all(|row| row.as_object().unwrap().keys().all(|k| !k.starts_with('_'))), "hidden fields leaked: {items:?}");
        assert_eq!(answer["hits"].as_array().unwrap().len(), items.len(), "hits must line up with items");
        // The counts are the ones the scoring saw.
        assert_eq!((&answer["total"], &answer["facets"]["tags"]), (&json!(5), &json!([{ "value": "roman", "count": 5 }])));
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn a_facet_counts_only_strings_whether_the_store_or_the_app_counts() {
        let Ok(url) = std::env::var("SEARCH_TEST_MONGO_URL") else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("search_test_{}", uuid::Uuid::new_v4().simple()));
        let kinds = [json!("a"), json!("a"), json!(7), json!(true), Value::Null, json!(["a", "b", "b", 3, null, ["a"]]), json!({ "a": 1 }), json!([])];
        let mut docs = Vec::new();
        for (i, kind) in kinds.into_iter().enumerate() {
            let row = json!({ "id": format!("k-{i}"), "title": "Haus", "tags": ["roman"], "kind": kind });
            let (words, second) = SPEC.index(&row);
            let mut doc = document(row);
            doc.insert("_id", format!("k-{i}"));
            doc.insert("_words", document(words));
            doc.insert("_second", document(second));
            docs.push(doc);
        }
        // One row without the field at all.
        docs.push(mongodb::bson::doc! { "_id": "k-none", "id": "k-none", "title": "Haus" });
        db.collection::<Document>("rm_books").insert_many(docs).await.unwrap();
        seeded(&db, "rm_books", &SPEC).await;
        // A filter on the facet's own field leaves that facet's count to the store when no word is asked for.
        let on_kind: Vec<crate::query_runtime::Filter> = vec![(&["kind"][..], json!({ "kind": { "$in": ["a"] } }))];
        let asked = |q: Option<&str>| -> Map<String, Value> { q.map(|q| ("q".to_owned(), json!(q))).into_iter().collect() };
        let strings_only = json!([{ "value": "a", "count": 3 }, { "value": "b", "count": 1 }]);
        for (label, params, filters) in [("the store counts", asked(None), &on_kind[..]), ("the app counts all rows", asked(None), &[][..]), ("the app counts the hits", asked(Some("haus")), &on_kind[..])] {
            let answer = run(&db, "q", "rm_books", "id", &SPEC, &params, filters, &["kind"], &[]).await.unwrap();
            // A number, a boolean, null, an object or a nested list is no facet value on either path.
            assert_eq!(answer["facets"]["kind"], strings_only, "{label}");
        }
        db.drop().await.unwrap();
    }

    #[test]
    fn the_length_check_before_the_typo_distance_changes_no_match() {
        let stored: Vec<String> = ["werkzeug", "werkzeugbau", "werk", "wekrzeug", "fräsen", "giesserei", "gieserei", "a", "zerspanungstechnik"]
            .iter()
            .map(|w| (*w).to_owned())
            .collect();
        for spec in [&PLACES, &TUNED] {
            for word in ["werkzeug", "werkzueg", "werkzeu", "werkzeugbaus", "giesserai", "giesereien", "wkzg", "fraesen", "zerspanungstechni"] {
                let length = word.chars().count();
                let allowed = match spec.typos {
                    Some((_, two)) if length >= two => 2,
                    Some((one, _)) if length >= one => 1,
                    _ => 0,
                };
                for s in &stored {
                    let plain = if s == word {
                        1.0
                    } else if spec.prefix.is_some_and(|p| length >= p) && s.starts_with(word) {
                        0.5
                    } else if allowed > 0 && crate::text_runtime::osa_distance(word, s, allowed) <= allowed {
                        0.25
                    } else {
                        0.0
                    };
                    assert_eq!(spec.best(word, std::slice::from_ref(s), None), plain, "{word} {s}");
                }
            }
        }
    }

    macro_rules! WRITE_ROW {
        ($rows:expr, $id:expr, $title:expr, $position:expr) => {{
            let mut row = document(json!({ "id": $id, "title": $title, "tags": [] }));
            row.insert("_id", $id);
            let before = super::hidden_of(&$rows, Bson::from($id)).await.unwrap();
            crate::rows::upsert(&$rows, Bson::from($id), row, $position).await.unwrap();
            super::reindex_words(&$rows, Bson::from($id), &[], &SPEC, before).await.unwrap();
        }};
    }
    macro_rules! DELETE_ROW {
        ($rows:expr, $id:expr, $position:expr) => {{
            super::delete_words(&$rows, Bson::from($id), $position, &SPEC).await.unwrap();
        }};
    }
    macro_rules! RECONCILE {
        ($db:expr, $rows:expr) => {{
            let _ = &$rows;
            super::reconcile_words(&$db, "rm_books", &SPEC).await.unwrap();
        }};
    }

    /// The stored words are read once per vocabulary version: a second search reads none, a write
    /// that changes a row's words moves the version and the next search sees the new word.
    #[tokio::test]
    async fn the_vocabulary_reads_once_per_version() {
        let Ok(url) = std::env::var("SEARCH_TEST_MONGO_URL") else { return };
        let distincts = Arc::new(AtomicUsize::new(0));
        let mut options = ClientOptions::parse(&url).await.expect("the test MongoDB is reachable");
        let counter = distincts.clone();
        options.command_event_handler = Some(EventHandler::callback(move |event: CommandEvent| {
            // The word documents, not the version document: a find on `_id` with `$type`.
            if let CommandEvent::Started(started) = event
                && started.command_name == "find"
                && started.command.get_str("find") == Ok("rm_books_vocabulary")
                && started.command.get_document("filter").is_ok_and(|f| f.get_document("_id").is_ok())
            {
                counter.fetch_add(1, Ordering::SeqCst);
            }
        }));
        let db = mongodb::Client::with_options(options).unwrap().database(&format!("search_test_{}", uuid::Uuid::new_v4().simple()));
        let rows = db.collection::<Document>("rm_books");
        let put = |id: &str, title: &str| {
            let mut doc = document(json!({ "id": id, "title": title, "tags": [] }));
            doc.insert("_id", id);
            doc
        };
        rows.insert_one(put("b-1", "Haus am See")).await.unwrap();
        super::reindex_words(&rows, Bson::from("b-1"), &[], &SPEC, None).await.unwrap();
        seeded(&db, "rm_books", &SPEC).await;
        // The boot's own read of the word documents is not a search's.
        distincts.store(0, Ordering::SeqCst);
        let ask = |q: &str| [("q".to_owned(), json!(q))].into_iter().collect::<Map<String, Value>>();
        let paths = 1;
        run(&db, "q", "rm_books", "id", &SPEC, &ask("haus"), &[], &[], &[SortKey::Relevance]).await.unwrap();
        run(&db, "q", "rm_books", "id", &SPEC, &ask("haus"), &[], &[], &[SortKey::Relevance]).await.unwrap();
        assert_eq!(distincts.load(Ordering::SeqCst), paths, "the second search reads no word list");
        rows.insert_one(put("b-2", "Garten")).await.unwrap();
        super::reindex_words(&rows, Bson::from("b-2"), &[], &SPEC, None).await.unwrap();
        let found = run(&db, "q", "rm_books", "id", &SPEC, &ask("garten"), &[], &[], &[SortKey::Relevance]).await.unwrap();
        assert_eq!(found["total"], json!(1), "a new word is seen after the version moved");
        assert_eq!(distincts.load(Ordering::SeqCst), 2 * paths);
        super::reindex_words(&rows, Bson::from("b-2"), &[], &SPEC, None).await.unwrap();
        run(&db, "q", "rm_books", "id", &SPEC, &ask("garten"), &[], &[], &[SortKey::Relevance]).await.unwrap();
        assert_eq!(distincts.load(Ordering::SeqCst), 2 * paths, "a write that keeps the words keeps the version");
        db.drop().await.unwrap();
    }

    /// The vocabulary is the words the rows hold now, one document per word in `<collection>_vocabulary`:
    /// a row adds its words, a word leaves once no row holds it, and the start settles any drift.
    #[tokio::test]
    async fn the_vocabulary_is_the_words_the_rows_hold() {
        let Ok(url) = std::env::var("SEARCH_TEST_MONGO_URL") else { return };
        let options = ClientOptions::parse(&url).await.expect("the test MongoDB is reachable");
        let db = mongodb::Client::with_options(options).unwrap().database(&format!("search_test_{}", uuid::Uuid::new_v4().simple()));
        let rows = db.collection::<Document>("rm_books");
        let vocabulary = db.collection::<Document>("rm_books_vocabulary");
        let words = || async {
            let found: Vec<Document> = vocabulary.find(doc! { "_id": { "$type": "string" } }).await.unwrap().try_collect().await.unwrap();
            found.iter().filter_map(|d| d.get_str("_id").ok().map(str::to_owned)).collect::<BTreeSet<String>>()
        };
        // The index stems its words (wintergarten is stored as wintergart).
        let set = |list: &[&str]| list.iter().map(|w| (*w).to_owned()).collect::<BTreeSet<String>>();
        WRITE_ROW!(rows, "b-1", "Haus am See", 1);
        WRITE_ROW!(rows, "b-2", "Haus im Wintergarten", 2);
        assert_eq!(words().await, set(&["am", "haus", "im", "see", "wintergart"]));
        WRITE_ROW!(rows, "b-1", "Boot am Meer", 3);
        assert_eq!(words().await, set(&["am", "boot", "haus", "im", "meer", "wintergart"]), "see left with the last row that held it");
        DELETE_ROW!(rows, "b-2", 4);
        assert_eq!(words().await, set(&["am", "boot", "meer"]), "a deleted row takes the words no other row holds");
        vocabulary.insert_one(doc! { "_id": "stale" }).await.unwrap();
        vocabulary.delete_one(doc! { "_id": "boot" }).await.unwrap();
        RECONCILE!(db, rows);
        assert_eq!(words().await, set(&["am", "boot", "meer"]), "the start makes the vocabulary equal to the rows");
        db.drop().await.unwrap();
    }

    /// The independent reads of one request run at once: the page read beside the facet counts,
    /// the word lists beside each other.
    #[tokio::test]
    async fn one_request_reads_its_independent_halves_at_once() {
        let Ok(url) = std::env::var("SEARCH_TEST_MONGO_URL") else { return };
        let (open, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let mut options = ClientOptions::parse(&url).await.expect("the test MongoDB is reachable");
        let (counter, peak) = (open.clone(), most.clone());
        options.command_event_handler = Some(EventHandler::callback(move |event: CommandEvent| match event {
            CommandEvent::Started(_) => {
                let now = counter.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(now, Ordering::SeqCst);
            }
            _ => {
                counter.fetch_sub(1, Ordering::SeqCst);
            }
        }));
        let db = mongodb::Client::with_options(options).unwrap().database(&format!("search_test_{}", uuid::Uuid::new_v4().simple()));
        let rows = db.collection::<Document>("rm_books");
        for (i, filler) in FILLER.iter().enumerate().take(7).skip(1) {
            let mut doc = document(json!({ "id": format!("b-{i}"), "title": format!("Haus {filler}"), "tags": ["roman"], "branch": format!("B{}", i % 2), "kind": format!("K{}", i % 3) }));
            doc.insert("_id", format!("b-{i}"));
            rows.insert_one(doc).await.unwrap();
            super::reindex_words(&rows, Bson::from(format!("b-{i}")), &[], &SPEC, None).await.unwrap();
        }
        seeded(&db, "rm_books", &SPEC).await;
        let params: Map<String, Value> = [("q".to_owned(), json!("haus")), ("pageSize".to_owned(), json!(2))].into_iter().collect();
        let filters: [crate::query_runtime::Filter; 1] = [(&["branch"], json!({ "branch": "B1" }))];
        most.store(0, Ordering::SeqCst);
        let answer = run(&db, "q", "rm_books", "id", &SPEC, &params, &filters, &["branch", "kind"], &[SortKey::Relevance]).await.unwrap();
        assert_eq!(answer["items"].as_array().unwrap().len(), 2);
        assert!(most.load(Ordering::SeqCst) >= 2, "the reads of one request ran one after another");
        db.drop().await.unwrap();
    }
}

/// The search as it was before it read slim candidates: whole rows, a sort copy per comparison;
/// with `every_row` it scores the whole read model instead of the rows the word filter admits.
#[cfg(test)]
mod reference {
    use std::collections::{BTreeMap, BTreeSet};

    use futures::TryStreamExt;
    use mongodb::Database;
    use mongodb::bson::{Document, doc};
    use mongodb::options::FindOptions;
    use serde_json::{Map, Value, json};

    use super::{Indexed, SortKey, Spec, both, compare_field, distance_m, hit, indexed, point, prepare};
    use crate::error::ApiError;
    use crate::query_runtime::{Filter, combined};

    struct Scored {
        row: Value,
        key: String,
        score: f64,
        matched: Vec<bool>,
        distance: Option<i64>,
    }

    fn order(a: &Scored, b: &Scored, sort: &[SortKey]) -> std::cmp::Ordering {
        for key in sort {
            let ordering = match key {
                SortKey::Relevance => b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal),
                SortKey::Distance => a.distance.cmp(&b.distance),
                SortKey::Field { name, descending, text } => {
                    let o = compare_field(&a.row[*name], &b.row[*name], *text);
                    if *descending { o.reverse() } else { o }
                }
            };
            if ordering != std::cmp::Ordering::Equal {
                return ordering;
            }
        }
        a.key.as_bytes().cmp(b.key.as_bytes())
    }

    async fn rows(db: &Database, collection: &str, filter: Document, spec: &Spec) -> Result<Vec<Indexed>, ApiError> {
        let options = FindOptions::builder().sort(doc! { "_id": 1 }).build();
        let found: Vec<Document> =
            db.collection::<Document>(collection).find(filter).with_options(options).await?.try_collect().await?;
        Ok(found.into_iter().map(|d| indexed(spec, d)).collect())
    }

    #[allow(clippy::too_many_arguments, reason = "the arguments of run plus the switch")]
    pub(super) async fn search(
        db: &Database,
        query: &str,
        collection: &str,
        key: &str,
        spec: &Spec,
        params: &Map<String, Value>,
        filters: &[Filter],
        facets: &[&str],
        sort: &[SortKey],
        every_row: bool,
    ) -> Result<Value, ApiError> {
        let near = match params.get("near").and_then(Value::as_str) {
            Some(text) => Some(point(query, text)?),
            None => None,
        };
        if near.is_none() && sort.iter().any(|k| matches!(k, SortKey::Distance)) {
            return Err(ApiError::bad_parameter(query, "near", "sort by distance needs near", "INVALID_PARAMETER"));
        }
        let q = params.get("q").and_then(Value::as_str).filter(|q| !q.trim().is_empty());
        let words = q.map(|q| spec.query_words(q));
        let mut empty_facets = Map::new();
        for facet in facets {
            empty_facets.insert((*facet).to_owned(), json!([]));
        }
        if words.as_ref().is_some_and(Vec::is_empty) {
            let mut out = json!({ "items": [], "total": 0 });
            if !facets.is_empty() {
                out["facets"] = Value::Object(empty_facets);
            }
            return Ok(out);
        }
        let words = words.unwrap_or_default();
        let (query_words, words_filter) = prepare(db, collection, spec, &words).await?;
        let narrow = if every_row { Some(Document::new()) } else { words_filter.map(|(filter, _)| filter) };
        let filter = combined(filters, None);
        let candidates = match &narrow {
            Some(narrow) => rows(db, collection, both(narrow, filter.clone()), spec).await?,
            None => Vec::new(),
        };
        let mut scored: Vec<Scored> = candidates
            .iter()
            .filter_map(|row| {
                let hit = hit(spec, row, &query_words)?;
                let distance = near.zip(spec.geo).map(|(point, (lat, lng))| {
                    distance_m(point, (row.row[lat].as_f64().unwrap_or(0.0), row.row[lng].as_f64().unwrap_or(0.0)))
                });
                let key_text = match &row.row[key] {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                Some(Scored { key: key_text, score: hit.score, matched: hit.matched, distance, row: row.row.clone() })
            })
            .collect();
        scored.sort_by(|a, b| order(a, b, sort));
        let total = scored.len();
        let page = params.get("page").and_then(Value::as_u64).unwrap_or(1).max(1) as usize;
        let size = params.get("pageSize").and_then(Value::as_u64).unwrap_or(50) as usize;
        let slice: Vec<&Scored> = scored.iter().skip((page - 1).saturating_mul(size)).take(size).collect();
        let mut out = json!({ "items": slice.iter().map(|s| s.row.clone()).collect::<Vec<_>>(), "total": total });
        if !facets.is_empty() {
            let mut counts = Map::new();
            for facet in facets {
                let own = combined(filters, Some(facet));
                let fetched;
                let facet_rows = match &narrow {
                    Some(_) if own == filter => &candidates,
                    Some(narrow) => {
                        fetched = rows(db, collection, both(narrow, own), spec).await?;
                        &fetched
                    }
                    None => &candidates,
                };
                let mut tally: BTreeMap<String, u64> = BTreeMap::new();
                for row in facet_rows.iter().filter(|r| hit(spec, r, &query_words).is_some()) {
                    let values: BTreeSet<String> = match &row.row[*facet] {
                        Value::String(s) => BTreeSet::from([s.clone()]),
                        Value::Array(items) => items.iter().filter_map(Value::as_str).map(str::to_owned).collect(),
                        _ => BTreeSet::new(),
                    };
                    for value in values {
                        *tally.entry(value).or_default() += 1;
                    }
                }
                let mut entries: Vec<(String, u64)> = tally.into_iter().collect();
                entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.as_bytes().cmp(b.0.as_bytes())));
                let list: Vec<Value> = entries.into_iter().map(|(value, count)| json!({ "value": value, "count": count })).collect();
                counts.insert((*facet).to_owned(), Value::Array(list));
            }
            out["facets"] = Value::Object(counts);
        }
        if !words.is_empty() || near.is_some() {
            let hits: Vec<Value> = slice
                .iter()
                .map(|s| {
                    let matched: Vec<&str> =
                        spec.fields.iter().zip(&s.matched).filter(|(_, m)| **m).map(|((f, _), _)| *f).collect();
                    let mut entry = json!({ "matchedIn": matched });
                    if let Some(d) = s.distance {
                        entry["distance"] = Value::from(d);
                    }
                    entry
                })
                .collect();
            out["hits"] = Value::Array(hits);
        }
        Ok(out)
    }
}
