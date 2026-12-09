//! The search index (proposal 0009): words in `q`, the relevance score, facet counts and the distance from `near`, on top
//! of the query parameters of proposal 0008. The store holds the words and narrows the rows to the candidates; matching,
//! scoring and ordering run here, so every store gives the same page.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, LazyLock, Mutex};

use futures::TryStreamExt;
use futures::future::{join_all, try_join_all};
use mongodb::bson::{Bson, Document, doc};
use mongodb::error::Result as Read;
use mongodb::{Collection, Database};
use serde_json::{Map, Value, json};

use crate::app::Answered;
use crate::error::ApiError;
use crate::projection::row_to_json;
use crate::query_runtime::{Filter, combined, paging, shown, sort_copies};
use crate::rows::{ReadModel, aggregate, bulk, call, count, number, split};
use crate::text_runtime as text;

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
/// The share of a match on a second spelling, and of one through a cut verb prefix.
const HALF: f64 = 0.5;

impl Spec {
    fn normalize(&self, word: String) -> String {
        if self.stemming { text::stem(&word) } else { word }
    }

    /// M14 `reindex`: the words of a row and their second spellings, per search field and each once.
    pub fn index(&self, row: &Document) -> (Document, Document) {
        let mut out = (Document::new(), Document::new());
        for (field, _) in self.fields {
            let texts: Vec<&str> = match row.get(*field) {
                Some(Bson::String(text)) => vec![text],
                Some(Bson::Array(items)) => items.iter().filter_map(Bson::as_str).collect(),
                _ => Vec::new(),
            };
            // A set beside each list: a text may hold tens of thousands of different words.
            let mut lists: [(Vec<String>, HashSet<String>); 2] = Default::default();
            for (word, other) in texts.into_iter().flat_map(text::words_with_second) {
                for ((list, known), word) in lists.iter_mut().zip([Some(word), other.filter(|_| self.second_spelling)]) {
                    let word = word.map(|w| self.normalize(w));
                    list.extend(word.filter(|w| known.insert(w.clone())));
                }
            }
            let [(first, _), (second, _)] = lists;
            out.0.insert(*field, first);
            out.1.insert(*field, second);
        }
        out
    }

    /// Word to the words it also matches exactly, both directions of every line.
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

    /// The match of a query word on a stored word: 1 exact, 1/2 prefix, 1/4 typo, 0 none.
    fn factor(&self, word: &str, stored: &str) -> f64 {
        if word == stored {
            return EXACT;
        }
        let length = word.chars().count();
        if self.prefix.is_some_and(|p| length >= p) && stored.starts_with(word) {
            return PREFIX;
        }
        let allowed = match self.typos {
            Some((_, two)) if length >= two => 2,
            Some((one, _)) if length >= one => 1,
            _ => return 0.0,
        };
        if text::osa_distance(word, stored, allowed) <= allowed { TYPO } else { 0.0 }
    }

    /// The words of `q`, each once; one no row holds may lose a verb prefix that leaves a word of the branch fields.
    fn query_words(&self, q: &str, stored: &BTreeSet<String>, branch: &BTreeSet<String>) -> Vec<QueryWord> {
        let synonyms = self.synonym_map();
        let mut seen = BTreeSet::new();
        let words = text::words(q).into_iter().map(|w| self.normalize(w)).filter(|w| seen.insert(w.clone()));
        words
            .map(|word| {
                let cut = || VERB_PREFIXES.iter().filter_map(|p| word.strip_prefix(p)).find(|rest| branch.contains(*rest)).map(str::to_owned);
                let cut = if self.branch_fields.is_some() && !stored.contains(&word) { cut() } else { None };
                let share = if cut.is_some() { HALF } else { 1.0 };
                let word = cut.unwrap_or(word);
                let earns = FACTORS.earned(self, &word, synonyms.get(&word), stored);
                QueryWord { share, earns }
            })
            .collect()
    }
}

/// One word of `q`: the stored words it matches with the factor of each, and its share of their points.
pub struct QueryWord {
    share: f64,
    earns: HashMap<String, f64>,
}

/// Word factors kept: a factor depends only on the settings, the query word and the stored word, and both recur.
pub const FACTOR_LIMIT: usize = 200_000;
static FACTORS: LazyLock<Factors> = LazyLock::new(|| Factors::new(FACTOR_LIMIT));

type KnownFactors = HashMap<(usize, String), HashMap<String, f64>>;

/// A memo bounded by the pairs of words it holds: cleared as a whole when full.
pub struct Factors {
    limit: usize,
    known: Mutex<(usize, KnownFactors)>,
}

impl Factors {
    pub fn new(limit: usize) -> Self {
        Self { limit, known: Mutex::default() }
    }

    #[cfg(test)]
    #[allow(dead_code, reason = "only the tests of the memo count")]
    pub fn len(&self) -> usize {
        self.known.lock().unwrap_or_else(|e| e.into_inner()).0
    }

    /// The stored words a query word matches at all, each with its factor; a synonym counts as the word itself.
    pub fn earned<'a>(&self, spec: &Spec, word: &str, synonyms: Option<&BTreeSet<String>>, stored: impl IntoIterator<Item = &'a String>) -> HashMap<String, f64> {
        let mut known = self.known.lock().unwrap_or_else(|e| e.into_inner());
        let mut earned = HashMap::new();
        for other in stored {
            let key = (std::ptr::from_ref(spec) as usize, word.to_owned());
            let factor = match known.1.get(&key).and_then(|words| words.get(other)) {
                Some(factor) => *factor,
                None => {
                    if known.0 >= self.limit {
                        *known = Default::default();
                    }
                    let factor = if synonyms.is_some_and(|s| s.contains(other)) { EXACT } else { spec.factor(word, other) };
                    known.0 += 1;
                    known.1.entry(key).or_default().insert(other.clone(), factor);
                    factor
                }
            };
            if factor > 0.0 {
                earned.insert(other.clone(), factor);
            }
        }
        earned
    }
}

struct Hit {
    score: f64,
    matched: Vec<bool>,
}

fn words_in<'a>(row: &'a Document, part: &str, field: &str) -> impl Iterator<Item = &'a str> {
    let list = row.get_document(part).ok().and_then(|fields| fields.get_array(field).ok());
    list.into_iter().flatten().filter_map(Bson::as_str)
}

/// Scores one row against the words; none when a word matches in no search field.
fn hit(spec: &Spec, row: &Document, words: &[QueryWord]) -> Option<Hit> {
    let mut score = 0.0;
    let mut matched = vec![false; spec.fields.len()];
    for word in words {
        let mut best: f64 = 0.0;
        for (i, (field, weight)) in spec.fields.iter().enumerate() {
            let earned = |part: &str| words_in(row, part, field).filter_map(|w| word.earns.get(w)).fold(0.0, |a: f64, b| a.max(*b));
            let here = earned("_words").max(earned("_second") * HALF);
            matched[i] |= here > 0.0;
            best = best.max(here * weight * word.share);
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

fn compare_field(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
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

/// A row as it was scored, with what its order needs worked out once instead of per comparison.
struct Scored {
    id: Bson,
    row: Value,
    score: f64,
    matched: Vec<bool>,
    distance: Option<i64>,
    copies: Vec<Option<String>>,
}

impl Scored {
    fn of(spec: &Spec, doc: &Document, words: &[QueryWord], near: Option<(f64, f64)>, sort: &[SortKey]) -> Option<Self> {
        let hit = hit(spec, doc, words)?;
        let row = row_to_json(doc.clone());
        let distance = near.zip(spec.geo).and_then(|(point, (lat, lng))| Some(distance_m(point, (row[lat].as_f64()?, row[lng].as_f64()?))));
        let copy = |key: &SortKey| match key {
            SortKey::Field { name, text: true, .. } => row[*name].as_str().map(text::sort_copy),
            _ => None,
        };
        let copies = sort.iter().map(copy).collect();
        Some(Self { id: doc.get("_id").cloned().unwrap_or(Bson::Null), score: hit.score, matched: hit.matched, distance, copies, row })
    }

    fn order(&self, other: &Self, sort: &[SortKey]) -> Ordering {
        for (i, key) in sort.iter().enumerate() {
            let ordering = match key {
                SortKey::Relevance => other.score.total_cmp(&self.score),
                // A row without a point comes after all that have one.
                SortKey::Distance => (self.distance.is_none(), self.distance).cmp(&(other.distance.is_none(), other.distance)),
                SortKey::Field { name, descending, .. } => {
                    let o = self.copies[i].cmp(&other.copies[i]).then_with(|| compare_field(&self.row[*name], &other.row[*name]));
                    if *descending { o.reverse() } else { o }
                }
            };
            if ordering != Ordering::Equal {
                return ordering;
            }
        }
        key_text(&self.id).cmp(&key_text(&other.id))
    }
}

/// The order of the store for a search without words, where every row scores alike.
fn store_order(sort: &[SortKey]) -> Document {
    let mut out = Document::new();
    for key in sort {
        if let SortKey::Field { name, descending, text } = key {
            let direction = if *descending { -1 } else { 1 };
            if *text {
                out.insert(format!("_sort.{name}"), direction);
            }
            out.insert(*name, direction);
        }
    }
    out.insert("_id", 1);
    out
}

/// What scoring, order and facets read of a candidate; the rows of the page are read whole afterwards.
fn slim<'a>(spec: &Spec, fields: impl IntoIterator<Item = &'a str>, words: &[QueryWord]) -> Document {
    let mut projection: Document = fields.into_iter().map(|field| (field.to_owned(), Bson::Int32(1))).collect();
    projection.insert("_id", 1);
    if words.is_empty() {
        return projection;
    }
    // A stored word that earns nothing adds nothing to a score, so it stays in the store.
    let wanted: BTreeSet<&String> = words.iter().flat_map(|w| w.earns.keys()).collect();
    let wanted: Vec<&String> = wanted.into_iter().collect();
    for part in ["_words", "_second"] {
        let kept = |field: &str| doc! { "$filter": { "input": { "$ifNull": [format!("${part}.{field}"), []] }, "cond": { "$in": ["$$this", wanted.clone()] } } };
        projection.insert(part, spec.fields.iter().map(|(field, _)| ((*field).to_owned(), Bson::from(kept(field)))).collect::<Document>());
    }
    projection
}

/// The fields of a candidate beside its words: the sort fields, the position for `near`, the facets.
fn fields_of<'a>(spec: &Spec, sort: &[SortKey], near: bool, facets: &[&'a str]) -> Vec<&'a str> {
    let mut fields: Vec<&str> = sort.iter().filter_map(|k| if let SortKey::Field { name, .. } = k { Some(*name) } else { None }).collect();
    if let Some((lat, lng)) = spec.geo.filter(|_| near) {
        fields.extend([lat, lng]);
    }
    fields.extend(facets);
    fields
}

/// A distance in meters from `near` as a store expression, unrounded and within a meter of
/// `distance`; without end for a row that has no point.
fn store_distance((lat, lng): (f64, f64), (lat_field, lng_field): (&str, &str)) -> Document {
    let rad = std::f64::consts::PI / 180.0;
    let at = |field: &str| format!("${field}");
    let half = |field: &str, from: f64| doc! { "$sin": { "$divide": [{ "$multiply": [{ "$subtract": [at(field), from] }, rad] }, 2.0] } };
    let a = doc! { "$add": [
        { "$pow": [half(lat_field, lat), 2.0] },
        { "$multiply": [lat.to_radians().cos(), { "$cos": { "$multiply": [at(lat_field), rad] } }, { "$pow": [half(lng_field, lng), 2.0] }] },
    ] };
    let meters = doc! { "$multiply": [2.0 * 6_371_000.0, { "$asin": { "$sqrt": { "$min": [1.0, a] } } }] };
    let point = doc! { "$and": [{ "$isNumber": at(lat_field) }, { "$isNumber": at(lng_field) }] };
    doc! { "$cond": [point, meters, f64::INFINITY] }
}

/// Ranked rows that surely fit into one document of MongoDB (16 MB).
const ONE_DOCUMENT_ROWS: u64 = 10_000;

/// The nearest rows up to `limit` and how many there are at all, from one read.
async fn ranked(db: &Database, model: &ReadModel, filter: &Document, projection: &Document, distance: &Document, limit: u64) -> Read<(Vec<Document>, u64)> {
    let measured = doc! { "$addFields": { "_reach": distance.clone() } };
    if limit <= ONE_DOCUMENT_ROWS {
        let nearest = [measured, doc! { "$sort": { "_reach": 1, "_id": 1 } }, doc! { "$limit": count(limit) }, doc! { "$project": projection.clone() }];
        let both = doc! { "$facet": { "ranked": nearest.to_vec(), "total": [{ "$count": "n" }] } };
        let each = doc! { "$unwind": { "path": "$ranked", "preserveNullAndEmptyArrays": true } };
        return Ok(split(aggregate(db, model, vec![doc! { "$match": filter.clone() }, both, each]).await?, "ranked"));
    }
    // Every row carries the count, since a list of this length does not fit into one document.
    let total = doc! { "$count": {}, "window": { "documents": ["unbounded", "unbounded"] } };
    let rows = aggregate(
        db,
        model,
        vec![
            doc! { "$match": filter.clone() },
            measured,
            doc! { "$project": projection.clone() },
            doc! { "$setWindowFields": { "sortBy": { "_reach": 1, "_id": 1 }, "output": { "_total": total } } },
            doc! { "$limit": count(limit) },
        ],
    )
    .await?;
    let total = rows.first().and_then(|row| number(row.get("_total"))).unwrap_or(0);
    Ok((rows, u64::try_from(total).unwrap_or(0)))
}

/// The rows of a search without words that can reach the page when the distance decides first, and the total. The store
/// ranks by a distance within a meter of ours, so every row within 2 m of the last one of the page comes back.
async fn nearest(db: &Database, model: &ReadModel, filter: &Document, mut projection: Document, distance: Document, reach: u64) -> Read<(Vec<Document>, u64)> {
    projection.insert("_reach", 1);
    let reach_of = |row: &Document| row.get_f64("_reach").unwrap_or(f64::INFINITY);
    let mut limit = reach + 32;
    loop {
        let (mut rows, total) = ranked(db, model, filter, &projection, &distance, limit).await?;
        let last = usize::try_from(reach).ok().and_then(|reach| rows.get(reach.max(1) - 1));
        let cut = last.map_or(f64::INFINITY, |row| reach_of(row) + 2.0);
        if (rows.len() as u64) < limit || rows.last().is_some_and(|row| reach_of(row) > cut) {
            rows.retain(|row| reach_of(row) <= cut);
            return Ok((rows, total));
        }
        limit = limit.saturating_mul(2);
    }
}

/// The hidden word arrays a search reads: `_words` always, `_second` only when it is filled.
pub fn word_paths(spec: &Spec) -> Vec<String> {
    let parts: &[&str] = if spec.second_spelling { &["_words", "_second"] } else { &["_words"] };
    parts.iter().flat_map(|part| spec.fields.iter().map(move |(field, _)| format!("{part}.{field}"))).collect()
}

/// The fields a query of a search index sorts or searches by.
pub fn reindex(row: &Document, sorted: &[&str], spec: &Spec) -> Document {
    let (words, second) = spec.index(row);
    doc! { "_sort": sort_copies(row, sorted), "_words": words, "_second": second }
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

static VOCABULARY_STATES: LazyLock<Mutex<HashMap<String, VocabularyState>>> = LazyLock::new(Default::default);

fn with_state<R>(vocabulary: &Collection<Document>, f: impl FnOnce(&mut VocabularyState) -> R) -> R {
    let namespace = vocabulary.namespace().to_string();
    f(VOCABULARY_STATES.lock().unwrap_or_else(|e| e.into_inner()).entry(namespace).or_default())
}

/// `<collection>_vocabulary`: one document per word the rows hold, beside the version document.
pub fn vocabulary_of(db: &Database, model: &ReadModel) -> Collection<Document> {
    db.collection(&format!("{}_vocabulary", model.collection))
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
async fn announce(vocabulary: &Collection<Document>) -> Read<()> {
    if !with_state(vocabulary, |state| std::mem::take(&mut state.changed)) {
        return Ok(());
    }
    let moved = doc! { "$inc": { "version": 1_i64 }, "$unset": { "unannounced": "" } };
    let moved = call(vocabulary.update_one(doc! { "_id": VERSION_ID }, moved).upsert(true)).await;
    if moved.is_err() {
        with_state(vocabulary, |state| state.changed = true);
    }
    moved.map(|_| ())
}

/// Called by the lane that just wrote the row holding the words; it also clears the mark of a drop in flight, which then
/// finds its mark gone and keeps the word.
async fn add_words(vocabulary: &Collection<Document>, words: Vec<String>) -> Read<()> {
    if words.is_empty() {
        return Ok(());
    }
    // A worker that dies before it announces leaves this mark for the next boot.
    let mark = doc! { "q": { "_id": VERSION_ID }, "u": { "$set": { "unannounced": true } }, "upsert": true };
    let updates = words.into_iter().map(|word| doc! { "q": { "_id": word }, "u": { "$unset": { "leaving": "" } }, "upsert": true });
    let added = bulk(vocabulary, std::iter::once(mark).chain(updates).collect()).await;
    // An answer that never came may have added words all the same.
    if !matches!(added, Ok(0)) {
        with_state(vocabulary, |state| state.changed = true);
    }
    added.map(|_| ())
}

/// Drops a word no row holds any more. A row that takes the word in between clears the mark and keeps it.
async fn drop_word(rows: &Collection<Document>, vocabulary: &Collection<Document>, paths: &[String], word: &str) -> Read<()> {
    let held = || async {
        let holders: Vec<Document> = paths.iter().map(|path| doc! { path.as_str(): word }).collect();
        call(rows.find_one(doc! { "$or": holders }).projection(doc! { "_id": 1 })).await.map(|row| row.is_some())
    };
    if held().await? {
        return Ok(());
    }
    let mark = uuid::Uuid::new_v4().to_string();
    let marked = call(vocabulary.update_one(doc! { "_id": word }, doc! { "$set": { "leaving": &mark } })).await?;
    if marked.matched_count == 0 || held().await? {
        return Ok(());
    }
    let dropped = call(vocabulary.delete_one(doc! { "_id": word, "leaving": &mark })).await;
    if dropped.as_ref().map_or(true, |d| d.deleted_count != 0) {
        with_state(vocabulary, |state| state.changed = true);
    }
    dropped.map(|_| ())
}

/// Every drop runs to its end before a failure is told, so a retry never meets one still in flight.
async fn drop_words(rows: &Collection<Document>, vocabulary: &Collection<Document>, spec: &Spec, words: impl IntoIterator<Item = String>) -> Read<()> {
    let paths = word_paths(spec);
    let words: Vec<String> = words.into_iter().collect();
    let drops = join_all(words.iter().map(|word| drop_word(rows, vocabulary, &paths, word))).await;
    drops.into_iter().find_map(Result::err).map_or(Ok(()), Err)
}

/// M14 `write_words`: one write of a row of a search index. The vocabulary gains and loses words by what the row holds
/// after the write, so a write that the position guard refused adds nothing.
pub async fn write_words(db: &Database, model: &ReadModel, spec: &Spec, key: &Bson, write: impl Future<Output = Read<()>>) -> Read<()> {
    let (rows, vocabulary, name) = (model.rows(db), vocabulary_of(db, model), key_text(key));
    let stored = || call(rows.find_one(doc! { "_id": key.clone() }).projection(doc! { "_words": 1, "_second": 1 }));
    let old = stored_words_of(stored().await?.as_ref());
    // An entry still open is a failed attempt: its write may have landed, so every word settles again.
    let (retried, lost) = with_state(&vocabulary, |state| {
        let retried = state.open.contains_key(&name);
        let lost = state.open.entry(name.clone()).or_default();
        lost.extend(old.iter().cloned());
        (retried, lost.clone())
    });
    write.await?;
    let now = stored_words_of(stored().await?.as_ref());
    add_words(&vocabulary, now.iter().filter(|word| retried || !old.contains(*word)).cloned().collect()).await?;
    drop_words(&rows, &vocabulary, spec, lost.into_iter().filter(|word| !now.contains(word))).await?;
    with_state(&vocabulary, |state| state.open.remove(&name));
    announce(&vocabulary).await
}

/// Makes the vocabulary equal to the words the rows hold; the worker runs it at its start, before the projections write.
pub async fn reconcile_words(db: &Database, model: &ReadModel, spec: &Spec) -> Read<()> {
    let (rows, vocabulary, paths) = (model.rows(db), vocabulary_of(db, model), word_paths(spec));
    let held = crate::rows::texts(db, model, &paths.iter().map(String::as_str).collect::<Vec<_>>()).await?;
    let known = known_words(&vocabulary).await?;
    let missing: Vec<String> = held.difference(&known).cloned().collect();
    for chunk in missing.chunks(1000) {
        add_words(&vocabulary, chunk.to_vec()).await?;
    }
    let stale: Vec<String> = known.difference(&held).cloned().collect();
    for chunk in stale.chunks(16) {
        drop_words(&rows, &vocabulary, spec, chunk.to_vec()).await?;
    }
    let version = vocabulary.find_one(doc! { "_id": VERSION_ID }).answered().await?;
    if version.is_some_and(|v| v.get_bool("unannounced") == Ok(true)) {
        with_state(&vocabulary, |state| state.changed = true);
    }
    announce(&vocabulary).await
}

async fn known_words(vocabulary: &Collection<Document>) -> Read<BTreeSet<String>> {
    let mut words: mongodb::Cursor<Document> = vocabulary.find(doc! { "_id": { "$type": "string" } }).projection(doc! { "_id": 1 }).answered().await?;
    let mut known = BTreeSet::new();
    // Each answer of the cursor has its own time, since all the words may take longer than one read.
    while let Some(word) = words.try_next().answered().await? {
        known.extend(word.get_str("_id").ok().map(str::to_owned));
    }
    Ok(known)
}

type Words = Arc<BTreeSet<String>>;
/// The stored words per collection, kept while the version of its vocabulary stays.
static VOCABULARIES: LazyLock<Mutex<HashMap<String, (i64, Words)>>> = LazyLock::new(Default::default);

/// Every stored word. The version is read before the words, so a copy is never kept too long.
async fn stored_words(db: &Database, model: &ReadModel) -> Read<Words> {
    let vocabulary = vocabulary_of(db, model);
    let version = vocabulary.find_one(doc! { "_id": VERSION_ID }).answered().await?;
    let version = version.and_then(|v| number(v.get("version"))).unwrap_or(0);
    let name = vocabulary.namespace().to_string();
    let copies = || VOCABULARIES.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((of, words)) = copies().get(&name)
        && *of == version
    {
        return Ok(words.clone());
    }
    let words: Words = Arc::new(known_words(&vocabulary).await?);
    copies().insert(name, (version, words.clone()));
    Ok(words)
}

/// The words of the fields a cut prefix may leave. They change without the vocabulary when a word moves between fields.
async fn branch_words(db: &Database, model: &ReadModel, spec: &Spec) -> Read<BTreeSet<String>> {
    let paths: Vec<String> = spec.branch_fields.unwrap_or_default().iter().map(|field| format!("_words.{field}")).collect();
    Ok(try_join_all(paths.iter().map(|path| crate::rows::distinct(db, model, path))).await?.into_iter().flatten().collect())
}

/// The rows every word has a match in, as `$in` over the word arrays: exactly the rows `hit` admits.
fn word_filter(spec: &Spec, words: &[QueryWord]) -> Document {
    let paths = word_paths(spec);
    let mut parts: Vec<Document> = words
        .iter()
        .map(|word| {
            let matching: Vec<&String> = word.earns.keys().collect();
            doc! { "$or": paths.iter().map(|path| doc! { path.as_str(): { "$in": matching.clone() } }).collect::<Vec<_>>() }
        })
        .collect();
    if parts.len() == 1 { parts.remove(0) } else { doc! { "$and": parts } }
}

fn both(a: &Document, b: Document) -> Document {
    match (a.is_empty(), b.is_empty()) {
        (true, _) => b,
        (_, true) => a.clone(),
        _ => doc! { "$and": [a.clone(), b] },
    }
}

/// Per value of a facet the rows that hold it, each row once; only a text is a value.
fn tally<'a>(rows: impl IntoIterator<Item = &'a Document>, facet: &str) -> BTreeMap<String, u64> {
    let mut tally: BTreeMap<String, u64> = BTreeMap::new();
    for row in rows {
        let values: BTreeSet<&str> = match row.get(facet) {
            Some(Bson::String(text)) => BTreeSet::from([text.as_str()]),
            Some(Bson::Array(items)) => items.iter().filter_map(Bson::as_str).collect(),
            _ => BTreeSet::new(),
        };
        for value in values {
            *tally.entry(value.to_owned()).or_default() += 1;
        }
    }
    tally
}

/// `tally` over every row the filter admits, counted in the store.
async fn tally_in_store(db: &Database, model: &ReadModel, facet: &str, filter: Document) -> Read<BTreeMap<String, u64>> {
    let field = format!("${facet}");
    let pipeline = vec![
        doc! { "$match": filter },
        doc! { "$project": { "_id": 0, "v": { "$cond": [{ "$isArray": [&field] }, { "$setUnion": [&field] }, [&field]] } } },
        doc! { "$unwind": "$v" },
        doc! { "$match": { "v": { "$type": "string" } } },
        doc! { "$group": { "_id": "$v", "count": { "$sum": 1 } } },
    ];
    let groups = aggregate(db, model, pipeline).await?;
    Ok(groups.iter().filter_map(|g| Some((g.get_str("_id").ok()?.to_owned(), u64::try_from(number(g.get("count"))?).ok()?))).collect())
}

fn facet_list(tally: BTreeMap<String, u64>) -> Value {
    let mut entries: Vec<(String, u64)> = tally.into_iter().collect();
    entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.as_bytes().cmp(b.0.as_bytes())));
    Value::Array(entries.into_iter().map(|(value, count)| json!({ "value": value, "count": count })).collect())
}

/// A search as the generated handler states it.
pub struct Search<'a> {
    pub query: &'static str,
    pub model: &'static ReadModel,
    pub spec: &'static Spec,
    pub params: &'a Map<String, Value>,
    pub filters: &'a [Filter],
    pub facets: &'static [&'static str],
    pub sort: &'a [SortKey],
}

/// Rows in the order of the page with what each scored, the total, and the facets as they were scored.
struct Found {
    page: Vec<Scored>,
    total: u64,
    facets: Vec<BTreeMap<String, u64>>,
}

impl Search<'_> {
    /// M14 `run`: `{ items, total }`, plus `facets` and `hits` (0009 section 7).
    pub async fn run(&self, db: &Database) -> Result<Value, ApiError> {
        let near = self.params.get("near").and_then(Value::as_str).map(|text| point(self.query, text)).transpose()?;
        // Refused before the store is asked anything.
        if near.is_none() && self.sort.iter().any(|k| matches!(k, SortKey::Distance)) {
            return Err(ApiError::bad_parameter(self.query, "near", "sort by distance needs near", "INVALID_PARAMETER"));
        }
        let filter = combined(self.filters, None);
        let Some(q) = self.params.get("q").and_then(Value::as_str).filter(|q| !q.trim().is_empty()) else {
            return match near {
                None => self.listed(db, filter).await,
                Some(near) => self.answer(db, filter.clone(), self.around(db, filter, near).await?, true).await,
            };
        };
        let (stored, branch) = futures::try_join!(stored_words(db, self.model), branch_words(db, self.model, self.spec))?;
        let words = self.spec.query_words(q, &stored, &branch);
        let hits = near.is_some() || !words.is_empty();
        if words.is_empty() || words.iter().any(|word| word.earns.is_empty()) {
            let nothing = Found { page: Vec::new(), total: 0, facets: self.facets.iter().map(|_| BTreeMap::new()).collect() };
            return self.answer(db, filter, nothing, hits).await;
        }
        let admitted = word_filter(self.spec, &words);
        let found = self.scored(db, &filter, &admitted, &words, near).await?;
        self.answer(db, both(&admitted, filter), found, hits).await
    }

    fn own_filter(&self, facet: &str) -> Document {
        combined(self.filters, Some(facet))
    }

    async fn counted(&self, db: &Database) -> Read<Vec<BTreeMap<String, u64>>> {
        try_join_all(self.facets.iter().map(|facet| tally_in_store(db, self.model, facet, self.own_filter(facet)))).await
    }

    /// No words and no distance: every row scores alike, so the store orders, pages and counts.
    async fn listed(&self, db: &Database, filter: Document) -> Result<Value, ApiError> {
        let (size, before) = paging(self.params);
        let ((rows, total), facets) = futures::try_join!(crate::rows::page(db, self.model, filter, store_order(self.sort), size, before), self.counted(db))?;
        let mut out = json!({ "items": rows.into_iter().map(|row| shown(self.model, row)).collect::<Vec<_>>(), "total": total });
        self.add_facets(&mut out, facets);
        Ok(out)
    }

    /// The rows around a point, without words.
    async fn around(&self, db: &Database, filter: Document, near: (f64, f64)) -> Read<Found> {
        let (size, before) = paging(self.params);
        let projection = slim(self.spec, fields_of(self.spec, self.sort, true, &[]), &[]);
        let distance_leads = matches!(self.sort.iter().find(|k| !matches!(k, SortKey::Relevance)), Some(SortKey::Distance));
        let rows = async {
            match self.spec.geo.filter(|_| distance_leads) {
                Some(geo) => nearest(db, self.model, &filter, projection, store_distance(near, geo), before.saturating_add(size).min(crate::rows::MAX_ROWS)).await,
                None => {
                    let rows = crate::rows::candidates(db, self.model, filter.clone(), projection).await?;
                    let total = rows.len() as u64;
                    Ok((rows, total))
                }
            }
        };
        let ((rows, total), facets) = futures::try_join!(rows, self.counted(db))?;
        Ok(Found { page: self.page_of(rows.iter().filter_map(|row| Scored::of(self.spec, row, &[], Some(near), self.sort)).collect()), total, facets })
    }

    async fn scored(&self, db: &Database, filter: &Document, admitted: &Document, words: &[QueryWord], near: Option<(f64, f64)>) -> Read<Found> {
        let wanted = slim(self.spec, fields_of(self.spec, self.sort, near.is_some(), self.facets), words);
        // A facet ignores the filter on its own field, so one that has a filter reads its own rows.
        let others = try_join_all(self.facets.iter().map(|facet| async move {
            let own = self.own_filter(facet);
            if own == *filter {
                return Ok(None);
            }
            crate::rows::candidates(db, self.model, both(admitted, own), slim(self.spec, [*facet], words)).await.map(Some)
        }));
        let (rows, others) = futures::try_join!(crate::rows::candidates(db, self.model, both(admitted, filter.clone()), wanted), others)?;
        let hits = |rows: &[Document], facet: &str| tally(rows.iter().filter(|row| hit(self.spec, row, words).is_some()), facet);
        let facets = self.facets.iter().zip(&others).map(|(facet, own)| hits(own.as_ref().unwrap_or(&rows), facet)).collect();
        let scored: Vec<Scored> = rows.iter().filter_map(|row| Scored::of(self.spec, row, words, near, self.sort)).collect();
        let total = scored.len() as u64;
        Ok(Found { page: self.page_of(scored), total, facets })
    }

    fn page_of(&self, mut scored: Vec<Scored>) -> Vec<Scored> {
        let (size, before) = paging(self.params);
        scored.sort_by(|a, b| a.order(b, self.sort));
        let place = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
        scored.into_iter().skip(place(before)).take(place(size)).collect()
    }

    /// The rows of the page are read whole now. One that is gone by then, or that the filter and the words no longer let
    /// in, leaves the page with its hit, while the total and the facets stay.
    async fn answer(&self, db: &Database, admits: Document, found: Found, hits: bool) -> Result<Value, ApiError> {
        #[cfg(test)]
        hook::scored().await;
        let mut whole: HashMap<String, Document> = HashMap::new();
        if !found.page.is_empty() {
            let ids: Vec<Bson> = found.page.iter().map(|row| row.id.clone()).collect();
            let columns: Document = self.model.columns.iter().map(|column| ((*column).to_owned(), Bson::Int32(1))).collect();
            let rows = crate::rows::candidates(db, self.model, both(&doc! { "_id": { "$in": ids } }, admits), columns).await?;
            whole = rows.into_iter().map(|row| (row.get("_id").map(key_text).unwrap_or_default(), row)).collect();
        }
        let (mut items, mut beside) = (Vec::new(), Vec::new());
        for row in &found.page {
            let Some(stored) = whole.remove(&key_text(&row.id)) else { continue };
            items.push(shown(self.model, stored));
            beside.push(self.beside(row));
        }
        let mut out = json!({ "items": items, "total": found.total });
        self.add_facets(&mut out, found.facets);
        if hits {
            out["hits"] = Value::Array(beside);
        }
        Ok(out)
    }

    /// The hit that stands beside a row of the page.
    fn beside(&self, row: &Scored) -> Value {
        let matched: Vec<&str> = self.spec.fields.iter().zip(&row.matched).filter(|(_, m)| **m).map(|((field, _), _)| *field).collect();
        match row.distance {
            Some(distance) => json!({ "matchedIn": matched, "distance": distance }),
            None => json!({ "matchedIn": matched }),
        }
    }

    fn add_facets(&self, out: &mut Value, facets: Vec<BTreeMap<String, u64>>) {
        if !self.facets.is_empty() {
            out["facets"] = Value::Object(self.facets.iter().map(|f| (*f).to_owned()).zip(facets.into_iter().map(facet_list)).collect());
        }
    }
}

#[cfg(test)]
impl Search<'_> {
    /// The answer worked out over all rows: those every filter admits, and per facet those the other filters admit.
    #[allow(dead_code, reason = "only tests compare a search with it")]
    pub fn scan(&self, stored: &BTreeSet<String>, branch: &BTreeSet<String>, admitted: &[Document], per_facet: &[Vec<Document>]) -> Value {
        let near = self.params.get("near").and_then(Value::as_str).map(|text| point(self.query, text).unwrap_or_default());
        let q = self.params.get("q").and_then(Value::as_str).unwrap_or_default();
        let words = self.spec.query_words(q, stored, branch);
        // A `q` that holds no word finds nothing.
        let asks = |row: &&Document| q.trim().is_empty() || !words.is_empty() && hit(self.spec, row, &words).is_some();
        let scored: Vec<Scored> = admitted.iter().filter(asks).filter_map(|row| Scored::of(self.spec, row, &words, near, self.sort)).collect();
        let total = scored.len();
        let page = self.page_of(scored);
        let mut out = json!({ "total": total, "ids": page.iter().map(|row| key_text(&row.id)).collect::<Vec<_>>() });
        self.add_facets(&mut out, self.facets.iter().zip(per_facet).map(|(facet, rows)| tally(rows.iter().filter(asks), facet)).collect());
        if near.is_some() || !words.is_empty() {
            out["hits"] = page.iter().map(|row| self.beside(row)).collect();
        }
        out
    }
}

/// What a test does between the scoring of a search and the read of its page.
#[cfg(test)]
#[allow(dead_code, reason = "only tests of a page that changes ask for it")]
pub mod hook {
    use std::sync::Mutex;

    use futures::future::BoxFuture;

    static HOOK: Mutex<Option<BoxFuture<'static, ()>>> = Mutex::new(None);

    pub fn after_scoring(step: impl Future<Output = ()> + Send + 'static) {
        *HOOK.lock().expect("the hook") = Some(Box::pin(step));
    }

    pub async fn scored() {
        let step = HOOK.lock().expect("the hook").take();
        if let Some(step) = step {
            step.await;
        }
    }
}
