use std::cell::Cell;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use futures::future::join_all;
use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use crate::AppState;
use crate::kit::{App, Watched, asked, eventually, fact, judged, load, parameter, read_model, same, store_fact, text, value};
use crate::kit_store::event_at;
use crate::listing::read::{COMPANIES, COMPANIES_SEARCH, COMPANIES_TUNED, COMPANIES_TUNED_SEARCH, project_companies, project_companies_tuned};
use crate::rows::faults;
use crate::search_runtime::{self as search, SortKey, hook};

type Read<T> = mongodb::error::Result<T>;

fn company(id: &str, name: &str, over: Value) -> Value {
    let mut row = json!({
        "id": id, "slug": id, "name": name, "city": "Olda", "district": "ML", "branchCodes": ["25"], "branchTitles": ["Lager"],
        "description": "Lohnfertigung", "lat": 51, "lng": 7, "listedOn": "2026-01-01",
    });
    row.as_object_mut().expect("a row").extend(over.as_object().expect("fields").clone());
    row
}

async fn try_list(state: &AppState, n: i64, id: &str, name: &str, over: Value) -> Read<()> {
    project_companies(state.clone(), event_at(n, "directory.company.listed", &format!("/company/{id}"), company(id, name, over))).await
}

async fn try_rename(state: &AppState, n: i64, id: &str, name: &str) -> Read<()> {
    project_companies(state.clone(), event_at(n, "directory.company.renamed", &format!("/company/{id}"), json!({ "id": id, "name": name }))).await
}

async fn list(state: &AppState, n: i64, id: &str, name: &str, over: Value) {
    try_list(state, n, id, name, over).await.expect("a projection");
}

async fn rename(state: &AppState, n: i64, id: &str, name: &str) {
    try_rename(state, n, id, name).await.expect("a projection");
}

async fn store_listed(app: &App, id: &str, name: &str) {
    store_fact(&app.state.store, &format!("/company/{id}"), fact("directory.company.listed", company(id, name, json!({}))), Vec::new()).await.expect("an event");
}

async fn store_renamed(app: &App, id: &str, name: &str) {
    store_fact(&app.state.store, &format!("/company/{id}"), fact("directory.company.renamed", json!({ "id": id, "name": name })), Vec::new()).await.expect("an event");
}

async fn all(rows: &mongodb::Collection<Document>) -> Vec<Document> {
    rows.find(doc! {}).await.expect("the read store").try_collect().await.expect("rows")
}

async fn vocabulary(state: &AppState) -> BTreeSet<String> {
    let words = all(&search::vocabulary_of(&state.db, &COMPANIES)).await;
    words.iter().filter_map(|w| w.get_str("_id").ok().map(str::to_owned)).collect()
}

/// The words the stored rows hold.
async fn held(state: &AppState) -> BTreeSet<String> {
    let mut words = BTreeSet::new();
    for row in all(&COMPANIES.rows(&state.db)).await {
        for part in ["_words", "_second"] {
            for list in row.get_document(part).expect("words").values() {
                words.extend(list.as_array().expect("a list").iter().map(|w| w.as_str().expect("a word").to_owned()));
            }
        }
    }
    words
}

async fn assert_equal_words(state: &AppState) {
    let words = held(state).await;
    assert!(!words.is_empty());
    assert_eq!(vocabulary(state).await, words);
}

async fn found(app: &App, q: &str) -> Vec<String> {
    let answer = asked(app, "find-companies", &format!("q={q}")).await;
    answer["value"]["ids"].as_array().unwrap_or_else(|| panic!("{answer}")).iter().map(|id| id.as_str().expect("an id").to_owned()).collect()
}

/// Waits until the projection has handled every event of the store.
async fn settled(app: &App) {
    let head = app.events().await.last().map_or(0, |e| e.position());
    eventually("the projection is at the head", || async { crate::cursor::load(&app.state.db, COMPANIES.subscription).await.expect("a cursor") >= Some(head) }).await;
}

// blueprint-test: S3-query.vocabulary-equals-the-words-of-the-rows
#[tokio::test]
async fn vocabulary_equals_the_words_of_the_rows() {
    let app = App::ready().await;
    let tasks = crate::worker(&app.state).await.expect("a worker");
    for (id, name) in [("a", "Hammerwerk"), ("b", "Zahnrad"), ("c", "Ziegelei")] {
        store_listed(&app, id, name).await;
    }
    settled(&app).await;
    assert_equal_words(&app.state).await;
    store_listed(&app, "a", "Hammerwerk").await;
    settled(&app).await;
    assert_equal_words(&app.state).await;
    assert_eq!(found(&app, "hammerwerk").await, ["a"]);
    for (new, old) in [("Kupferschmied", "zahnrad"), ("Brauhaus", "kupferschmied")] {
        store_renamed(&app, "b", new).await;
        settled(&app).await;
        assert_equal_words(&app.state).await;
        assert_eq!((found(&app, new).await, found(&app, old).await), (vec!["b".to_owned()], Vec::new()));
    }
    tasks.iter().for_each(tokio::task::JoinHandle::abort);
    let words = search::vocabulary_of(&app.state.db, &COMPANIES);
    words.insert_one(doc! { "_id": "geisterwort" }).await.expect("a word");
    words.delete_one(doc! { "_id": "hammerwerk" }).await.expect("a word");
    store_renamed(&app, "c", "Glasbläser").await;
    crate::worker(&app.state).await.expect("a worker");
    settled(&app).await;
    assert_equal_words(&app.state).await;
    for (q, ids) in [("glasblaeser", vec!["c"]), ("glasblaser", vec!["c"]), ("ziegelei", vec![]), ("hammerwerk", vec!["a"])] {
        assert_eq!(found(&app, q).await, ids, "{q}");
    }
}

// blueprint-test: S3-query.vocabulary-holds-under-parallel-renames
#[tokio::test(flavor = "multi_thread")]
#[ignore = "full tier"]
async fn vocabulary_holds_under_parallel_renames() {
    const POOL: [&str; 7] = ["Amboss", "Bohrer", "Cutter", "Dreher", "Eisen", "Feile", "Gewinde"];
    let app = Arc::new(App::ready().await);
    join_all((0..40).map(|i| { let app = app.clone(); async move { store_listed(&app, &format!("c{i}"), POOL[i % 7]).await } })).await;
    for round in 0..11 {
        let name = |i: usize| format!("{} {}", POOL[(i + round * 3) % 7], if round == 10 { format!("Letzte{i}") } else { format!("Runde{round}{}", i % 3) });
        join_all((0..40).map(|i| { let app = app.clone(); async move { store_renamed(&app, &format!("c{i}"), &name(i)).await } })).await;
    }
    let done = Arc::new(AtomicBool::new(false));
    let searching = tokio::spawn({
        let (app, done) = (app.clone(), done.clone());
        async move {
            let mut searches = 0;
            while !done.load(Ordering::SeqCst) {
                join_all(POOL.iter().map(|q| found(&app, q))).await;
                searches += 1;
            }
            searches
        }
    });
    crate::worker(&app.state).await.expect("a worker");
    settled(&app).await;
    done.store(true, Ordering::SeqCst);
    assert!(searching.await.expect("no search failed") > 0);
    assert_equal_words(&app.state).await;
    let rows = all(&COMPANIES.rows(&app.state.db)).await;
    assert_eq!(rows.len(), 40);
    for row in &rows {
        let (id, name) = (row.get_str("id").expect("an id"), row.get_str("name").expect("a name"));
        assert!(name.ends_with(&format!("Letzte{}", &id[1..])), "{id} {name}");
    }
    assert!(!vocabulary(&app.state).await.iter().any(|w| w.starts_with("runde")));
    assert_eq!(found(&app, "letzte7").await[0], "c7");
}

/// One plan of parallel writes whose calls are lost by chance, each repeated until it passes.
async fn random_failures(app: &App, seed: u64) -> Result<(), String> {
    const POOL: [&str; 5] = ["Amboss", "Bohrer", "Cutter", "Dreher", "Eisen"];
    const IDS: [&str; 3] = ["a", "b", "c"];
    let drawn = |seed: u64| {
        let state = Cell::new(seed);
        (0..10).for_each(|_| drop(faults::pick(&state, 1)));
        state
    };
    let words = search::vocabulary_of(&app.state.db, &COMPANIES);
    COMPANIES.rows(&app.state.db).delete_many(doc! {}).await.expect("no rows");
    words.delete_many(doc! { "_id": { "$type": "string" } }).await.expect("no words");
    words.update_one(doc! { "_id": 0 }, doc! { "$inc": { "version": 1_i64 } }).upsert(true).await.expect("a version");
    let pick = drawn(seed);
    let mut n = 0;
    let mut lanes: Vec<Vec<(i64, bool, String)>> = Vec::new();
    for _ in IDS {
        let mut writes = Vec::new();
        for i in 0..5 {
            n += 1;
            let word = || POOL[faults::pick(&pick, 5) as usize];
            writes.push((n, i == 0 || faults::pick(&pick, 4) == 0, format!("{} {}", word(), word())));
        }
        lanes.push(writes);
    }
    join_all(lanes.iter().zip(IDS).enumerate().map(|(i, (writes, id))| {
        faults::DRAWN.scope(drawn(seed * 3 + i as u64), async move {
            for (n, again, name) in writes {
                while (if *again { try_list(&app.state, *n, id, name, json!({})).await } else { try_rename(&app.state, *n, id, name).await }).is_err() {}
            }
        })
    }))
    .await;
    let rows = all(&COMPANIES.rows(&app.state.db)).await;
    let name_of = |id: &str| rows.iter().find(|r| r.get_str("id") == Ok(id)).and_then(|r| r.get_str("name").ok()).unwrap_or_default().to_owned();
    let names = IDS.map(name_of);
    let last = [&lanes[0][4].2, &lanes[1][4].2, &lanes[2][4].2];
    if rows.len() != 3 || names.iter().zip(last).any(|(a, b)| a != b) {
        return Err(format!("the rows are {names:?}, not {last:?}"));
    }
    if vocabulary(&app.state).await != held(&app.state).await {
        return Err("the vocabulary is not the words of the rows".to_owned());
    }
    for q in POOL {
        let mut ids = found(app, q).await;
        ids.sort();
        let want: Vec<&str> = IDS.iter().zip(&names).filter(|(_, name)| name.contains(q)).map(|(id, _)| *id).collect();
        if ids != want {
            return Err(format!("{q} finds {ids:?}, not {want:?}"));
        }
    }
    Ok(())
}

// blueprint-test: S3-query.vocabulary-holds-under-random-failures
#[tokio::test]
#[ignore = "full tier"]
async fn vocabulary_holds_under_random_failures() {
    let app = App::ready().await;
    let seeds = std::env::var("ESDM_TEST_SEED").map_or_else(|_| (1..=400).collect(), |seed| vec![seed.parse().expect("a seed")]);
    let mut broken = Vec::new();
    for seed in seeds {
        if let Err(error) = random_failures(&app, seed).await {
            broken.push(format!("seed {seed}: {error}"));
        }
    }
    assert!(broken.is_empty(), "run one with ESDM_TEST_SEED: {broken:#?}");
}

// blueprint-test: S3-query.vocabulary-is-read-once-per-version
#[tokio::test]
async fn vocabulary_is_read_once_per_version() {
    let (app, store) = App::ready().await.watched().await;
    list(&app.state, 1, "a", "Hammer Werk", json!({})).await;
    list(&app.state, 2, "b", "Zahnrad", json!({})).await;
    let round = async |times: usize, q: &str| {
        store.all();
        for _ in 0..times {
            assert_eq!(found(&app, q).await, ["a"]);
        }
        let sent = store.all();
        let whole = |c: &Document| c.get_str("find") == Ok("rm_companies_vocabulary") && c.get_document("filter").is_ok_and(|f| f.get_document("_id").is_ok());
        (sent.iter().filter(|c| whole(c)).count(), sent.iter().filter(|c| c.contains_key("distinct")).count())
    };
    assert_eq!(round(5, "hammer").await, (1, 0));
    rename(&app.state, 3, "a", "Werk Hammer").await;
    assert_eq!(round(2, "hammer").await, (0, 0));
    rename(&app.state, 4, "a", "Werk Amboss").await;
    assert_eq!(round(2, "amboss").await, (1, 0));
}

// blueprint-test: S3-query.refused-row-write-changes-no-words
#[tokio::test]
async fn refused_row_write_changes_no_words() {
    let app = App::ready().await;
    list(&app.state, 2, "a", "Altwort", json!({})).await;
    rename(&app.state, 5, "a", "Neuwort").await;
    let now = || async { (all(&COMPANIES.rows(&app.state.db)).await, vocabulary(&app.state).await) };
    let before = now().await;
    assert!(before.1.contains("neuwort") && !before.1.contains("altwort"));
    rename(&app.state, 3, "a", "Altwort").await;
    list(&app.state, 3, "a", "Altwort", json!({})).await;
    assert_eq!(now().await, before);
}

// blueprint-test: S3-query.failed-vocabulary-write-is-repeated
#[tokio::test]
async fn failed_vocabulary_write_is_repeated() {
    let mut app = App::ready().await;
    list(&app.state, 1, "a", "Zahnrad", json!({})).await;
    let store = Watched::on(&app.settings).await;
    app.state.db = store.db.clone();
    // The row takes two updates, the new words are the third.
    store.lose_after(2, &["update"]).await;
    assert!(try_rename(&app.state, 2, "a", "Brauhaus").await.is_err());
    store.heal().await;
    let row = all(&COMPANIES.rows(&app.state.db)).await.remove(0);
    assert_eq!(row.get_str("name"), Ok("Brauhaus"));
    assert!(!vocabulary(&app.state).await.contains("brauhaus"));
    rename(&app.state, 2, "a", "Brauhaus").await;
    assert_equal_words(&app.state).await;
    let words = vocabulary(&app.state).await;
    assert!(words.contains("brauhaus") && !words.contains("zahnrad"));
}

fn sort_of(sort: &str) -> Vec<SortKey> {
    let name = SortKey::Field { name: "name", descending: false, text: true };
    match sort {
        "name" => vec![name],
        "-listedOn" => vec![SortKey::Field { name: "listedOn", descending: true, text: false }],
        "distance" => vec![SortKey::Distance],
        _ => vec![SortKey::Relevance, name],
    }
}

// blueprint-test: S3-query.narrowed-search-answers-like-a-scan
#[tokio::test]
async fn narrowed_search_answers_like_a_scan() {
    let suite = load("search", &["query", "words", "filter"], &[]);
    let (app, store) = App::ready().await.watched().await;
    for (i, row) in suite.data["rows"].as_array().expect("rows").iter().enumerate() {
        let event = || event_at(i as i64 + 1, "directory.company.listed", &format!("/company/{}", text(row, "id")), row.clone());
        project_companies(app.state.clone(), event()).await.expect("a projection");
        project_companies_tuned(app.state.clone(), event()).await.expect("a projection");
    }
    let (mut words, mut asks) = (0, 0);
    for (case, order, page) in crate::kit::places(&suite, true, |_| (0, 0)) {
        let input = &suite.cases[case].input;
        let query = text(input, "query");
        let tuned = query == "find-companies-tuned";
        let (model, spec, facets, name): (_, _, &[&str], _) =
            if tuned { (&COMPANIES_TUNED, &COMPANIES_TUNED_SEARCH, &[], "find-companies-tuned") } else { (&COMPANIES, &COMPANIES_SEARCH, &["district", "branchCodes"], "find-companies") };
        let pick = |part: &str, i: usize| suite.data[part][query][i].as_str().expect("a text").to_owned();
        let request = crate::kit::joined(&[text(input, "words"), text(input, "filter"), &pick("orders", order), &pick("pages", page)]);
        let given: Vec<(String, String)> = url::form_urlencoded::parse(request.as_bytes()).into_owned().collect();
        let districts: Vec<&str> = given.iter().filter(|(k, _)| k == "districts").map(|(_, v)| v.as_str()).collect();
        let branch = parameter(&request, "branch");
        let rows = all(&model.rows(&app.state.db)).await;
        let admitted = |except: &str| {
            let admits = |row: &&Document| {
                (districts.is_empty() || except == "district" || districts.contains(&row.get_str("district").expect("a district")))
                    && branch.as_deref().is_none_or(|b| except == "branchCodes" || row.get_array("branchCodes").expect("codes").iter().any(|c| c.as_str() == Some(b)))
            };
            rows.iter().filter(admits).cloned().collect::<Vec<_>>()
        };
        let in_fields = |parts: &[&str], fields: &[&str]| -> BTreeSet<String> {
            let lists = rows.iter().flat_map(|row| parts.iter().flat_map(move |part| fields.iter().filter_map(move |f| row.get_document(part).ok()?.get_array(f).ok())));
            lists.flatten().map(|w| w.as_str().expect("a word").to_owned()).collect()
        };
        let fields: Vec<&str> = spec.fields.iter().map(|(field, _)| *field).collect();
        let (stored, branches) = (in_fields(&["_words", "_second"], &fields), in_fields(&["_words"], spec.branch_fields.unwrap_or_default()));
        let mut params = json!({ "page": 1, "pageSize": 15 });
        for (key, value) in given.iter().filter(|(k, _)| k != "districts") {
            params[key] = if key.starts_with("page") { json!(value.parse::<u64>().expect("a number")) } else { json!(value) };
        }
        let sort = sort_of(&parameter(&request, "sort").unwrap_or_default());
        let search = search::Search { query: name, model, spec, params: params.as_object().expect("params"), filters: &[], facets, sort: &sort };
        let scan = search.scan(&stored, &branches, &admitted(""), &facets.iter().map(|f| admitted(f)).collect::<Vec<_>>());
        store.rows(model.collection);
        let answer = asked(&app, query, &request).await;
        let whole = store.rows(model.collection).iter().filter(|row| row.contains_key("description")).count();
        assert!(same(&answer, &value(scan.clone())), "{query}?{request}: {answer}, a scan {scan}");
        assert_eq!(whole, scan["ids"].as_array().expect("ids").len(), "{query}?{request}");
        words += usize::from(parameter(&request, "q").is_some());
        asks += 1;
    }
    assert!(asks == 44 && words > 20, "{asks} {words}");
}

// blueprint-test: S3-query.distance-without-near-reads-nothing
#[tokio::test]
async fn distance_without_near_reads_nothing() {
    let (app, store) = App::ready().await.watched().await;
    asked(&app, "find-companies", "").await;
    store.all();
    let refused = asked(&app, "find-companies", "sort=distance").await;
    assert_eq!(refused, json!({ "error": "INVALID_INPUT", "errorCode": "INVALID_PARAMETER", "query": "find-companies", "parameter": "near" }));
    assert_eq!(store.all(), []);
}

// blueprint-test: S3-query.nearest-page-is-right-on-ties
#[tokio::test]
async fn nearest_page_is_right_on_ties() {
    let app = App::ready().await;
    let mut order = Vec::new();
    for i in 0..30_i64 {
        let tied = (10..20).contains(&i);
        // The ids of the tied rows run against their distance below one meter.
        let id = if tied { format!("t{}", 29 - i) } else { format!("r{}", i + 10) };
        let lat = 51.0 + if tied { 0.01 + i as f64 * 1e-8 } else { i as f64 * 0.0008 };
        list(&app.state, i + 1, &id, "Firma", json!({ "lat": lat })).await;
        let meters = (2.0 * 6_371_000.0 * (((lat - 51.0).to_radians() / 2.0).sin()).asin() + 0.5).floor() as i64;
        order.push((meters, id));
    }
    order.sort();
    let tie = order.iter().position(|(_, id)| id.starts_with('t')).expect("a tie");
    assert!(tie < 15 && tie + 10 > 15 && order[tie..tie + 10].iter().all(|(m, _)| *m == order[tie].0));
    for (page, rows) in [(1, &order[..15]), (2, &order[15..])] {
        let answer = asked(&app, "find-companies", &format!("sort=distance&near=51,7&page={page}")).await["value"].take();
        assert_eq!(answer["total"], 30);
        assert_eq!(answer["ids"], json!(rows.iter().map(|(_, id)| id).collect::<Vec<_>>()));
        let distances: Vec<&Value> = answer["hits"].as_array().expect("hits").iter().map(|h| &h["distance"]).collect();
        assert_eq!(json!(distances), json!(rows.iter().map(|(m, _)| m).collect::<Vec<_>>()));
    }
}

// blueprint-test: R12-1.row-without-a-point-comes-last
#[tokio::test]
async fn row_without_a_point_comes_last() {
    let app = App::ready().await;
    // Read as 0, a missing number would make c2, c4 or c5 the nearest row.
    let points = [("c3", "Stahl D", json!({ "lat": 2 })), ("c1", "Stahl C", json!({ "lat": 3 })), ("c2", "Stahl B", json!({})), ("c4", "Stahl E", json!({ "lat": null })), ("c5", "Stahl A", json!({ "lat": 4 }))];
    let mut rows: Vec<Value> = points.into_iter().map(|(id, name, over)| company(id, name, over)).collect();
    for (row, fields) in [(2, &["lat", "lng"][..]), (4, &["lng"])] {
        rows[row].as_object_mut().expect("a row").retain(|field, _| !fields.contains(&field.as_str()));
    }
    crate::kit::fill(&app.state.db, "rm_companies", &rows).await;
    let (c1, c3) = (("c1", Some(277_987)), ("c3", Some(166_792)));
    let [c2, c4, c5] = ["c2", "c4", "c5"].map(|id| (id, None));
    for q in ["", "q=stahl&"] {
        for (request, expected) in [
            ("sort=distance&pageSize=50", vec![c3, c1, c2, c4, c5]),
            ("sort=distance&pageSize=2&page=1", vec![c3, c1]),
            ("sort=distance&pageSize=2&page=2", vec![c2, c4]),
            ("sort=distance&pageSize=2&page=3", vec![c5]),
            ("sort=name&pageSize=50", vec![c5, c2, c1, c3, c4]),
        ] {
            let body = app.get(&format!("/listing/find-companies?near=0.5,7&{q}{request}")).await.json();
            let (items, hits) = (body["items"].as_array().expect("items"), body["hits"].as_array().expect("hits"));
            let found: Vec<_> = items.iter().zip(hits).map(|(item, hit)| (item["id"].as_str().expect("an id"), hit.get("distance").map(|d| d.as_i64().expect("meters")))).collect();
            assert_eq!((&found, &body["total"]), (&expected, &json!(5)), "{q}{request}");
        }
    }
}

async fn three_hammers() -> App {
    let app = App::ready().await;
    for (n, id, name) in [(1, "a", "Hammer Eins"), (2, "b", "Hammer Zwei"), (3, "c", "Hammer Zwölf")] {
        list(&app.state, n, id, name, json!({})).await;
    }
    app
}

fn all_scored() -> Value {
    json!({ "district": [{ "value": "ML", "count": 3 }], "branchCodes": [{ "value": "25", "count": 3 }] })
}

// blueprint-test: R7-5.row-that-stops-matching-leaves-the-page
#[tokio::test]
async fn row_that_stops_matching_leaves_the_page() {
    let app = three_hammers().await;
    // The third company matches in its city too, so a hit that moved by one shows.
    list(&app.state, 4, "c", "Hammer Zwölf", json!({ "city": "Hammer" })).await;
    let state = app.state.clone();
    hook::after_scoring(async move { rename(&state, 5, "b", "Ziegelei").await });
    let body = app.get("/listing/find-companies?q=hammer&sort=name").await.json();
    assert_eq!(body["items"].as_array().expect("items").iter().map(|i| &i["id"]).collect::<Vec<_>>(), ["a", "c"]);
    assert_eq!((&body["total"], &body["facets"]), (&json!(3), &all_scored()));
    assert_eq!(body["hits"], json!([{ "matchedIn": ["name"] }, { "matchedIn": ["name", "city"] }]));
    assert!(!body.to_string().contains("\"_"));
}

// blueprint-test: R7-5.row-that-left-the-filter-leaves-the-page
#[tokio::test]
async fn row_that_left_the_filter_leaves_the_page() {
    let app = three_hammers().await;
    for (n, request) in [(4, "q=hammer&sort=name&districts=ML"), (6, "sort=distance&near=51,7&districts=ML")] {
        let state = app.state.clone();
        hook::after_scoring(async move { list(&state, n, "b", "Hammer Zwei", json!({ "district": "SP" })).await });
        let answer = asked(&app, "find-companies", request).await["value"].take();
        assert_eq!((&answer["ids"], &answer["total"], &answer["facets"]), (&json!(["a", "c"]), &json!(3), &all_scored()), "{request}");
        assert_eq!(answer["hits"].as_array().expect("hits").len(), 2);
        list(&app.state, n + 1, "b", "Hammer Zwei", json!({})).await;
    }
}

// blueprint-test: R7-5.removed-row-leaves-the-page
#[tokio::test]
async fn removed_row_leaves_the_page() {
    let app = three_hammers().await;
    let state = app.state.clone();
    hook::after_scoring(async move {
        COMPANIES.rows(&state.db).delete_one(doc! { "_id": "b" }).await.expect("a delete");
        list(&state, 4, "c", "Hammer Zwölf", json!({ "description": "Neu beschrieben" })).await;
    });
    let body = app.get("/listing/find-companies?q=hammer&sort=name").await.json();
    let items: Vec<_> = body["items"].as_array().expect("items").iter().map(|i| (text(i, "id"), text(i, "description"))).collect();
    assert_eq!(items, [("a", "Lohnfertigung"), ("c", "Neu beschrieben")]);
    assert_eq!((&body["total"], body["hits"].as_array().expect("hits").len()), (&json!(3), 2));
}

// blueprint-test: R8-13.deep-near-page-answers
#[tokio::test]
async fn deep_near_page_answers() {
    const COUNT: usize = 210_000;
    let app = App::ready().await;
    let name = "x".repeat(40);
    let rows = COMPANIES.rows(&app.state.db);
    for from in (0..COUNT).step_by(30_000) {
        let batch = (from..from + 30_000).map(|i| {
            let id = format!("c{name}{i:06}");
            doc! { "_id": &id, "id": &id, "name": &name, "lat": 51.0 + i as f64 / 1_000_000.0, "lng": -13.0, "city": "Olda", "district": "ML", "branchCodes": [], "branchTitles": [], "_position": 1_i64 }
        });
        rows.insert_many(batch).await.expect("rows");
    }
    for (page, first) in [(1, 0), (4000, 199_950)] {
        let answer = asked(&app, "find-companies", &format!("near=51,-13&sort=distance&pageSize=50&page={page}")).await;
        assert_eq!(answer["value"]["total"], COUNT, "{answer}");
        let ids: Vec<usize> = answer["value"]["ids"].as_array().expect("ids").iter().map(|id| id.as_str().expect("an id")[41..].parse().expect("a number")).collect();
        assert_eq!(ids, (first..first + 50).collect::<Vec<_>>());
    }
}

// blueprint-test: R8-1.exhausted-pool-is-transient
#[tokio::test]
async fn exhausted_pool_is_transient() {
    let (app, store) = App::ready().await.watched().await;
    assert_eq!(app.get("/listing/find-companies").await.status, 200);
    let pool = crate::app::MONGO_POOL;
    store.delay(&["find"], i32::try_from(pool).expect("a size"), 13_000).await;
    let held = (0..pool).map(|_| tokio::spawn({ let rows = COMPANIES.rows(&app.state.db); async move { rows.find_one(doc! {}).await } }));
    let held: Vec<_> = held.collect();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let read = judged(async { crate::rows::find(&app.state.db, &COMPANIES, "a").await.map_err(crate::failure::Failure::from) });
    let ((kind, _), answer) = tokio::join!(read, app.get("/listing/find-companies"));
    assert_eq!((kind, answer.refusal()), ("transient", (503, "STORE_UNAVAILABLE".to_owned())));
    for slow in held {
        slow.await.expect("a task").expect("an answer");
    }
    assert_eq!(app.get("/listing/find-companies").await.status, 200);
}

// blueprint-test: S4.memos-are-bounded-and-cleared-whole
#[test]
fn memos_are_bounded_and_cleared_whole() {
    use crate::text_runtime::{FOLDED_LIMIT, Memo};
    assert_eq!((FOLDED_LIMIT, search::FACTOR_LIMIT), (50_000, 200_000));
    let memo: Memo<String> = Memo::new(3);
    let made = Cell::new(0);
    let ask = |key: &str| memo.get_or(key, || { made.set(made.get() + 1); key.to_uppercase() });
    for key in ["a", "b", "c", "a"] {
        assert_eq!(ask(key), key.to_uppercase());
    }
    assert_eq!((memo.len(), made.get()), (3, 3));
    assert_eq!((ask("d"), memo.len()), ("D".to_owned(), 1));
    assert_eq!((ask("a"), memo.len(), made.get()), ("A".to_owned(), 2, 5));

    let factors = search::Factors::new(3);
    let synonyms = BTreeSet::from(["hammerwerke".to_owned()]);
    let earned = |synonyms: Option<&BTreeSet<String>>, stored: &str| factors.earned(&COMPANIES_SEARCH, "hammerwerk", synonyms, [&stored.to_owned()]).get(stored).copied();
    let plain = earned(None, "hammerwerke");
    assert_eq!(plain, Some(0.5));
    // While the pair is in the memo nobody measures it again, so the synonym is not seen.
    assert_eq!(earned(Some(&synonyms), "hammerwerke"), plain);
    for stored in ["wort1", "wort2"] {
        assert_eq!(earned(None, stored), None);
    }
    assert_eq!(factors.len(), 3);
    assert_eq!((earned(None, "wort3"), factors.len()), (None, 1));
    assert_eq!((earned(Some(&synonyms), "hammerwerke"), factors.len()), (Some(1.0), 2));
}

// blueprint-test: S5.independent-reads-run-together
#[tokio::test]
async fn independent_reads_run_together() {
    let (app, store) = App::ready().await.watched().await;
    for (n, district) in [(0, "ML"), (1, "OQ"), (2, "SJ")] {
        list(&app.state, n + 1, &format!("c{n}"), "Hammerwerk", json!({ "district": district, "lng": 7 + n })).await;
    }
    // What each request has to do one after the other: words, then rows, then the whole page.
    for (request, steps) in [("q=hammerwerk&districts=ML&branch=25", 3), ("sort=distance&near=51,7&districts=ML", 2), ("near=51,7&districts=ML", 2), ("districts=ML", 1)] {
        join_all((0..4).map(|_| asked(&app, "find-companies", request))).await;
        store.all();
        store.delay(&["find", "aggregate", "distinct"], 100, 200).await;
        let from = Instant::now();
        let answer = asked(&app, "find-companies", request).await;
        let took = from.elapsed();
        store.heal().await;
        assert_eq!(answer["value"]["facets"].as_object().map(serde_json::Map::len), Some(2), "{answer}");
        let reads = store.all().iter().filter(|c| ["find", "aggregate", "distinct"].iter().any(|r| c.contains_key(r))).count();
        assert!(reads > steps, "{request}: {reads}");
        assert!(took < Duration::from_millis(200) * (steps as u32 + 1), "{request}: {took:?}, {steps} steps, {reads} reads");
    }
}
