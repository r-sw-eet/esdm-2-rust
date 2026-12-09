use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use futures::TryStreamExt;
use mongodb::bson::{Document, doc};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use crate::AppState;
use crate::kit::{App, Watched, aside, asked, process, recorded};
use crate::kit_store::event_at;
use crate::listing::read::{COMPANIES, COMPANIES_TUNED, project_companies, project_companies_tuned};
use crate::rows::{Derived, ReadModel, upgrade};

const ROWS: usize = 1_250;

/// Rows as an older release left them: the columns, a position, and none of the derived fields.
fn older(count: usize) -> Vec<Document> {
    let row = |i: usize| {
        let id = format!("c{i:06}");
        doc! {
            "_id": &id, "id": &id, "slug": &id, "name": format!("Ziegelei {id}"), "city": "Olda", "district": "ML", "branchCodes": ["25"], "branchTitles": ["Lager"],
            "description": "Lohn", "lat": 51, "lng": 7, "listedOn": "2026-01-01", "_position": 1_i64,
        }
    };
    (0..count).map(row).collect()
}

async fn older_app(count: usize) -> App {
    let app = App::starting().await;
    COMPANIES.rows(&app.state.db).insert_many(older(count)).await.expect("rows");
    app
}

async fn lacking(state: &AppState) -> u64 {
    COMPANIES.rows(&state.db).count_documents(doc! { "_sort.name": { "$exists": false } }).await.expect("a count")
}

async fn mark(state: &AppState) -> Document {
    state.db.collection::<Document>("derived_fields").find_one(doc! { "_id": "rm_companies" }).await.expect("the read store").unwrap_or_default()
}

fn definition() -> &'static str {
    COMPANIES.derived.as_ref().expect("derived fields").definition
}

fn done(mark: &Document) -> bool {
    mark.get_str("definition") == Ok(definition()) && !mark.contains_key("upgrading")
}

// blueprint-test: R8-2.matching-mark-reads-no-rows
#[tokio::test]
async fn matching_mark_reads_no_rows() {
    let (app, store) = older_app(ROWS).await.watched().await;
    let whole = |rows: Vec<Document>| rows.iter().filter(|row| row.contains_key("name")).count();
    store.rows("rm_companies");
    upgrade(&app.state.db, &COMPANIES).await.expect("an upgrade");
    assert_eq!((whole(store.rows("rm_companies")), lacking(&app.state).await), (ROWS, 0));
    store.rows("rm_companies");
    upgrade(&app.state.db, &COMPANIES).await.expect("an upgrade");
    assert_eq!(whole(store.rows("rm_companies")), 0);
    assert!(done(&mark(&app.state).await));
}

// blueprint-test: R8-2.interrupted-upgrade-goes-on
#[tokio::test]
async fn interrupted_upgrade_goes_on() {
    let log = recorded();
    let (app, store) = older_app(ROWS).await.watched().await;
    // Two updates begin the mark, then each batch is one of rows and one of the progress.
    store.lose_after(2 + 2 * 2, &["update"]).await;
    upgrade(&app.state.db, &COMPANIES).await.expect_err("it passed");
    store.heal().await;
    assert_eq!(lacking(&app.state).await, 250);
    assert!(!mark(&app.state).await.contains_key("definition"));
    store.rows("rm_companies");
    upgrade(&app.state.db, &COMPANIES).await.expect("an upgrade");
    assert_eq!(store.rows("rm_companies").iter().filter(|row| row.contains_key("name")).count(), 250);
    assert_eq!(lacking(&app.state).await, 0);
    assert!(done(&mark(&app.state).await));
    let told = log.lines().iter().filter(|line| line.contains("INFO") && line.contains("rm_companies")).count();
    assert!(told > 1, "{:?}", log.lines());
}

// blueprint-test: R8-2.other-definition-is-upgraded
#[tokio::test]
async fn other_definition_is_upgraded() {
    let app = App::starting().await;
    let other = doc! { "_sort": { "name": "other" }, "_words": { "name": ["other"], "branchTitles": [], "city": [], "description": [] }, "_second": {} };
    let rows = older(3).into_iter().map(|mut row| { row.extend(other.clone()); row });
    COMPANIES.rows(&app.state.db).insert_many(rows).await.expect("rows");
    let begun = doc! { "_id": "rm_companies", "definition": "older", "upgrading": { "definition": "another", "after": "c000002" } };
    app.state.db.collection::<Document>("derived_fields").insert_one(begun).await.expect("a mark");
    app.place().await;
    assert_eq!(COMPANIES.rows(&app.state.db).count_documents(doc! { "_sort.name": "other" }).await.expect("a count"), 0);
    assert_eq!(asked(&app, "find-companies", "q=ziegelei").await["value"]["ids"], json!(["c000000", "c000001", "c000002"]));
    assert!(done(&mark(&app.state).await));
}

// blueprint-test: R8-2.row-written-meanwhile-is-kept
#[tokio::test(flavor = "multi_thread")]
async fn row_written_meanwhile_is_kept() {
    let mut app = older_app(3).await;
    let written = Arc::new(AtomicBool::new(false));
    let (once, own, settings) = (written.clone(), app.state.clone(), app.settings.clone());
    let tell = move |command: &str, sent: &Document| {
        if command == "update" && sent.get_str("update") == Ok("rm_companies") && !once.swap(true, Ordering::SeqCst) {
            let own = own.clone();
            aside(&settings, |db| async move {
                let mut data: Value = mongodb::bson::Bson::from(older(1).remove(0)).into_relaxed_extjson();
                data["name"] = json!("Hammerwerk");
                data.as_object_mut().expect("a row").retain(|field, _| !field.starts_with('_'));
                project_companies(AppState { db, ..own }, event_at(9, "directory.company.listed", "/company/c000000", data)).await.expect("a projection");
            });
        }
    };
    app.state.db = Watched::at(&app.settings.mongo_url, &app.settings.mongo_db, tell).await.db;
    upgrade(&app.state.db, &COMPANIES).await.expect("an upgrade");
    assert!(written.load(Ordering::SeqCst));
    let row = COMPANIES.rows(&app.state.db).find_one(doc! { "_id": "c000000" }).await.expect("the read store").expect("a row");
    assert_eq!((row.get_str("name"), row.get_i64("_position")), (Ok("Hammerwerk"), Ok(9)));
    assert_eq!(row.get_document("_words").expect("words").get_array("name"), Ok(&vec!["hammerwerk".into()]));
    assert!(row.get_document("_sort").expect("copies").get_str("name").expect("a copy").contains("hammerwerk"));
    assert_eq!(lacking(&app.state).await, 0);
}

// blueprint-test: R8-2.two-workers-upgrade-at-once
#[tokio::test]
async fn two_workers_upgrade_at_once() {
    let app = older_app(ROWS).await;
    let another = Watched::on(&app.settings).await;
    let (one, two) = tokio::join!(upgrade(&app.state.db, &COMPANIES), upgrade(&another.db, &COMPANIES));
    one.and(two).expect("two upgrades");
    assert_eq!(lacking(&app.state).await, 0);
    assert!(done(&mark(&app.state).await));
}

static DERIVED: AtomicUsize = AtomicUsize::new(0);

/// The companies, with a count of the rows whose fields were derived.
fn counted() -> ReadModel {
    let derived = COMPANIES.derived.as_ref().expect("derived fields");
    let of = |row: &Document| {
        DERIVED.fetch_add(1, Ordering::SeqCst);
        (COMPANIES.derived.as_ref().expect("derived fields").of)(row)
    };
    ReadModel { derived: Some(Derived { definition: derived.definition, of, settle: derived.settle }), ..COMPANIES }
}

// blueprint-test: R12-2.upgrade-of-large-rows-ends
#[tokio::test]
async fn upgrade_of_large_rows_ends() {
    let app = App::starting().await;
    let large: Vec<String> = (0..24_998).map(|i| format!("lagerplatz{i:05}")).collect();
    let rows = older(60).into_iter().enumerate().map(|(i, mut row)| { row.insert("description", format!("{} kennwort{i}", large.join(" "))); row });
    COMPANIES.rows(&app.state.db).insert_many(rows).await.expect("rows");
    let longest = Arc::new(std::sync::Mutex::new(Duration::ZERO));
    let seen = longest.clone();
    let turning = tokio::spawn(async move {
        loop {
            let from = std::time::Instant::now();
            tokio::time::sleep(Duration::from_millis(100)).await;
            let mut longest = seen.lock().expect("a time");
            *longest = from.elapsed().max(*longest);
        }
    });
    let first = Arc::new(AtomicUsize::new(0));
    let at_first = first.clone();
    let tell = move |command: &str, sent: &Document| {
        if command == "update" && sent.get_str("update") == Ok("rm_companies") {
            let _ = at_first.compare_exchange(0, DERIVED.load(Ordering::SeqCst), Ordering::SeqCst, Ordering::SeqCst);
        }
    };
    let store = Watched::at(&app.settings.mongo_url, &app.settings.mongo_db, tell).await;
    upgrade(&store.db, &counted()).await.expect("an upgrade");
    let first = first.load(Ordering::SeqCst);
    assert!((1..60).contains(&first) && DERIVED.load(Ordering::SeqCst) == 60, "{first} rows were derived before the first write");
    tokio::time::sleep(Duration::from_millis(200)).await;
    turning.abort();
    let size = [doc! { "$group": { "_id": null, "bytes": { "$sum": { "$bsonSize": "$_words" } } } }];
    let sizes: Vec<Document> = COMPANIES.rows(&app.state.db).aggregate(size).await.expect("a size").try_collect().await.expect("a size");
    assert!(crate::rows::number(sizes[0].get("bytes")) > Some(16 * 1_048_576), "{sizes:?}");
    assert_eq!(lacking(&app.state).await, 0);
    assert!(done(&mark(&app.state).await));
    app.place().await;
    assert_eq!(asked(&app, "find-companies", "q=kennwort59").await["value"]["ids"][0], json!("c000059"));
    // A worker with one thread ends itself when its loop stands still for so long.
    let longest = *longest.lock().expect("a time");
    assert!(longest < crate::app::STANDS_STILL, "{longest:?}");
}

// blueprint-test: R8-2.api-waits-for-the-mark
#[tokio::test]
async fn api_waits_for_the_mark() {
    let app = App::starting().await;
    let port = std::net::TcpListener::bind("127.0.0.1:0").expect("a port").local_addr().expect("an address").port();
    let _api = process(&app.settings, &[], &[("APP_ROLE", "api"), ("HTTP_PORT", &port.to_string()), ("OPS_HEARTBEAT", "/nowhere")]).kill_on_drop(true).spawn().expect("an api");
    let said = async |path: &str, method: &str| {
        let mut line = tokio::net::TcpStream::connect(("127.0.0.1", port)).await?;
        line.write_all(format!("{method} {path} HTTP/1.0\r\nhost: app\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{{}}").as_bytes()).await?;
        let mut answer = String::new();
        line.read_to_string(&mut answer).await.map(|_| answer)
    };
    crate::kit::eventually("the api listens", || async { said("/health", "GET").await.is_ok() }).await;
    let ask = async |path: &str, post: bool| {
        let answer = said(path, if post { "POST" } else { "GET" }).await.expect("an answer");
        let (head, text) = answer.split_once("\r\n\r\n").expect("a body");
        let status: u16 = head.split(' ').nth(1).and_then(|s| s.parse().ok()).expect("a status");
        (status, serde_json::from_str::<Value>(text).ok().and_then(|b| b["details"]["errorCode"].as_str().map(str::to_owned)))
    };
    let paths = [("/listing/find-companies?q=x", false), ("/listing/no-such-query", false), ("/listing/list-company", true), ("/_dev/catalog", false)];
    for path in ["/health", "/health/subscriptions"] {
        assert_ne!(ask(path, false).await.1.as_deref(), Some("STARTING"), "{path}");
    }
    for (path, post) in paths {
        assert_eq!(ask(path, post).await, (503, Some("STARTING".to_owned())), "{path}");
    }
    app.place().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(ask(paths[0].0, false).await.0, 200);
    for (path, post) in paths {
        assert_ne!(ask(path, post).await.0, 503, "{path}");
    }
}

/// What the read store holds of both read models, and what the app answers from it.
async fn state_of(app: &App) -> Value {
    let mut all = Vec::new();
    for model in [&COMPANIES, &COMPANIES_TUNED] {
        let rows: Vec<Document> = model.rows(&app.state.db).find(doc! {}).sort(doc! { "_id": 1 }).await.expect("rows").try_collect().await.expect("rows");
        let indexes: Vec<_> = model.rows(&app.state.db).list_indexes().await.expect("indexes").try_collect().await.expect("indexes");
        let mut keys: Vec<String> = indexes.iter().map(|i| i.keys.to_string()).collect();
        keys.sort();
        let vocabulary = crate::search_runtime::vocabulary_of(&app.state.db, model);
        let words: Vec<Document> = vocabulary.find(doc! { "_id": { "$type": "string" } }).sort(doc! { "_id": 1 }).await.expect("words").try_collect().await.expect("words");
        assert!(rows.len() == 3 && keys.len() > 1 && !words.is_empty());
        all.push(json!({ "rows": rows, "indexes": keys, "words": words }));
    }
    for (query, request, found) in [
        ("find-companies", "q=hammerwerk", 1),
        ("find-companies", "q=glasblaser", 1),
        ("find-companies", "q=ziegelei", 1),
        ("find-companies", "sort=name", 3),
        ("find-companies-tuned", "q=ziegeleien", 1),
    ] {
        let answer = app.get(&format!("/listing/{query}?{request}")).await.json();
        assert_eq!(answer["total"], found, "{request}");
        all.push(answer);
    }
    json!(all)
}

// blueprint-test: R7-7.older-rows-are-upgraded-at-boot
#[tokio::test]
async fn older_rows_are_upgraded_at_boot() {
    let app = App::ready().await;
    for (i, name) in ["Ziegelei", "Hammerwerk", "Glasbläser"].iter().enumerate() {
        let id = format!("c{i}");
        let data = json!({
            "id": id, "slug": id, "name": name, "city": "Olda", "district": "ML", "branchCodes": ["25"], "branchTitles": ["Lager"], "description": "Lohn",
            "lat": 51, "lng": 7, "listedOn": "2026-01-01",
        });
        let event = || event_at(i as i64 + 1, "directory.company.listed", &format!("/company/{id}"), data.clone());
        project_companies(app.state.clone(), event()).await.expect("a projection");
        project_companies_tuned(app.state.clone(), event()).await.expect("a projection");
    }
    let before = state_of(&app).await;
    for model in [&COMPANIES, &COMPANIES_TUNED] {
        let rows = model.rows(&app.state.db);
        rows.update_many(doc! {}, doc! { "$unset": { "_sort": "", "_words": "", "_second": "" } }).await.expect("rows");
        let row = rows.find_one(doc! {}).await.expect("the read store").expect("a row");
        assert_eq!(row.keys().filter(|k| k.starts_with('_')).collect::<Vec<_>>(), ["_id", "_position"]);
        rows.drop_indexes().await.expect("no indexes");
        crate::search_runtime::vocabulary_of(&app.state.db, model).drop().await.expect("no words");
    }
    app.state.db.collection::<Document>("derived_fields").drop().await.expect("no marks");
    let boot = async || {
        let (app, store) = App::on(app.settings.clone(), None).await.watched().await;
        crate::indexes(&app.state).await.expect("the indexes");
        app.place().await;
        (app, store)
    };
    let (first, _) = boot().await;
    assert_eq!(state_of(&first).await, before);
    let (second, store) = boot().await;
    let writes: Vec<String> = store.all().iter().filter_map(|c| ["insert", "update", "delete", "findAndModify"].iter().find_map(|w| c.get_str(w).ok().map(str::to_owned))).collect();
    assert!(!writes.iter().any(|name| name.starts_with("rm_")), "{writes:?}");
    assert_eq!(state_of(&second).await, before);
}
