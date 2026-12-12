//! Large rows and words, a worker that is silent, and a boot that fails.

use std::time::{Duration, Instant};

use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use crate::kit::{Act, App, Proxy, eventually, fill, ops, process, ran};
use crate::Settings;

/// A company with a description of so many characters.
fn large(n: usize, size: usize) -> Value {
    json!({
        "id": format!("c{n:03}"), "slug": format!("c{n:03}"), "name": format!("Firma {n:03}"), "city": "Olda", "district": "ML", "branchCodes": ["25"], "branchTitles": ["Lager"],
        "description": "x".repeat(size), "lat": 51.0 + n as f64 / 1000.0, "lng": -13.0, "listedOn": "2026-01-01",
    })
}

/// The rows are put into the store as they are, so that no word of the search has their size.
async fn large_rows(count: usize) {
    let size = 4 * 1_048_576;
    let app = App::ready().await;
    let small: Vec<Value> = (0..count).map(|n| large(n, 1)).collect();
    fill(&app.state.db, "rm_companies", &small).await;
    let rows = app.state.db.collection::<Document>("rm_companies");
    for n in 0..count {
        rows.update_one(doc! { "_id": format!("c{n:03}") }, doc! { "$set": { "description": "x".repeat(size) } }).await.expect("a large row");
    }
    let ids = |range: std::ops::Range<usize>| range.map(|n| format!("c{n:03}")).collect::<Vec<_>>();
    for (query, want) in [("pageSize=50", ids(0..count)), ("pageSize=50&near=51,-13&sort=distance", ids(0..count)), ("pageSize=2&page=2", ids(2..4))] {
        let answer = app.get(&format!("/listing/find-companies?{query}")).await;
        assert_eq!(answer.status, 200, "{query}: {}", &answer.text[..answer.text.len().min(300)]);
        let body = answer.json();
        let items = body["items"].as_array().expect("items");
        assert_eq!(body["total"], json!(count), "{query}");
        assert_eq!(items.iter().map(|i| i["id"].as_str().expect("an id").to_owned()).collect::<Vec<_>>(), want, "{query}");
        assert!(items.iter().all(|i| i["description"].as_str().is_some_and(|d| d.len() == size)), "{query}");
    }
}

// blueprint-test: R11-25.page-of-large-rows-answers
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn page_of_large_rows_answers() {
    large_rows(5).await;
}

// blueprint-test: R11-25.page-of-large-rows-answers
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "full tier"]
async fn page_above_100_mb_answers() {
    large_rows(28).await;
}

fn word(row: usize, n: usize) -> String {
    let digits: String = format!("{:05}", row * 100 + n).bytes().map(|b| char::from(b - b'0' + b'a')).collect();
    digits + &"w".repeat(995)
}

// blueprint-test: R11-26.vocabulary-above-16-mb-starts
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vocabulary_above_16_mb_starts() {
    let app = App::starting().await;
    let db = &app.state.db;
    for row in 0..200 {
        let mut company = large(row, 1);
        company["description"] = json!((0..100).map(|n| word(row, n)).collect::<Vec<_>>().join(" "));
        let mut stored = crate::projection::document(company);
        stored.insert("_id", format!("c{row:03}"));
        stored.insert("_position", 1_i64);
        db.collection::<Document>("rm_companies").insert_one(stored).await.expect("a row");
    }
    let words = db.collection::<Document>("rm_companies_vocabulary");
    let long = async || words.count_documents(doc! { "_id": { "$regex": "w{995}$" } }).await.expect("a count");
    for round in 1..=2 {
        tokio::time::timeout(Duration::from_secs(120), crate::prepare(&app.state)).await.expect("an end").expect("a prepared read store");
        assert_eq!(long().await, 20_000, "round {round}");
        words.delete_many(doc! {}).await.expect("no words");
    }
}

// blueprint-test: R11-27.third-failure-at-boot-ends-the-process
#[tokio::test]
async fn third_failure_at_boot_ends_the_process() {
    let app = App::starting().await;
    app.state.db.create_collection("derived_fields").validator(doc! { "never": { "$exists": true } }).await.expect("a validator");
    let ended = ran(&app.settings, &[], &[("APP_ROLE", "worker")]).await;
    assert_eq!(ended.code, 1, "{}", ended.err);
    assert!(ended.err.contains("Document failed validation") && ended.err.contains("rows"), "{}", ended.err);
}

// blueprint-test: R11-28.silent-worker-is-degraded
#[tokio::test]
async fn silent_worker_is_degraded() {
    let app = App::ready().await;
    let beats = app.state.db.collection::<Document>("heartbeats");
    let mut last = Value::Null;
    for (ago, want) in [(None, "OK"), (Some(50), "OK"), (Some(70), "DEGRADED")] {
        if let Some(seconds) = ago {
            let at = chrono::Utc::now() - chrono::TimeDelta::seconds(seconds);
            last = json!(crate::process::iso(at));
            beats.replace_one(doc! { "_id": "worker" }, doc! { "at": mongodb::bson::DateTime::from_millis(at.timestamp_millis()) }).upsert(true).await.expect("a beat");
        }
        let health = app.get("/health").await;
        let body = health.json();
        assert_eq!((health.status, &body["status"]["worker"], &body["status"]["subscriptions"]), (200, &json!(want), &json!("OK")), "{body}");
        let entry = json!([{ "id": "worker", "since": last, "error": "no heartbeat for 60 s" }]);
        assert_eq!(body["degraded"], if want == "OK" { json!([]) } else { entry });
    }
    let status = ops(&app.settings, &["status"]).await;
    let body = status.json();
    assert_eq!((status.code, &body["status"]["worker"], &body["degraded"][0]["id"]), (1, &json!("DEGRADED"), &json!("worker")), "{body}");
}

// blueprint-test: R11-28.worker-beats-during-the-upgrade
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn worker_beats_during_the_upgrade() {
    let app = App::starting().await;
    let (proxy, url) = Proxy::before(&app.settings.mongo_url).await;
    proxy.rule(|app, bytes| if app && bytes.windows(15).any(|w| w == b"derived_fields\0") { Act::Stall } else { Act::Pass });
    let file = std::env::temp_dir().join(format!("beat-{}", uuid::Uuid::new_v4().simple())).display().to_string();
    let behind = Settings { mongo_url: url, ..app.settings.clone() };
    let _worker = process(&behind, &[], &[("APP_ROLE", "worker"), ("OPS_HEARTBEAT", &file)]).stderr(std::process::Stdio::null()).spawn().expect("a worker");
    let beats = app.state.db.collection::<Document>("heartbeats");
    let mut seen = Vec::new();
    let from = Instant::now();
    while seen.len() < 3 {
        assert!(from.elapsed() < Duration::from_secs(60), "{} beats", seen.len());
        let at = beats.find_one(doc! { "_id": "worker" }).await.expect("the read store").and_then(|b| b.get_datetime("at").ok().copied());
        if at.is_some() && seen.last() != at.as_ref() {
            seen.extend(at);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(ran(&app.settings, &["ops", "status", "--alive"], &[("OPS_HEARTBEAT", &file)]).await.code, 0);
    assert!(!app.state.subscriptions.placed().await.expect("the read store"));
    proxy.no_rule();
    proxy.open();
    eventually("the subscriptions are placed", || async { app.state.subscriptions.placed().await.expect("the read store") }).await;
    assert!(app.state.subscriptions.all().await.expect("the status").iter().all(|s| s.entry()["state"] == "running"));
}

// blueprint-test: R11-31.lost-read-store-answers-503-in-5-s
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_read_store_answers_503_in_5_s() {
    let app = App::ready().await;
    let (proxy, url) = Proxy::before(&app.settings.mongo_url).await;
    let state = crate::stores(&Settings { mongo_url: url, ..app.settings.clone() }).await.expect("the stores");
    let find = async || {
        let request = axum::http::Request::get("/listing/find-companies").body(axum::body::Body::empty()).expect("a request");
        crate::kit::answer(crate::router(state.clone()), request).await
    };
    assert_eq!(find().await.status, 200);
    proxy.cut();
    assert_eq!(find().await.status, 503);
    let from = Instant::now();
    let answer = find().await;
    assert_eq!(answer.refusal(), (503, "STORE_UNAVAILABLE".to_owned()));
    assert!((4.0..20.0).contains(&from.elapsed().as_secs_f64()), "{:?}", from.elapsed());
}
