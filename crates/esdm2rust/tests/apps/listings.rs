use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use crate::AppState;
use crate::kit::{App, Watched, aside, asked, check, fill, load, parameter, read_model, report, same, text, value};
use crate::kit_store::event_at;
use crate::listing::read::{COMPANIES, project_companies};

fn company(id: &str, over: Value) -> Value {
    let mut row = json!({ "id": id, "slug": id, "name": format!("Firma {id}"), "district": "ML", "branchCodes": [], "listedOn": "2026-01-01" });
    row.as_object_mut().expect("a row").extend(over.as_object().expect("fields").clone());
    row
}

async fn listed(state: &AppState, n: i64, id: &str, over: Value) {
    project_companies(state.clone(), event_at(n, "directory.company.listed", &format!("/company/{id}"), company(id, over))).await.expect("a projection");
}

async fn renamed(state: &AppState, n: i64, id: &str, name: &str) {
    project_companies(state.clone(), event_at(n, "directory.company.renamed", &format!("/company/{id}"), json!({ "id": id, "name": name }))).await.expect("a projection");
}

/// The answer of a list as 0008 states it, worked out over all rows.
fn scan(rows: &[Value], request: &str, sort: &str, size: usize) -> Value {
    let given: Vec<(String, String)> = url::form_urlencoded::parse(request.as_bytes()).into_owned().collect();
    let list = |name: &str| given.iter().filter(|(k, _)| k == name).map(|(_, v)| json!(v)).collect::<Vec<_>>();
    let (districts, branches, branch) = (list("districts"), list("branches"), list("branch"));
    let codes = |row: &Value| row["branchCodes"].as_array().expect("codes").clone();
    let admits = |row: &&Value| {
        (districts.is_empty() || districts.contains(&row["district"]))
            && (branch.is_empty() || codes(row).contains(&branch[0]))
            && (branches.is_empty() || codes(row).iter().any(|c| branches.contains(c)))
    };
    let mut hits: Vec<&Value> = rows.iter().filter(admits).collect();
    let sort = parameter(request, "sort").unwrap_or_else(|| sort.to_owned());
    let name = |row: &Value| (crate::text_runtime::sort_copy(text(row, "name")), text(row, "name").to_owned());
    hits.sort_by(|a, b| {
        let first = match sort.as_str() {
            "name" => name(a).cmp(&name(b)),
            "-listedOn" => text(b, "listedOn").cmp(text(a, "listedOn")),
            _ => std::cmp::Ordering::Equal,
        };
        first.then_with(|| text(a, "id").cmp(text(b, "id")))
    });
    let ids: Value = hits.iter().map(|row| row["id"].clone()).collect();
    value(json!({ "ids": crate::kit::page_of(&ids, request, size), "total": hits.len() }))
}

// blueprint-test: V.parse-params
#[test]
fn v_parse_params() {
    let suite = load("parse-params", &["query", "parameters", "raw"], &["error", "errorCode", "query", "parameter"]);
    check("parse-params", &suite.cases, |c| match crate::query_runtime::parse_params(text(&c.input, "query"), &c.input["parameters"], Some(text(&c.input, "raw"))) {
        Ok(params) => value(params),
        Err(refused) => {
            let body = refused.to_http().1;
            let details = &body["details"];
            json!({ "error": body["error"], "errorCode": details["errorCode"], "query": details["query"], "parameter": details["parameter"] })
        }
    });
}

// blueprint-test: V.list
#[tokio::test]
async fn v_list() {
    let suite = load("list", &["query", "rows", "request"], &["error", "errorCode", "query", "parameter"]);
    let app = App::ready().await;
    let mut answers = Vec::new();
    for case in &suite.cases {
        fill(&app.state.db, "rm_companies", suite.data[text(&case.input, "rows")].as_array().expect("rows")).await;
        answers.push(asked(&app, text(&case.input, "query"), text(&case.input, "request")).await);
    }
    let mut answers = answers.into_iter();
    check("list", &suite.cases, |_| answers.next().expect("an answer"));
}

// blueprint-test: R3-7.query-refusals-name-code-query-and-parameter
#[tokio::test]
async fn query_refusals_name_code_query_and_parameter() {
    let app = App::ready().await;
    for (request, code, parameter) in [("page=two", "INVALID_PARAMETER", "page"), ("district=ML", "UNKNOWN_PARAMETER", "district")] {
        let answer = app.get(&format!("/listing/find-companies?{request}")).await;
        let body = answer.json();
        assert_eq!((answer.status, &body["error"]), (400, &json!("INVALID_INPUT")));
        assert!(!text(&body, "message").is_empty());
        assert_eq!(body["details"], json!({ "errorCode": code, "query": "find-companies", "parameter": parameter }));
    }
}

#[tokio::test]
async fn refusals_say_what_a_parameter_must_be() {
    let app = App::ready().await;
    for (request, said) in [("pageSize=51", "pageSize must be at most 50"), ("page=0", "page must be at least 1"), ("page=two", "page must be an integer")] {
        assert_eq!(app.get(&format!("/listing/find-companies?{request}")).await.json()["message"], said);
    }
}

// blueprint-test: S3-rows.list-is-filtered-and-cut-in-the-store
#[tokio::test]
async fn list_is_filtered_and_cut_in_the_store() {
    let (app, store) = App::ready().await.watched().await;
    let codes = |i: usize| if i % 40 == 7 { json!(["X", "Y"]) } else if i.is_multiple_of(5) { json!(["Y"]) } else { json!(["Z"]) };
    let rows: Vec<Value> = (0..200).map(|i| company(&format!("c{i:03}"), json!({ "district": (["ML", "SP", "OQ"][i % 3]), "branchCodes": codes(i) }))).collect();
    fill(&app.state.db, "rm_companies", &rows).await;
    for (request, total, left) in [("branch=X", 5, 5), ("branches=X&branches=Y", 45, 15), ("branches=X&branches=Y&districts=ML&page=2", 15, 0), ("page=2", 200, 15)] {
        store.rows("rm_companies");
        let answer = asked(&app, "find-companies", request).await;
        assert_eq!(answer, scan(&rows, request, "name", 15), "{request}");
        assert_eq!((&answer["value"]["total"], store.rows("rm_companies").len()), (&json!(total), left), "{request}");
    }
}

// blueprint-test: S3-rows.list-answers-like-a-scan-for-every-combination
#[tokio::test]
#[ignore = "full tier"]
async fn list_answers_like_a_scan_for_every_combination() {
    let data = load("list", &["query", "rows", "request"], &["error", "errorCode", "query", "parameter"]).data;
    let app = App::ready().await;
    let given = |name: &str, values: &[&str]| std::iter::once(String::new()).chain(values.iter().map(|v| format!("{name}={v}"))).collect::<Vec<_>>();
    let districts = given("districts", &["ML", "SP&districts=OQ", "XX"]);
    let product = |lists: &[Vec<String>]| {
        lists.iter().fold(vec![String::new()], |all, list| all.iter().flat_map(|head| list.iter().map(move |part| crate::kit::joined(&[head, part]))).collect())
    };
    let finds = product(&[
        districts.clone(),
        given("branch", &["CT-1", "CT-3", "nothing"]),
        given("branches", &["CT-1", "CT-2&branches=CT-3"]),
        given("sort", &["name", "-listedOn"]),
        given("page", &["1", "2", "5"]),
        given("pageSize", &["1", "3", "50"]),
    ]);
    let maps = product(&[districts, given("pageSize", &["1", "7", "5000"])]);
    let (mut failures, mut asks) = (Vec::new(), 0);
    for (name, rows) in data.as_object().expect("rows") {
        let rows = rows.as_array().expect("rows");
        fill(&app.state.db, "rm_companies", rows).await;
        for (query, requests, sort, size) in [("find-companies", &finds, "name", 15), ("map-companies", &maps, "", 5000)] {
            for request in requests {
                let (got, want) = (asked(&app, query, request).await, scan(rows, request, sort, size));
                asks += 1;
                if !same(&got, &want) {
                    failures.push(format!("{name} {query} {request}: got {got}, want {want}"));
                }
            }
        }
        for row in rows {
            let one = app.get(&format!("/listing/get-company-by-slug?slug={}", url::form_urlencoded::byte_serialize(text(row, "slug").as_bytes()).collect::<String>())).await.json();
            if !same(&one, &json!({ "items": [row], "total": 1 })) {
                failures.push(format!("{name} {row}: {one}"));
            }
        }
    }
    report("list", &failures, asks);
    assert_eq!(asks, 3 * (4 * 4 * 3 * 3 * 4 * 4 + 4 * 4));
}

// blueprint-test: S3-rows.page-and-total-are-one-read
#[tokio::test(flavor = "multi_thread")]
async fn page_and_total_are_one_read() {
    let mut app = App::ready().await;
    let rows: Vec<Value> = (0..5).map(|i| company(&format!("c{i}"), json!({}))).collect();
    fill(&app.state.db, "rm_companies", &rows).await;
    let count = Arc::new(AtomicI64::new(5));
    let (next, settings) = (count.clone(), app.settings.clone());
    // A row arrives before every read of the rows, so two reads never see the same ones.
    let tell = move |command: &str, sent: &Document| {
        if sent.get_str(command) == Ok("rm_companies") {
            let n = next.fetch_add(1, Ordering::SeqCst);
            aside(&settings, move |db| async move {
                let mut row = crate::projection::document(company(&format!("c{n}"), json!({})));
                row.insert("_id", format!("c{n}"));
                COMPANIES.rows(&db).insert_one(row).await.expect("a row");
            });
        }
    };
    app.state.db = Watched::at(&app.settings.mongo_url, &app.settings.mongo_db, tell).await.db;
    for _ in 0..20 {
        let answer = asked(&app, "find-companies", "pageSize=50").await;
        assert_eq!(json!(answer["value"]["ids"].as_array().expect("ids").len()), answer["value"]["total"]);
    }
    assert!(count.load(Ordering::SeqCst) >= 25);
}

// blueprint-test: S3-rows.row-without-position-takes-the-next-event
#[tokio::test]
async fn row_without_position_takes_the_next_event() {
    let app = App::ready().await;
    fill(&app.state.db, "rm_companies", &[company("c1", json!({}))]).await;
    let rows = COMPANIES.rows(&app.state.db);
    rows.update_one(doc! {}, doc! { "$unset": { "_position": "" } }).await.expect("a row");
    renamed(&app.state, 4, "c1", "Neu").await;
    let row = rows.find_one(doc! { "_id": "c1" }).await.expect("the read store").expect("a row");
    assert_eq!((row.get_str("name"), row.get_i64("_position")), (Ok("Neu"), Ok(4)));
    assert_eq!(rows.count_documents(doc! {}).await.expect("a count"), 1);
}

// blueprint-test: P1001-2.row-keeps-its-newest-position
#[tokio::test]
async fn row_keeps_its_newest_position() {
    let app = App::ready().await;
    let state = &app.state;
    listed(state, 5, "c1", json!({ "name": "Neu" })).await;
    let row = || async { COMPANIES.rows(&state.db).find_one(doc! {}).await.expect("the read store").expect("a row") };
    let before = row().await;
    assert_eq!((before.get_str("name"), before.get_i64("_position")), (Ok("Neu"), Ok(5)));
    listed(state, 3, "c1", json!({ "name": "Alt" })).await;
    assert_eq!(row().await, before);
    renamed(state, 3, "c1", "Alt").await;
    assert_eq!(row().await, before);
    crate::rows::delete(&state.db, &COMPANIES, "c1".into(), 3).await.expect("a delete");
    assert_eq!(row().await, before);
}

// blueprint-test: R10-23.parameter-name-is-plain-text
#[tokio::test]
async fn parameter_name_is_plain_text() {
    let app = App::ready().await;
    for name in ["__proto__", "constructor", "branch[]", "branch[$ne]", "branch.x", "$where", ""] {
        let request: String = url::form_urlencoded::Serializer::new(String::new()).append_pair(name, "1").finish();
        let refused = app.get(&format!("/listing/find-companies?{request}")).await;
        assert_eq!((refused.refusal(), &refused.json()["details"]["parameter"]), ((400, "UNKNOWN_PARAMETER".to_owned()), &json!(name)));
    }
}
