use std::time::Duration;

use serde_json::{Value, json};

use crate::kit::{App, Proxy, answer, fresh, recorded};
use crate::kit_store::event_store_url;
use crate::mail::signed;

const LIST: &str = "/listing/list-company";

fn firm(id: Value) -> Value {
    json!({ "id": id, "name": "Firma", "email": "firma@example.org" })
}

// blueprint-test: R3-1.unsafe-create-id-never-reaches-the-store
// blueprint-test: R4-3.invalid-id-message-names-the-alphabet
#[tokio::test]
async fn unsafe_create_id_never_reaches_the_store() {
    let (mut settings, container) = fresh().await;
    let (proxy, url) = Proxy::before(event_store_url(&mut settings)).await;
    *event_store_url(&mut settings) = url;
    let app = App::on(settings, container).await;
    app.place().await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let before = proxy.sent();
    for id in ["a.1", "a~1", "..", "a:1"] {
        let refused = app.post(LIST, &firm(json!(id))).await;
        assert_eq!(refused.refusal(), (400, "INVALID_ID".to_owned()), "{id}");
        assert_eq!(refused.json()["message"], "The id may only hold ASCII letters, digits, underscore and hyphen");
    }
    assert_eq!(proxy.sent(), before, "the event store was called");
    let stored = app.post(LIST, &firm(json!("A-b_9"))).await;
    assert_eq!((stored.status, stored.json()["id"].clone()), (200, json!("A-b_9")));
    assert!(proxy.sent() > before, "the counter counts nothing");
}

// blueprint-test: R4-2.wrong-typed-id-on-a-create-is-invalid-id
#[tokio::test]
async fn wrong_typed_id_on_a_create_is_invalid_id() {
    let app = App::ready().await;
    for id in [json!(7), json!(true), json!({ "x": 1 }), Value::Null] {
        assert_eq!(app.post(LIST, &firm(id.clone())).await.refusal(), (400, "INVALID_ID".to_owned()), "{id}");
    }
    assert_eq!(app.events().await.len(), 0);
}

// blueprint-test: R4-2.absent-required-id-names-its-field
#[tokio::test]
async fn absent_required_id_names_its_field() {
    let app = App::ready().await;
    let refused = app.post(LIST, &json!({ "name": "Firma", "email": "f@example.org" })).await;
    assert_eq!(refused.refusal(), (400, "INVALID_INPUT".to_owned()));
    let issues = refused.json()["details"]["issues"].as_array().cloned().expect("issues");
    assert!(issues.iter().any(|i| i["path"] == json!(["data", "id"])), "{issues:?}");
    assert_eq!(app.events().await.len(), 0);
}

// blueprint-test: R4-5.empty-or-non-json-body-is-invalid-body
#[tokio::test]
async fn empty_or_non_json_body_is_invalid_body() {
    let app = App::ready().await;
    for body in ["", "firm("] {
        let refused = app.post_text(LIST, body, &[]).await;
        assert_eq!(refused.refusal(), (400, "INVALID_BODY".to_owned()), "{body}");
        assert_eq!(refused.json()["error"], "INVALID_INPUT");
        assert!(refused.json()["details"].get("issues").is_none());
    }
    assert_eq!(app.events().await.len(), 0);
}

// blueprint-test: R4-5.field-issues-name-their-path
#[tokio::test]
async fn field_issues_name_their_path() {
    let app = App::ready().await;
    for (body, paths) in [
        (json!({ "id": "m-1", "email": "f@example.org" }), json!([["data", "name"]])),
        (json!({}), json!([["data", "id"], ["data", "name"], ["data", "email"]])),
        (json!({ "id": "w-1", "name": 7, "email": "f@example.org" }), json!([["data", "name"]])),
    ] {
        let refused = app.post(LIST, &body).await;
        assert_eq!(refused.refusal(), (400, "INVALID_INPUT".to_owned()), "{body}");
        assert_eq!(refused.json()["error"], "INVALID_INPUT");
        let issues = refused.json()["details"]["issues"].clone();
        let got: Vec<Value> = issues.as_array().expect("issues").iter().map(|i| i["path"].clone()).collect();
        assert_eq!(Value::Array(got), paths, "{body}");
    }
    assert_eq!(app.events().await.len(), 0);
}

// blueprint-test: R4-6.correlation-header-order
#[tokio::test]
async fn correlation_header_order() {
    let app = App::ready().await;
    let all = [("x-correlation-id", "a"), ("x-request-id", "b"), ("request-id", "c")];
    for (from, want) in [(0, "a"), (1, "b"), (2, "c")] {
        let answer = app.post_text(LIST, &firm(json!(want)).to_string(), &all[from..]).await;
        assert_eq!((answer.status, answer.header("x-correlation-id")), (200, want));
    }
    let minted = app.post(LIST, &firm(json!("d"))).await;
    let id = minted.header("x-correlation-id");
    assert!(id.len() == 26 && id.chars().all(|c| c.is_ascii_digit() || (c.is_ascii_uppercase() && !"ILOU".contains(c))), "{id}");
}

// blueprint-test: R4-6.http-command-events-keep-the-correlation
#[tokio::test]
async fn http_command_events_keep_the_correlation() {
    let app = App::ready().await;
    assert_eq!(app.post_text(LIST, &firm(json!("c1")).to_string(), &[("x-correlation-id", "corr-1")]).await.status, 200);
    let events = app.events().await;
    assert_eq!((events.len(), &events[0].correlation), (1, &json!("corr-1")));
}

// blueprint-test: R4-6.webhook-command-carries-the-request-correlation
#[test]
fn webhook_command_carries_the_request_correlation() {
    // SAFETY: no other thread runs yet.
    unsafe { std::env::set_var("PSP_WEBHOOK_SECRET", "hook-secret") };
    tokio::runtime::Runtime::new().expect("a runtime").block_on(async {
        let app = App::ready().await;
        let body = json!({ "paymentId": "p1", "amount": 5 }).to_string();
        let taken = app.post_text("/hooks/psp/payment-settled", &body, &[("x-signature", &signed(body.as_bytes())), ("x-correlation-id", "hook-1")]).await;
        assert_eq!(taken.status, 200, "{}", taken.text);
        assert_eq!(app.events().await.last().expect("an event").correlation, "hook-1");
    });
}

// blueprint-test: R7-4.nul-in-a-text-is-refused-before-the-store
#[tokio::test]
async fn nul_in_a_text_is_refused_before_the_store() {
    let app = App::ready().await;
    let mut named = firm(json!("n1"));
    named["name"] = json!("Fir\0ma");
    let mut listed = firm(json!("n2"));
    listed["branchCodes"] = json!(["25\0.62"]);
    for body in [named, listed] {
        let refused = app.post(LIST, &body).await;
        assert_eq!(refused.refusal(), (400, "INVALID_INPUT".to_owned()), "{body}");
        assert_eq!(refused.json()["error"], "INVALID_INPUT");
    }
    assert_eq!(app.events().await.len(), 0);
}

// blueprint-test: R8-8.deep-body-is-invalid-input
#[tokio::test]
async fn deep_body_is_invalid_input() {
    let app = App::ready().await;
    let nested = |levels: usize| "[".repeat(levels) + &"]".repeat(levels);
    let body = |levels: usize| format!(r#"{{"id":"d{levels}","name":"Firma","email":"f@example.org","extra":{}}}"#, nested(levels - 1));
    let deepest = app.post_text(LIST, &body(100), &[]).await;
    assert_eq!(deepest.status, 200, "{}", deepest.text);
    let deep_id = format!(r#"{{"id":{},"name":"Firma","email":"f@example.org"}}"#, nested(50_000));
    for refused in [body(101), body(50_000), deep_id, nested(50_000)] {
        assert_eq!(app.post_text(LIST, &refused, &[]).await.refusal(), (400, "INVALID_INPUT".to_owned()), "{} bytes", refused.len());
    }
    assert_eq!(app.events().await.len(), 1);
}

// blueprint-test: S2-errors.unexpected-error-is-the-fixed-500
#[tokio::test]
async fn unexpected_error_is_the_fixed_500() {
    use axum::routing::get;
    let log = recorded();
    let app = App::ready().await;
    async fn fails() -> Result<(), crate::error::ApiError> {
        Err(crate::error::ApiError::internal("secret-text"))
    }
    async fn panics() {
        panic!("secret-text");
    }
    let routes = axum::Router::new().route("/fails", get(fails)).route("/panics", get(panics));
    let router = crate::served(routes, app.state.clone());
    for (n, path) in ["/fails", "/panics"].into_iter().enumerate() {
        let got = answer(router.clone(), axum::http::Request::get(path).body(axum::body::Body::empty()).expect("a request")).await;
        assert_eq!(got.status, 500);
        assert_eq!(got.text, r#"{"error":"INTERNAL_SERVER_ERROR","message":"Internal server error","details":{"errorCode":"INTERNAL_SERVER_ERROR"}}"#);
        let lines: Vec<String> = log.lines().into_iter().filter(|l| l.contains("critical=true") && l.contains("secret-text")).collect();
        assert_eq!(lines.len(), n + 1, "{path}: {:?}", log.lines());
    }
}
