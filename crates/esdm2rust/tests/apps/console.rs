use axum::body::Body;
use axum::http::Request;
use serde_json::json;

use crate::READ_MODELS;
use crate::kit::App;

const INSIDE: &str = "CONSOLE_INSIDE";

/// Runs the test again as a process of its own, whose console switch has this value.
fn with_switch(test: &str, value: Option<&str>) {
    let mut run = std::process::Command::new(std::env::current_exe().expect("this test"));
    run.args(["--exact", test]).env(INSIDE, "1").env_remove("DEV_CONSOLE").envs(value.map(|v| ("DEV_CONSOLE", v)));
    let ended = run.output().expect("a run");
    assert!(ended.status.success(), "{value:?}: {}", String::from_utf8_lossy(&ended.stdout));
}

// blueprint-test: R9-7.console-routes-need-the-switch
#[tokio::test]
async fn console_routes_need_the_switch() {
    if std::env::var(INSIDE).is_err() {
        for value in [None, Some(""), Some("1"), Some("TRUE"), Some("true "), Some("true")] {
            with_switch("console::console_routes_need_the_switch", value);
        }
        return;
    }
    let on = std::env::var("DEV_CONSOLE").as_deref() == Ok("true");
    let app = App::ready().await;
    let mut got = Vec::new();
    for path in ["/_dev/catalog", "/_dev/bpmn", "/_dev/events", "/enrolment/list-courses"] {
        let answer = app.send(Request::get(path).header("origin", "http://elsewhere").body(Body::empty()).expect("a request")).await;
        got.push((answer.status, answer.header("access-control-allow-origin").to_owned()));
    }
    let (console, origin) = if on { (200, "*".to_owned()) } else { (404, String::new()) };
    assert_eq!(got, [console, console, console, 200].map(|status| (status, origin.clone())));
}

// blueprint-test: R10-16.unknown-path-has-the-envelope
#[tokio::test]
async fn unknown_path_has_the_envelope() {
    let app = App::ready().await;
    let mut answers = Vec::new();
    for path in ["/", "/nowhere/at-all", "/_dev/catalog", "/_dev/events", "/enrolment/open-course"] {
        answers.push((path, app.get(path).await));
    }
    answers.push(("POST", app.post("/enrolment/close-everything", &json!({ "id": "c1" })).await));
    for (path, answer) in answers {
        assert_eq!((answer.status, answer.header("content-type")), (404, "application/json"), "{path}");
        assert_eq!(answer.json(), json!({ "error": "NOT_FOUND", "message": "There is nothing at this path", "details": { "errorCode": "NOT_FOUND" } }), "{path}");
    }
}

// blueprint-test: R9-8.ready-once-the-worker-has-started
#[tokio::test]
async fn ready_once_the_worker_has_started() {
    let app = App::starting().await;
    let starting = || async {
        let answer = app.get("/health/ready").await;
        assert_eq!((answer.refusal(), answer.header("retry-after")), ((503, "STARTING".to_owned()), "1"));
    };
    starting().await;
    for model in READ_MODELS {
        crate::rows::upgrade(&app.state.db, model).await.expect("upgraded rows");
    }
    starting().await;
    app.place().await;
    let answer = app.get("/health/ready").await;
    assert_eq!((answer.status, answer.json()), (200, json!({ "ready": true })));
}
