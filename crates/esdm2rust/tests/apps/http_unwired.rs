use serde_json::{Value, json};

use crate::external::{postbox_send_transactional_template, key_send_welcome_mail, on_send_welcome_mail};
use crate::failure::pauses;
use crate::kit::{App, eventually};

const ID: &str = "handler_send_welcome_mail_1";

fn names_the_call(error: &str) -> bool {
    ["not wired", "postbox", "send-transactional-template"].iter().all(|part| error.contains(part))
}

// blueprint-test: P0010.unwired-capability-fails-by-name
#[tokio::test]
async fn unwired_capability_fails_by_name() {
    let failed = postbox_send_transactional_template(&json!({ "email": "a@x" }), &Value::Null, None).await.expect_err("a failure");
    assert!(names_the_call(&failed.message), "{}", failed.message);
}

// blueprint-test: R7-11.unwired-handler-halts
#[tokio::test]
async fn unwired_handler_halts() {
    pauses::record();
    let app = App::ready().await;
    tokio::spawn(crate::projection::run(app.state.clone(), ID, on_send_welcome_mail, key_send_welcome_mail));
    let cursor = || async { crate::cursor::load(&app.state.db, ID).await.expect("a cursor") };
    let before = cursor().await;
    assert_eq!(app.post("/listing/list-company", &json!({ "id": "a", "name": "Firma", "email": "a@x" })).await.status, 200);
    let health = || async { app.get("/health").await };
    eventually("the halt", || async { health().await.json()["status"]["subscriptions"] == "HALTED" }).await;
    let health = health().await;
    let halted = health.json()["haltedSubscriptions"].clone();
    assert_eq!((health.status, halted.as_array().map(Vec::len), &halted[0]["id"]), (200, Some(1), &json!(ID)));
    let shown = app.state.subscriptions.all().await.expect("the status").iter().map(|s| s.entry()).find(|s| s["id"] == ID).expect("a subscription");
    assert_eq!(shown["attempts"], 3);
    assert!(shown["error"].as_str().is_some_and(names_the_call), "{shown}");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert_eq!(cursor().await, before);
}
