use serde_json::json;

use crate::kit::{App, eventually, fact, ops, store_fact};
use crate::policies::{key_note_on_task, on_note_on_task};

const ID: &str = "policy_note_on_task_1";

// blueprint-test: P1002-7.policy-without-read-models-has-a-cursor
#[tokio::test]
async fn policy_without_read_models_has_a_cursor() {
    let app = App::starting().await;
    let add = async |id: &str| store_fact(&app.state.store, &format!("/task/{id}"), fact("lab.task.task-added", json!({ "id": id })), Vec::new()).await.expect("a task");
    let cursor = async || crate::cursor::load(&app.state.db, ID).await.expect("a cursor");
    add("t0").await;
    app.place().await;
    let head = app.state.store.head().await.expect("the head");
    assert!(head.is_some());
    assert_eq!(cursor().await, head);
    tokio::spawn(crate::projection::run(app.state.clone(), ID, on_note_on_task, key_note_on_task));
    add("t1").await;
    let notes = async || app.events().await.into_iter().filter(|e| e.ty == "lab.note.note-written").collect::<Vec<_>>();
    eventually("the cursor passes the note", || async { cursor().await > head.map(|h| h + 1) }).await;
    let notes: Vec<_> = notes().await.into_iter().map(|n| (n.subject, n.causation.as_str().and_then(|c| c.split(':').next()).map(str::to_owned))).collect();
    assert_eq!(notes, [("/note/t1".to_owned(), Some(ID.to_owned()))]);
    let listed = ops(&app.settings, &["status"]).await.json()["subscriptions"].clone();
    assert_eq!(listed.as_array().expect("subscriptions").iter().map(|s| s["id"].clone()).collect::<Vec<_>>(), [ID]);
}
