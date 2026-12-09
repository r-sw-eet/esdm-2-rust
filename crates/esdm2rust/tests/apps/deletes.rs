use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use mongodb::bson::{Document, doc};
use serde_json::json;

use crate::AppState;
use crate::identity::read::{USERS, project_users};
use crate::kit::{App, Watched, aside, eventually, fact, store_fact};
use crate::kit_store::event_at;

async fn registered(state: &AppState, n: i64, email: &str) {
    let event = event_at(n, "accounts.user.registered", "/user/u1", json!({ "id": "u1", "email": email, "name": "Uwe" }));
    project_users(state.clone(), event).await.expect("a projection");
}

async fn removed(state: &AppState, n: i64) {
    project_users(state.clone(), event_at(n, "accounts.user.removed", "/user/u1", json!({ "id": "u1", "email": "one@x" }))).await.expect("a projection");
}

async fn email(state: &AppState) -> Option<String> {
    let row = USERS.rows(&state.db).find_one(doc! { "_id": "u1" }).await.expect("the read store");
    row.map(|row| row.get_str("email").expect("an email").to_owned())
}

// blueprint-test: R7-6.deleted-row-stays-deleted
#[tokio::test]
async fn deleted_row_stays_deleted() {
    let App { state, .. } = App::starting().await;
    registered(&state, 1, "one@x").await;
    assert_eq!(email(&state).await.as_deref(), Some("one@x"));
    removed(&state, 2).await;
    assert_eq!(email(&state).await, None);
    registered(&state, 1, "one@x").await;
    assert_eq!(email(&state).await, None);
    removed(&state, 2).await;
    assert_eq!(email(&state).await, None);
    let mut kept = Vec::new();
    for name in state.db.list_collection_names().await.expect("the collections") {
        let mut rows = state.db.collection::<Document>(&name).find(doc! {}).await.expect("the read store");
        while rows.advance().await.expect("a row") {
            kept.push(rows.deserialize_current().expect("a row"));
        }
    }
    let [memory] = kept.as_mut_slice() else { panic!("{kept:?}") };
    let at = chrono::DateTime::parse_from_rfc3339(memory.remove("at").expect("a time").as_str().expect("a text")).expect("a time");
    assert!((chrono::Utc::now() - at.to_utc()).num_seconds().abs() < 60);
    assert_eq!(*memory, doc! { "_id": "u1", "position": 2_i64 });
}

// blueprint-test: R7-6.newer-insert-writes-again
#[tokio::test]
async fn newer_insert_writes_again() {
    let App { state, .. } = App::starting().await;
    registered(&state, 1, "one@x").await;
    removed(&state, 2).await;
    registered(&state, 1, "one@x").await;
    removed(&state, 2).await;
    registered(&state, 3, "three@x").await;
    assert_eq!(email(&state).await.as_deref(), Some("three@x"));
    registered(&state, 1, "one@x").await;
    assert_eq!(email(&state).await.as_deref(), Some("three@x"));
}

// blueprint-test: R7-6.racing-delete-wins
#[tokio::test(flavor = "multi_thread")]
async fn racing_delete_wins() {
    let App { mut state, settings, .. } = App::starting().await;
    let own = state.clone();
    let raced = Arc::new(AtomicBool::new(false));
    let (once, at) = (raced.clone(), settings.clone());
    let tell = move |command: &str, _: &Document| {
        if command == "update" && !once.swap(true, Ordering::SeqCst) {
            let own = own.clone();
            aside(&at, |db| async move { removed(&AppState { db, ..own }, 2).await });
        }
    };
    state.db = Watched::at(&settings.mongo_url, &settings.mongo_db, tell).await.db;
    registered(&state, 1, "one@x").await;
    assert!(raced.load(Ordering::SeqCst));
    assert_eq!(email(&state).await, None);
}

// blueprint-test: R8-10.redelivered-insert-removes-a-leftover-row
#[tokio::test]
async fn redelivered_insert_removes_a_leftover_row() {
    let App { state, .. } = App::starting().await;
    removed(&state, 2).await;
    // A worker ended between its write of the insert and its second look at the deletes.
    USERS.rows(&state.db).insert_one(doc! { "_id": "u1", "id": "u1", "email": "one@x", "name": "Uwe", "_position": 1_i64 }).await.expect("a row");
    registered(&state, 1, "one@x").await;
    assert_eq!(email(&state).await, None);
}

// blueprint-test: R8-10.old-deletes-are-forgotten
#[tokio::test]
async fn old_deletes_are_forgotten() {
    let app = App::ready().await;
    for n in 0..3 {
        store_fact(&app.state.store, "/row/1", fact("test.row.a", json!({ "n": n })), Vec::new()).await.expect("stored");
    }
    let done = app.state.store.head().await.expect("a head").expect("events");
    app.state.db.collection::<Document>("subscriptions").update_one(doc! { "_id": "users_1" }, doc! { "$set": { "position": done } }).await.expect("a cursor");
    let ago = |minutes: i64| crate::process::iso(chrono::Utc::now() - chrono::TimeDelta::minutes(minutes));
    let deletes = USERS.deleted(&app.state.db);
    let day = 24 * 60;
    let kept = [doc! { "_id": "old", "position": done - 1, "at": ago(day + 1) }, doc! { "_id": "young", "position": done - 1, "at": ago(day - 10) }, doc! { "_id": "ahead", "position": done + 100, "at": ago(day + 1) }];
    deletes.insert_many(kept).await.expect("deletes");
    let tasks = crate::worker(&app.state).await.expect("a worker");
    eventually("two deletes are left", || async { deletes.count_documents(doc! {}).await.expect("a count") == 2 }).await;
    tasks.iter().for_each(tokio::task::JoinHandle::abort);
    assert_eq!(deletes.count_documents(doc! { "_id": "old" }).await.expect("a count"), 0);
}
