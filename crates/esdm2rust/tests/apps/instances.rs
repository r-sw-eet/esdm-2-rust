use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::FutureExt;
use serde_json::{Value, json};

use crate::dcb;
use crate::kit::{App, Answer, fact, store_fact, text};
use crate::store::hook::before_append;
use crate::store::{AppendError, Store};

const REGISTERED: &str = "accounts.user.registered";

async fn register(app: &App, email: &str) -> Answer {
    app.post("/identity/register-user", &json!({ "email": email, "name": "N" })).await
}

async fn registered(store: &Store, id: &str, email: &str) {
    store_fact(store, &format!("/user/{id}"), fact(REGISTERED, json!({ "id": id, "email": email, "name": "R", "status": "active" })), Vec::new()).await.expect("a rival");
}

async fn removed(store: &Store, id: &str, email: &str) {
    store_fact(store, &format!("/user/{id}"), fact("accounts.user.removed", json!({ "id": id, "email": email, "status": "removed" })), Vec::new()).await.expect("a rival");
}

/// A rival takes the address and frees it again before each of the first `times` writes; how many writes there were.
fn rivals(app: &App, times: usize) -> Arc<AtomicUsize> {
    let tries = Arc::new(AtomicUsize::new(0));
    let (seen, store, inside) = (tries.clone(), app.state.store.clone(), Arc::new(AtomicBool::new(false)));
    before_append(move |_| {
        let (seen, store, inside) = (seen.clone(), store.clone(), inside.clone());
        async move {
            if inside.swap(true, Ordering::SeqCst) {
                return;
            }
            let n = seen.fetch_add(1, Ordering::SeqCst);
            if n < times {
                registered(&store, &format!("r{n}"), "a@x").await;
                removed(&store, &format!("r{n}"), "a@x").await;
            }
            inside.store(false, Ordering::SeqCst);
        }
        .boxed()
    });
    tries
}

/// The users the app registered itself.
async fn own(app: &App) -> usize {
    app.events().await.iter().filter(|e| e.ty == REGISTERED && e.correlation != json!("corr")).count()
}

// blueprint-test: R10-15.every-character-of-a-key-is-data
#[tokio::test]
async fn every_character_of_a_key_is_data() {
    let app = App::ready().await;
    assert_eq!(register(&app, "first@x").await.status, 200);
    let keys = [
        "a\" || true || \"@x", "a\\@x", "a\\\"@x", "a\\\\\"@x", "a'@x", "a\n@x", "a\r@x", "a\t@x", "a\u{1}@x", "a\u{8}\u{c}@x", "a\\n@x", "a\\u0041@x", "aA@x", "a${x}%_@x",
        "\u{fc}@x", "u\u{308}@x", "😀@x", "a\u{2028}@x", "a{x}@x",
    ];
    for key in keys {
        assert_eq!(register(&app, key).await.status, 200, "{key:?}");
        assert_eq!(register(&app, key).await.refusal(), (409, "INVARIANT_VIOLATION".to_owned()), "{key:?}");
    }
    let stored: Vec<_> = app.events().await.into_iter().skip(1).map(|e| e.data["email"].clone()).collect();
    assert_eq!(stored, keys.map(|key| json!(key)));
}

// blueprint-test: S3-boundary.guard-reads-only-its-instance
#[tokio::test]
async fn guard_reads_only_its_instance() {
    let app = App::ready().await;
    let store = &app.state.store;
    while store.head().await.expect("the head").unwrap_or(-1) != 8 {
        store_fact(store, "/none/0", fact("test.row.none", json!({})), Vec::new()).await.expect("an event");
    }
    registered(store, "old", "old@x").await;
    removed(store, "old", "old@x").await;
    for (i, (email, case)) in [("a@x", "own"), ("old@x", "older"), ("a1@x", "other"), ("a2@x", "type")].iter().enumerate() {
        let (id, head) = (format!("g{i}"), store.head().await.expect("the head").expect("events"));
        let data = json!({ "id": id, "email": email, "name": "G", "status": "active" });
        let conditions = dcb::guard(store, "register-user", &[fact(REGISTERED, data.clone())], &crate::write::Rules::default()).await.expect("a free address").0;
        match *case {
            "own" => registered(store, "x1", "a@x").await,
            "other" => registered(store, "x2", "b@x").await,
            "type" => store_fact(store, "/row/1", fact("test.row.a", json!({ "email": "a2@x" })), Vec::new()).await.expect("an event"),
            _ => {}
        }
        let stored = store_fact(store, &format!("/user/{id}"), fact(REGISTERED, data), conditions.into_iter().collect()).await;
        match stored {
            Err(AppendError::PreconditionFailed(_)) => assert_eq!(*case, "own"),
            other => assert!(other.is_ok() && *case != "own", "{case} at {head}"),
        }
    }
}

// blueprint-test: S3-boundary.changed-boundary-is-read-again
#[tokio::test]
async fn changed_boundary_is_read_again() {
    let app = App::ready().await;
    let tries = rivals(&app, 1);
    let answer = register(&app, "a@x").await;
    assert_eq!((answer.status, tries.load(Ordering::SeqCst), own(&app).await), (200, 2, 1), "{}", answer.text);
}

// blueprint-test: R10-11.sixteen-lost-races-name-the-boundary
#[tokio::test]
async fn sixteen_lost_races_name_the_boundary() {
    let app = App::ready().await;
    let tries = rivals(&app, 100);
    let answer = register(&app, "a@x").await;
    let body: Value = answer.json();
    assert_eq!((answer.status, text(&body, "message")), (409, "register-user lost 16 concurrent writes on one-user-per-email"), "{body}");
    assert_eq!(body["details"], json!({ "errorCode": "CONCURRENT_WRITE", "command": "register-user", "boundary": "one-user-per-email" }));
    assert_eq!((tries.load(Ordering::SeqCst), own(&app).await), (16, 0));
}
