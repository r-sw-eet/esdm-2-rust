use futures::FutureExt;
use serde_json::json;

use crate::kit::App;
use crate::school::too_large_event;
use crate::store::hook::before_append;

// blueprint-test: R11-20.event-above-the-limit-of-the-store-is-413
#[tokio::test]
async fn booking_above_the_limit_of_the_store_is_413() {
    let app = App::ready().await;
    let course = app.course(json!({})).await;
    let refused = app.book(&course, &"x".repeat(100_000), 1).await;
    assert_eq!((refused.status, refused.json()), (413, too_large_event()));
    assert_eq!(app.book(&course, "s1", 1).await.status, 200);
    assert_eq!(app.events().await.len(), 2);
}

#[tokio::test]
async fn boundary_key_above_the_limit_of_a_request_is_413() {
    let app = App::ready().await;
    let course = app.course(json!({})).await;
    let student = "x".repeat(1_000_000);
    // The query for the key is what the store refuses: nothing gets as far as the append.
    before_append(|_| async { panic!("an append") }.boxed());
    let refused = app.book(&course, &student, 1).await;
    assert_eq!((refused.status, refused.json()), (413, too_large_event()));
    assert_eq!(app.events().await.len(), 1);
}
