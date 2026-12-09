use serde_json::json;

use crate::kit::App;
use crate::school::too_large_event;

// blueprint-test: R11-20.event-above-the-limit-of-the-store-is-413
#[tokio::test]
async fn event_above_the_limit_of_the_store_is_413() {
    let app = App::ready().await;
    let list = async |name: String| app.post("/listing/list-company", &json!({ "id": "a", "name": name, "email": "a@example.org" })).await;
    let refused = list("x".repeat(100_000)).await;
    assert_eq!((refused.status, refused.json()), (413, too_large_event()));
    assert_eq!((app.events().await.len(), list("x".to_owned()).await.status), (0, 200));
}
