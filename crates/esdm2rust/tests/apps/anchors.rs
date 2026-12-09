use mongodb::bson::doc;
use serde_json::json;

use crate::identity::read::{project_names, project_removals, project_users};
use crate::kit::{App, read_model};
use crate::kit_store::event_at;

// blueprint-test: R7-1.rows-follow-anchor-and-delete
#[tokio::test]
async fn rows_follow_anchor_and_delete() {
    let app = App::ready().await;
    let shown = async |collection: &str, field: &str| read_model(collection).rows(&app.state.db).distinct(field, doc! {}).await.expect("the rows");
    let given = [
        ("registered", json!({ "id": "u1", "email": "a@x", "name": "A", "status": "active" })),
        ("renamed", json!({ "id": "u1", "name": "B" })),
        ("renamed", json!({ "id": "u2", "name": "C" })),
        ("removed", json!({ "id": "u1", "email": "a@x", "status": "removed" })),
    ];
    let mut seen = Vec::new();
    for (position, (name, data)) in (1..).zip(given) {
        let subject = format!("/user/{}", data["id"].as_str().expect("an id"));
        let event = || event_at(position, &format!("accounts.user.{name}"), &subject, data.clone());
        project_users(app.state.clone(), event()).await.expect("users");
        project_removals(app.state.clone(), event()).await.expect("removals");
        project_names(app.state.clone(), event()).await.expect("names");
        seen.push(json!([shown("rm_users", "name").await, shown("rm_removals", "email").await, shown("rm_names", "name").await]));
    }
    assert_eq!(seen, [json!([["A"], [], ["A"]]), json!([["A"], [], ["B"]]), json!([["A"], [], ["B"]]), json!([[], ["a@x"], ["B"]])]);
}
