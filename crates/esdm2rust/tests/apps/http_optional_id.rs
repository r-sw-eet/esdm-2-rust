use serde_json::json;

use crate::kit::App;

// blueprint-test: R4-2.absent-optional-id-is-minted
#[tokio::test]
async fn absent_optional_id_is_minted() {
    let app = App::ready().await;
    let minted = app.post("/listing/list-company", &json!({ "name": "Firma", "email": "f@example.org" })).await;
    assert_eq!(minted.status, 200, "{}", minted.text);
    let id = uuid::Uuid::parse_str(minted.json()["id"].as_str().expect("an id")).expect("a UUID");
    assert_eq!(id.get_version_num(), 7);
    let refused = app.post("/listing/list-company", &json!({ "id": null, "name": "Firma", "email": "f@example.org" })).await;
    assert_eq!(refused.refusal(), (400, "INVALID_ID".to_owned()));
}
