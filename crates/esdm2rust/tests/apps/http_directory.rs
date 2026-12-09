use std::time::Duration;

use serde_json::{Value, json};

use crate::kit::App;

const LIST: &str = "/listing/list-company";

fn company(codes: Value) -> Value {
    json!({ "slug": "firma", "name": "Firma", "district": "ML", "branchCodes": codes, "listedOn": "2026-01-01" })
}

// blueprint-test: R3-8.minted-ids-are-uuidv7
#[tokio::test]
async fn minted_ids_are_uuidv7() {
    let app = App::ready().await;
    let mut ids = Vec::new();
    for _ in 0..2 {
        let listed = app.post(LIST, &company(json!([]))).await;
        assert_eq!(listed.status, 200, "{}", listed.text);
        ids.push(listed.json()["id"].as_str().expect("an id").to_owned());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    for id in &ids {
        let uuid = uuid::Uuid::parse_str(id).expect("a UUID");
        assert_eq!((uuid.get_version_num(), uuid.get_variant(), &uuid.to_string()), (7, uuid::Variant::RFC4122, id));
    }
    assert!(ids[1] > ids[0], "{ids:?}");
}

// blueprint-test: S3-write.event-that-breaks-its-schema-is-not-stored
#[tokio::test]
async fn event_that_breaks_its_schema_is_not_stored() {
    use crate::listing::company::{CompanyEvent, Listed};
    use crate::store::unchanged_since;
    let app = App::ready().await;
    let subject = crate::listing::company::subject("c1");
    let odd = Listed { branch_codes: Some(vec![json!("CT-1"), json!(7)]), ..serde_json::from_value(company(json!([]))).expect("an event") };
    let odd = Listed { id: Some("c1".to_owned()), ..odd };
    let refused = app.state.store.append(&subject, &[CompanyEvent::Listed(odd)], vec![unchanged_since(&subject, None)], "c", None).await.expect_err("it was stored");
    let body = refused.into_api(|| unreachable!("no race")).to_http().1;
    assert_eq!((&body["error"], &body["details"]["errorCode"]), (&json!("INVALID_INPUT"), &json!("SCHEMA_MISMATCH")));
    assert!(body["message"].as_str().expect("a text").contains("branchCodes[1]"), "{body}");
    assert_eq!(app.post(LIST, &company(json!(["CT-1", 7]))).await.status, 400);
    assert_eq!(app.events().await.len(), 0);
}

// blueprint-test: R7-2.default-source-is-the-domain
#[tokio::test]
async fn default_source_is_the_domain() {
    // The settings as the app reads them when nothing is set.
    assert!(std::env::var("EVENT_SOURCE").is_err());
    let source = crate::Settings::from_env().source;
    let (settings, container) = crate::kit::fresh().await;
    let app = App::on(crate::Settings { source, ..settings }, container).await;
    app.place().await;
    let company = json!({ "slug": "a", "name": "A", "city": "Olda", "district": "ML", "branchCodes": ["25"], "listedOn": "2026-01-01" });
    let listed = app.post("/listing/list-company", &company).await;
    assert_eq!(listed.status, 200, "{}", listed.text);
    assert_eq!(crate::kit_store::sources(&app).await, ["https://esdm-extensions.io/directory"]);
    let shown = app.console("/_dev/events").await.json();
    assert_eq!((&shown[0]["event"], &shown[0]["playhead"]), (&json!("directory.company.listed"), &if crate::kit::on_postgres() { json!(1) } else { Value::Null }), "{shown}");
}
