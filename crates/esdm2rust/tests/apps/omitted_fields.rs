use serde_json::{Value, json};

use crate::kit::App;
use crate::kit_store::event_at;
use crate::policies::{key_stock_first_copy, on_stock_first_copy};

// blueprint-test: P0005.omitted-field-is-not-filled-by-name
#[tokio::test]
async fn omitted_field_is_not_filled_by_name() {
    let app = App::ready().await;
    let title = json!({
        "id": "t1", "title": "T", "authors": "A", "isbn": "978", "genre": "novel", "year": 2000, "subjects": [],
        "branch": "Olda", "lat": 51.0, "lng": -12.2, "inventoryNumber": "n1", "shelfMark": "s1",
    });
    let cataloged = event_at(1, "library.title.title-cataloged", "/title/t1", title);
    assert_eq!(key_stock_first_copy(&cataloged).as_deref(), Some("/title/t1"));
    on_stock_first_copy(app.state.clone(), cataloged).await.expect("a reaction");
    let [added] = <[_; 1]>::try_from(app.events().await).ok().expect("one event");
    let id = added.data["id"].as_str().expect("an id");
    assert_eq!(uuid::Uuid::parse_str(id).expect("a minted id").get_version_num(), 5);
    assert_eq!((added.ty.as_str(), added.subject.clone(), &added.data["titleId"]), ("library.copy.copy-added", format!("/copy/{id}"), &json!("t1")));
    assert_eq!(added.data.get("isbn"), None::<&Value>);
}
