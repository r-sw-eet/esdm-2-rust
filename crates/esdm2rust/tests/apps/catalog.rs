use axum::body::Body;
use axum::http::Request;
use serde_json::{Value, json};

use crate::kit::{App, answer};

// blueprint-test: R9-10.catalog-has-the-shape-of-the-proposal
#[tokio::test]
async fn catalog_has_the_shape_of_the_proposal() {
    let app = App::ready().await;
    let console = crate::served(crate::dev::router(), app.state.clone());
    let catalog = answer(console, Request::get("/_dev/catalog").body(Body::empty()).expect("a request")).await.json();
    let context = &catalog["contexts"][0];
    assert_eq!(
        context["queries"][0]["search"],
        json!({
            "fields": [{ "name": "name", "weight": 3 }, { "name": "branchTitles", "weight": 1.5 }, { "name": "city", "weight": 1 }, { "name": "description", "weight": 1 }],
            "settings": { "search-prefix": 3, "search-typos": [5, 9], "search-second-spelling": true, "search-synonyms": [], "search-stemming": "off", "search-prefixes": null },
            "facets": ["district", "branchCodes"],
            "near": true,
        })
    );
    assert_eq!(
        context["queries"][1]["search"]["settings"],
        json!({ "search-prefix": 4, "search-typos": [4, 8], "search-second-spelling": false, "search-synonyms": [["zerspanung", ["fraesen", "drehen"]]], "search-stemming": "light", "search-prefixes": ["branchTitles"] })
    );
    let models = context["readModels"].as_array().expect("read models");
    let keys = |m: &Value| m["columns"].as_array().expect("columns").iter().filter(|c| c["identity"] == true).map(|c| c["name"].clone()).collect::<Vec<_>>();
    let lists: Vec<Value> = models.iter().map(|m| json!([m["listPath"], keys(m)])).collect();
    assert_eq!(lists, [json!(["/listing/find-companies", ["id"]]), json!(["/listing/find-companies-tuned", ["id"]])]);
}
