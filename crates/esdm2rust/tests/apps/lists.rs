use serde_json::{Value, json};

use crate::kit::{App, asked, fill, joined, load, page_of, places, report, same, text, value};

async fn product(sample: bool) {
    let suite = load("list-product", &["query", "filter"], &[]);
    let (orders, pages) = (suite.data["orders"].as_array().expect("orders"), suite.data["pages"].as_array().expect("pages"));
    let app = App::ready().await;
    fill(&app.state.db, "rm_companies", suite.data["rows"].as_array().expect("rows")).await;
    let places = places(&suite, sample, |_| (orders.len(), pages.len()));
    let mut failures = Vec::new();
    for (case, order, page) in &places {
        let (case, page) = (&suite.cases[*case], pages[*page].as_str().expect("a page"));
        let request = joined(&[text(&case.input, "filter"), orders[*order].as_str().expect("an order"), page]);
        let got = asked(&app, text(&case.input, "query"), &request).await;
        let want = value(json!({ "total": case.expect["value"]["total"], "ids": page_of(&case.expect["value"]["ids"][*order], page, 10) }));
        if !same(&got, &want) {
            failures.push(format!("{} {request}: got {got}, want {want}", case.id));
        }
    }
    report("list-product", &failures, places.len());
}

// blueprint-test: V.list-product-sample
#[tokio::test]
async fn v_list_product_sample() {
    product(true).await;
}

// blueprint-test: V.list-product
#[tokio::test]
#[ignore = "full tier"]
async fn v_list_product() {
    product(false).await;
}

// blueprint-test: R7-17.absent-parameter-skips-the-literal-comparison
#[tokio::test]
async fn absent_parameter_skips_the_literal_comparison() {
    let data = load("list-product", &["query", "filter"], &[]).data;
    let rows = data["rows"].as_array().expect("rows");
    let app = App::ready().await;
    fill(&app.state.db, "rm_companies", rows).await;
    assert_eq!(asked(&app, "filter-companies", "pageSize=24").await["value"]["ids"].as_array().expect("ids").len(), 24);
    let sorted = |mut ids: Vec<Value>| {
        ids.sort_by_key(ToString::to_string);
        ids
    };
    let small = sorted(rows.iter().filter(|r| r["staff"].as_f64().expect("a number") < 50.0).map(|r| r["id"].clone()).collect());
    assert!(!small.is_empty() && small.len() < 24);
    let got = asked(&app, "filter-companies", "pageSize=24&size=small").await;
    assert_eq!(sorted(got["value"]["ids"].as_array().expect("ids").clone()), small);
    let refused = asked(&app, "filter-companies", "size=medium").await;
    assert_eq!(refused, json!({ "error": "INVALID_INPUT", "errorCode": "INVALID_PARAMETER", "query": "filter-companies", "parameter": "size" }));
}
