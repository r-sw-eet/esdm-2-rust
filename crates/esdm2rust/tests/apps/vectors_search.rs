use serde_json::{Value, json};

use crate::kit::{App, asked, check, fill, joined, load, page_of, parameter, places, report, same, text, value};

/// The rows as the read model of the query keeps them.
async fn fill_for(app: &App, query: &str, data: &Value, rows: &Value) {
    let rows = rows.as_array().expect("rows");
    if query != "find-companies-tuned" {
        return fill(&app.state.db, "rm_companies", rows).await;
    }
    let columns = crate::listing::read::COMPANIES_TUNED.columns;
    let own = |row: &Value| Value::Object(row.as_object().expect("a row").iter().filter(|(k, _)| columns.contains(&k.as_str())).map(|(k, v)| (k.clone(), v.clone())).collect());
    if let Some(fields) = data["tunedFields"].as_array() {
        assert_eq!(fields.iter().map(|f| f.as_str().expect("a field")).collect::<std::collections::BTreeSet<_>>(), columns.iter().copied().collect());
    }
    fill(&app.state.db, "rm_companies_tuned", &rows.iter().map(own).collect::<Vec<_>>()).await;
}

// blueprint-test: V.search-cases
#[tokio::test]
async fn v_search_cases() {
    let suite = load("search-cases", &["query", "rows", "request"], &["error", "errorCode", "query", "parameter"]);
    let app = App::ready().await;
    let mut answers = Vec::new();
    for case in &suite.cases {
        let query = text(&case.input, "query");
        fill_for(&app, query, &suite.data, &suite.data[text(&case.input, "rows")]).await;
        answers.push(asked(&app, query, text(&case.input, "request")).await);
    }
    let mut answers = answers.into_iter();
    check("search-cases", &suite.cases, |_| answers.next().expect("an answer"));
}

async fn product(sample: bool) {
    let suite = load("search", &["query", "words", "filter"], &[]);
    let data = &suite.data;
    let list = |part: &str, query: &str| data[part][query].as_array().expect("a list").clone();
    let app = App::ready().await;
    for query in ["find-companies", "find-companies-tuned"] {
        fill_for(&app, query, data, &data["rows"]).await;
    }
    let places = places(&suite, sample, |c| (list("orders", text(&c.input, "query")).len(), list("pages", text(&c.input, "query")).len()));
    let mut failures = Vec::new();
    for (case, at, page) in &places {
        let case = &suite.cases[*case];
        let (query, all) = (text(&case.input, "query"), &case.expect["value"]);
        let (order, page) = (list("orders", query)[*at].clone(), list("pages", query)[*page].clone());
        let (order, page) = (order.as_str().expect("an order"), page.as_str().expect("a page"));
        let ids = page_of(&all["ids"][*at], page, 15);
        let near = parameter(order, "near");
        let words = parameter(text(&case.input, "words"), "q").unwrap_or_default();
        let mut want = json!({ "total": all["total"], "ids": ids });
        if let Some(facets) = all.get("facets") {
            want["facets"] = facets.clone();
        }
        if near.is_some() || !crate::text_runtime::words(&words).is_empty() {
            let beside = |id: &Value| {
                let id = id.as_str().expect("an id");
                let matched = all["matchedIn"].get(id).cloned().unwrap_or_else(|| json!([]));
                match &near {
                    Some(near) => json!({ "matchedIn": matched, "distance": data["distances"][near][id] }),
                    None => json!({ "matchedIn": matched }),
                }
            };
            want["hits"] = ids.iter().map(beside).collect();
        }
        let request = joined(&[text(&case.input, "words"), text(&case.input, "filter"), order, page]);
        let (got, want) = (asked(&app, query, &request).await, value(want));
        if !same(&got, &want) {
            failures.push(format!("{} {request}: got {got}, want {want}", case.id));
        }
    }
    report("search", &failures, places.len());
}

// blueprint-test: V.search-sample
#[tokio::test]
async fn v_search_sample() {
    product(true).await;
}

// blueprint-test: V.search
#[tokio::test]
#[ignore = "full tier"]
async fn v_search() {
    product(false).await;
}
