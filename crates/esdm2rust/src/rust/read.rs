use esdm_model::names::{snake, studly};
use esdm_model::{BoundedContext, Event, Lifecycle, Query, ReadModel};

use super::Lines;
use super::query;
use super::types::{ident, json_default, key, rust_string};

pub fn collection(read_model: &ReadModel) -> String {
    format!("rm_{}", snake(&read_model.name))
}

/// The row key column: the identity column, else the first, else `id`.
pub fn primary_key(read_model: &ReadModel) -> String {
    read_model
        .columns
        .fields
        .iter()
        .find(|c| c.is_identity)
        .or_else(|| read_model.columns.fields.first())
        .map_or_else(|| "id".to_owned(), |c| c.name.clone())
}

/// The events a read model consumes: its projections, else every event of the context.
pub fn projected_events<'a>(context: &'a BoundedContext, read_model: &ReadModel) -> Vec<&'a Event> {
    if read_model.projections.is_empty() {
        return context.aggregates.iter().flat_map(|a| &a.events).collect();
    }
    read_model
        .projections
        .iter()
        .filter_map(|p| context.aggregate(&p.aggregate).and_then(|a| a.event(&p.event)))
        .collect()
}

pub fn projector_fn(read_model: &ReadModel) -> String {
    format!("project_{}", ident(&read_model.name).trim_start_matches("r#"))
}

/// The function naming the row an event writes, so a projection applies rows side by side.
pub fn row_key_fn(read_model: &ReadModel) -> String {
    format!("key_{}", ident(&read_model.name).trim_start_matches("r#"))
}

/// Queries whose read model exists.
pub fn resolvable_queries(context: &BoundedContext) -> Vec<(&Query, &ReadModel)> {
    context.queries.iter().filter_map(|q| context.read_model(&q.read_model).map(|r| (q, r))).collect()
}

pub fn query_fn(query: &Query) -> String {
    format!("query_{}", ident(&query.name).trim_start_matches("r#"))
}

/// The static holding a search-index read model's settings.
pub fn spec_name(read_model: &ReadModel) -> String {
    format!("{}_SEARCH", snake(&read_model.name).to_uppercase())
}

/// The hidden fields a read model's projector keeps: sort copies, and on a search index its words.
pub fn hidden(context: &BoundedContext, read_model: &ReadModel) -> Result<(Vec<String>, Option<query::SearchSpec>), String> {
    let queries: Vec<&Query> = context.queries.iter().collect();
    let sorted = query::sorted_text_fields(read_model, &queries).iter().map(|f| key(&f.name)).collect();
    Ok((sorted, query::search_spec(read_model)?))
}

/// The stored keys the FEEL query constraints over a read model filter on, each indexed at boot;
/// the row key is `_id` and has its index already.
pub fn indexed_fields(context: &BoundedContext, read_model: &ReadModel) -> Result<Vec<String>, String> {
    let pk = primary_key(read_model);
    let mut out: Vec<String> = Vec::new();
    for (q, rm) in resolvable_queries(context).into_iter().filter(|(q, rm)| q.is_feel() && rm.name == read_model.name) {
        for constraint in query::constraints(q, rm)? {
            for field in constraint.fields.iter().filter(|f| **f != pk) {
                let stored = key(field);
                if !out.contains(&stored) {
                    out.push(stored);
                }
            }
        }
    }
    Ok(out)
}

pub fn needs_search(context: &BoundedContext) -> bool {
    context.read_models.iter().any(query::is_search)
}

/// The read module of one bounded context: every projector and query over its read models.
pub fn read_module(context: &BoundedContext) -> Result<String, String> {
    let mut body = Lines::default();
    for read_model in &context.read_models {
        if let (_, Some(spec)) = hidden(context, read_model)? {
            body.push(query::spec_static(&spec_name(read_model), &spec));
            body.blank();
        }
        projector(&mut body, context, read_model)?;
    }
    let queries = resolvable_queries(context);
    // Every query answers `{ items, total }` (0008 section 5), with or without the FEEL annotation.
    let feel_queries: Vec<_> = queries.clone();
    for (q, rm) in &feel_queries {
        feel_query(&mut body, context, q, rm)?;
    }
    let queries: Vec<(&Query, &ReadModel)> = Vec::new();
    let has_list = queries.iter().any(|(q, _)| q.parameters.fields.is_empty());
    let has_get = queries.iter().any(|(q, _)| !q.parameters.fields.is_empty());
    let code = body.finish();
    let uses = |name: &str| code.contains(name);
    let has_any = !queries.is_empty() || !feel_queries.is_empty();

    let mut out = Lines::default();
    if has_any {
        out.push("use axum::Json;");
        out.push("use crate::http::CorrelationId;");
        let mut extract = Vec::new();
        if has_get {
            extract.push("Query");
        }
        if !feel_queries.is_empty() {
            extract.push("RawQuery");
        }
        extract.push("State");
        if extract.len() == 1 {
            out.push("use axum::extract::State;");
        } else {
            out.push(format!("use axum::extract::{{{}}};", extract.join(", ")));
        }
    }
    if has_list {
        out.push("use futures::TryStreamExt;");
    }
    let mut bson_items = Vec::new();
    if has_list || has_get || uses("Document>") {
        bson_items.push("Document");
    }
    if has_list || has_get || uses("doc! {") {
        bson_items.push("doc");
    }
    if !bson_items.is_empty() {
        out.push(format!("use mongodb::bson::{{{}}};", bson_items.join(", ")));
    }
    if has_get {
        out.push("use serde::Deserialize;");
    }
    let json_items: Vec<&str> = [("Value", has_any), ("json", uses("json!("))]
        .into_iter()
        .filter_map(|(n, used)| used.then_some(n))
        .collect();
    match json_items.as_slice() {
        [] => {}
        [one] => out.push(format!("use serde_json::{one};")),
        many => out.push(format!("use serde_json::{{{}}};", many.join(", "))),
    }
    out.blank();
    out.push("use crate::AppState;");
    if has_any {
        out.push("use crate::error::ApiError;");
    }
    if uses("listing::") {
        out.push("use crate::query_runtime as listing;");
    }
    if uses("search::") {
        out.push("use crate::search_runtime as search;");
    }
    let projection_items: Vec<&str> = [
        ("bson", uses("bson(")),
        ("document", uses("document(")),
        ("payload", uses("payload(")),
        ("row_to_json", has_list || has_get),
    ]
    .into_iter()
    .filter_map(|(n, used)| used.then_some(n))
    .collect();
    if !projection_items.is_empty() {
        out.push(format!("use crate::projection::{{{}}};", projection_items.join(", ")));
    }
    out.push("use crate::store::Event;");
    out.blank();
    for line in code.lines() {
        out.push(line);
    }
    out.blank();
    if has_list {
        out.push("async fn list(app: &AppState, collection: &str) -> Result<Json<Vec<Value>>, ApiError> {");
        out.push("    let cursor = app.db.collection::<Document>(collection).find(doc! {}).await?;");
        out.push("    let rows: Vec<Document> = cursor.try_collect().await?;");
        out.push("    Ok(Json(rows.into_iter().map(row_to_json).collect()))");
        out.push("}");
        out.blank();
    }
    if has_get {
        out.push("#[derive(Deserialize)]");
        out.push("pub struct ById {");
        out.push("    #[serde(default)]");
        out.push("    id: String,");
        out.push("}");
        out.blank();
        out.push("async fn get(app: &AppState, collection: &str, id: &str, entity: &str, code: &str) -> Result<Json<Value>, ApiError> {");
        out.push("    let row = crate::rows::find(&app.db, collection, id).await?;");
        out.push("    row.map(|row| Json(row_to_json(row))).ok_or_else(|| {");
        out.push("        let reason = format!(\"Could not find {entity} matching the given filter\");");
        out.push("        ApiError::not_found(format!(\"{entity} not found\"), &[(\"errorCode\", code), (\"reason\", &reason)])");
        out.push("    })");
        out.push("}");
        out.blank();
    }
    for (query, read_model) in queries {
        let collection = rust_string(&collection(read_model));
        if query.parameters.fields.is_empty() {
            out.push(format!("pub async fn {}(State(app): State<AppState>) -> Result<Json<Vec<Value>>, ApiError> {{", query_fn(query)));
            out.push(format!("    list(&app, {collection}).await"));
        } else {
            out.push(format!(
                "pub async fn {}(State(app): State<AppState>, Query(params): Query<ById>) -> Result<Json<Value>, ApiError> {{",
                query_fn(query)
            ));
            let entity = studly(&read_model.name);
            let code = snake(&read_model.name).to_uppercase() + "_NOT_FOUND";
            out.push(format!("    get(&app, {collection}, &params.id, {}, {}).await", rust_string(&entity), rust_string(&code)));
        }
        out.push("}");
        out.blank();
    }
    Ok(out.finish())
}

/// A 0008 query handler: parse the request, apply the present constraints, page or look up one row;
/// over a search index, the 0009 search instead.
fn feel_query(out: &mut Lines, context: &BoundedContext, q: &Query, rm: &ReadModel) -> Result<(), String> {
    query::validate(q, rm)?;
    // Prose constraints are not applied (W1); only FEEL selectors become filters.
    let mut constraints = if q.is_feel() { query::constraints(q, rm)? } else { Vec::new() };
    if constraints.is_empty() && !q.is_list
        && let Some(param) = q.parameters.fields.iter().map(|f| f.name.clone()).find(|n| !query::RESERVED.contains(&n.as_str()))
    {
        // The old key lookup: a one-row query without constraints reads the row its first parameter names.
        constraints.push(query::Constraint {
            name: format!("key lookup by {param}"),
            filter: format!("serde_json::json!({{ \"_id\": p[{}].clone() }})", rust_string(&param)),
            params: vec![param],
            fields: Vec::new(),
        });
    }
    let mut schema = query::params_schema(q);
    schema["query"] = serde_json::Value::from(q.name.as_str());
    let schema = schema.to_string();
    let collection = rust_string(&collection(rm));
    let fn_name = query_fn(q);
    let params_const = format!("{}_PARAMS", fn_name.to_uppercase());
    out.push(format!("const {params_const}: &str = {};", rust_string(&schema)));
    out.blank();
    out.push(format!(
        "pub async fn {fn_name}(State(app): State<AppState>, CorrelationId(correlation_id): CorrelationId, RawQuery(raw): RawQuery) -> Result<Json<Value>, ApiError> {{"
    ));
    let message_type = format!("{}.{}.{}", q.domain, context.name, q.name);
    let answer = format!("answer_{}", fn_name.trim_start_matches("query_"));
    out.push(format!("    crate::otel::routed(\"queryRouter\", {}, &correlation_id, {answer}(app, raw)).await", rust_string(&message_type)));
    out.push("}");
    out.blank();
    out.push(format!("async fn {answer}(app: AppState, raw: Option<String>) -> Result<Json<Value>, ApiError> {{"));
    let uses_p = !constraints.is_empty() || q.is_list;
    out.push(format!("    let {} = listing::parse_params(raw.as_deref(), {params_const})?;", if uses_p { "p" } else { "_p" }));
    if constraints.is_empty() {
        out.push("    let filters: Vec<listing::Filter> = Vec::new();");
    } else {
        out.push("    let mut filters: Vec<listing::Filter> = Vec::new();");
        for c in &constraints {
            let params: Vec<String> = c.params.iter().map(|p| rust_string(p)).collect();
            let fields: Vec<String> = c.fields.iter().map(|f| rust_string(&key(f))).collect();
            out.push(format!("    // {}", c.name));
            out.push(format!("    if listing::present(&p, &[{}]) {{", params.join(", ")));
            out.push(format!("        filters.push((&[{}], {}));", fields.join(", "), c.filter));
            out.push("    }");
        }
    }
    let sorts = query::sort_values(q);
    let sort_param = |out: &mut Lines| out.push("    let sort = p.get(\"sort\").and_then(Value::as_str).unwrap_or_default();");
    if query::is_search(rm) {
        let facets: Vec<String> = query::facets(q).iter().map(|f| rust_string(&key(f))).collect();
        if sorts.is_empty() {
            out.push("    let keys: Vec<search::SortKey> = Vec::new();");
        } else {
            sort_param(out);
            out.push("    let keys = match sort {");
            for value in &sorts {
                let keys: Vec<String> = value
                    .fields
                    .iter()
                    .map(|(name, descending)| match name.as_str() {
                        "relevance" => "search::SortKey::Relevance".to_owned(),
                        "distance" => "search::SortKey::Distance".to_owned(),
                        _ => {
                            let text = rm.columns.field(name).is_some_and(query::is_text);
                            format!("search::SortKey::Field {{ name: {}, descending: {descending}, text: {text} }}", rust_string(&key(name)))
                        }
                    })
                    .collect();
                out.push(format!("        {} => vec![{}],", rust_string(&value.value), keys.join(", ")));
            }
            out.push("        _ => Vec::new(),");
            out.push("    };");
        }
        out.push(format!(
            "    search::run(&app.db, {}, {collection}, {}, &{}, &p, &filters, &[{}], &keys).await.map(Json)",
            rust_string(&q.name),
            rust_string(&key(&primary_key(rm))),
            spec_name(rm),
            facets.join(", ")
        ));
    } else if q.is_list {
        if sorts.is_empty() {
            out.push("    let order = listing::order(&[]);");
        } else {
            sort_param(out);
            out.push("    let order = match sort {");
            for value in &sorts {
                let mut keys = Vec::new();
                for (name, descending) in &value.fields {
                    let dir = if *descending { -1 } else { 1 };
                    if rm.columns.field(name).is_some_and(query::is_text) {
                        keys.push(format!("({}, {dir})", rust_string(&format!("_sort.{}", key(name)))));
                    }
                    keys.push(format!("({}, {dir})", rust_string(&key(name))));
                }
                out.push(format!("        {} => listing::order(&[{}]),", rust_string(&value.value), keys.join(", ")));
            }
            out.push("        _ => listing::order(&[]),");
            out.push("    };");
        }
        out.push(format!("    listing::run(&app, {collection}, &filters, order, &p).await.map(Json)"));
    } else {
        out.push(format!("    listing::one(&app, {collection}, &filters).await.map(Json)"));
    }
    out.push("}");
    out.blank();
    Ok(())
}

fn projector(out: &mut Lines, context: &BoundedContext, read_model: &ReadModel) -> Result<(), String> {
    let events = projected_events(context, read_model);
    let anchor = events.iter().find(|e| e.lifecycle == Lifecycle::Create).or(events.first()).copied();
    let pk = primary_key(read_model);
    let (sorted, search) = hidden(context, read_model)?;
    let reindex = (!sorted.is_empty() || search.is_some()).then(|| {
        let fields: Vec<String> = sorted.iter().map(|f| rust_string(f)).collect();
        match search {
            Some(_) => format!("crate::search_runtime::reindex_words(&rows, bson(&{{KEY}}), &[{}], &{}, before).await?;", fields.join(", "), spec_name(read_model)),
            None => format!("crate::query_runtime::reindex(&rows, bson(&{{KEY}}), &[{}]).await?;", fields.join(", ")),
        }
    });
    out.push(format!("pub async fn {}(app: AppState, event: Event) -> mongodb::error::Result<()> {{", projector_fn(read_model)));
    let mut arms = Vec::new();
    for event in &events {
        let mut lines = branch(context, read_model, event, &pk, anchor.is_some_and(|a| std::ptr::eq(a, *event)));
        if let Some(reindex) = &reindex
            && !lines.is_empty()
            && !lines[0].starts_with("crate::rows::delete")
        {
            let key = row_key_expr(context, event, &pk);
            if search.is_some() {
                // The row write may replace the row, so its stored words are read before it.
                lines.insert(0, format!("let before = crate::search_runtime::hidden_of(&rows, bson(&{key})).await?;"));
            }
            lines.push(reindex.replace("{KEY}", &key));
        } else if search.is_some() && lines.first().is_some_and(|l| l.starts_with("crate::rows::delete")) {
            // A removed row takes out of the vocabulary the words no other row holds.
            lines[0] = lines[0].replacen("crate::rows::delete(", "crate::search_runtime::delete_words(", 1).replacen(", position)", &format!(", position, &{})", spec_name(read_model)), 1);
        }
        if !lines.is_empty() && !arms.iter().any(|(ty, _): &(String, Vec<String>)| ty == &event.r#type) {
            arms.push((event.r#type.clone(), lines));
        }
    }
    if arms.is_empty() {
        out.push("    let _ = (app, event);");
        out.push("    Ok(())");
        out.push("}");
        out.blank();
        out.push(format!("pub fn {}(event: &Event) -> Option<String> {{", row_key_fn(read_model)));
        out.push("    let _ = event;");
        out.push("    None");
        out.push("}");
        out.blank();
        return Ok(());
    }
    // Every arm writes exactly the row its key expression names; the key fn must name the same one.
    let mut keys: Vec<(String, Vec<String>)> = Vec::new();
    for (ty, _) in &arms {
        let Some(event) = events.iter().find(|e| &e.r#type == ty) else { continue };
        let expr = row_key_expr(context, event, &pk);
        match keys.iter_mut().find(|(e, _)| *e == expr) {
            Some((_, types)) => types.push(rust_string(ty)),
            None => keys.push((expr, vec![rust_string(ty)])),
        }
    }
    out.push(format!("    let rows = app.db.collection::<Document>({});", rust_string(&collection(read_model))));
    out.push("    let p = payload(&event);");
    out.push("    let position = crate::rows::position(&event);");
    if let [(ty, lines)] = arms.as_slice() {
        out.push(format!("    if event.ty() == {} {{", rust_string(ty)));
        for line in lines {
            out.push(format!("        {line}"));
        }
        out.push("    }");
    } else {
        out.push("    match event.ty() {");
        for (ty, lines) in arms {
            out.push(format!("        {} => {{", rust_string(&ty)));
            for line in lines {
                out.push(format!("            {line}"));
            }
            out.push("        }");
        }
        out.push("        _ => {}");
        out.push("    }");
    }
    out.push("    Ok(())");
    out.push("}");
    out.blank();
    out.push(format!("pub fn {}(event: &Event) -> Option<String> {{", row_key_fn(read_model)));
    out.push("    let p = payload(event);");
    out.push("    match event.ty() {");
    for (expr, types) in keys {
        out.push(format!("        {} => crate::projection::row_key(&{expr}),", types.join(" | ")));
    }
    out.push("        _ => None,");
    out.push("    }");
    out.push("}");
    out.blank();
    Ok(())
}

fn row_key_expr(context: &BoundedContext, event: &Event, pk: &str) -> String {
    let identity = context.aggregate(&event.aggregate).map_or_else(|| pk.to_owned(), |a| a.identity_field.clone());
    let row_key = if event.data.has(pk) { pk.to_owned() } else { identity };
    format!("p[{}]", rust_string(&key(&row_key)))
}

/// One event's effect on a read model: the anchor replaces a row, a delete removes it, the rest update it.
fn branch(context: &BoundedContext, read_model: &ReadModel, event: &Event, pk: &str, is_anchor: bool) -> Vec<String> {
    let identity = context.aggregate(&event.aggregate).map_or_else(|| pk.to_owned(), |a| a.identity_field.clone());
    // A row keyed by a non-identity column is addressed by the event's own field of that name.
    let row_key = if event.data.has(pk) { pk.to_owned() } else { identity.clone() };
    let key_expr = format!("p[{}]", rust_string(&key(&row_key)));
    if !is_anchor && event.lifecycle == Lifecycle::Delete {
        return vec![format!("crate::rows::delete(&rows, bson(&{key_expr}), position).await?;")];
    }
    if is_anchor {
        let mut fields = vec![format!("\"_id\": {key_expr}")];
        for column in &read_model.columns.fields {
            let value = if column.name == pk {
                key_expr.clone()
            } else if column.name == identity {
                format!("p[{}]", rust_string(&key(&identity)))
            } else if event.data.has(&column.name) {
                format!("p[{}]", rust_string(&key(&column.name)))
            } else {
                json_default(column).to_string()
            };
            fields.push(format!("{}: {value}", rust_string(&key(&column.name))));
        }
        return vec![
            format!("let row = document(json!({{ {} }}));", fields.join(", ")),
            format!("crate::rows::upsert(&rows, bson(&{key_expr}), row, position).await?;"),
        ];
    }
    let mut set_fields = Vec::new();
    for field in &event.data.fields {
        if field.name == identity || field.name == pk || !read_model.columns.has(&field.name) {
            continue;
        }
        set_fields.push(format!("{0}: p[{0}]", rust_string(&key(&field.name))));
    }
    if set_fields.is_empty() {
        return Vec::new();
    }
    vec![
        format!("let set = document(json!({{ {} }}));", set_fields.join(", ")),
        format!("crate::rows::update(&rows, bson(&{key_expr}), set, position).await?;"),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn todo() -> esdm_model::Model {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/todo/model");
        esdm_model::load_model(&dir).expect("the todo example loads")
    }

    #[test]
    fn a_query_without_the_annotation_still_answers_items_and_total() {
        let model = todo();
        let code = read_module(&model.bounded_contexts[0]).unwrap();
        // Gating the envelope on the FEEL annotation would leave these bare arrays and a 404.
        assert!(code.contains("listing::run(&app, \"rm_tasks\""));
        assert!(code.contains("listing::one(&app, \"rm_tasks\""));
        assert!(!code.contains("TASKS_NOT_FOUND"));
    }

    #[test]
    fn a_one_row_query_without_constraints_looks_up_its_first_parameter_as_the_key() {
        let code = read_module(&todo().bounded_contexts[0]).unwrap();
        // Without the key lookup a one-row query would answer the first row of the whole table.
        assert!(code.contains(r#"filters.push((&[], serde_json::json!({ "_id": p["id"].clone() })));"#));
    }
}
