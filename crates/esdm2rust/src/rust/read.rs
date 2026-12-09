use esdm_model::names::snake;
use esdm_model::{BoundedContext, Event, Lifecycle, Model, Query, ReadModel};

use super::Lines;
use super::query;
use super::types::{ident, json_default, key, rust_string};

pub fn collection(read_model: &ReadModel) -> String {
    format!("rm_{}", snake(&read_model.name))
}

/// The row key column.
pub fn primary_key(read_model: &ReadModel) -> String {
    read_model.key().to_owned()
}

/// The events a read model consumes: its projections, else every event of the context.
pub fn projected_events<'a>(model: &'a Model, context: &'a BoundedContext, read_model: &ReadModel) -> Vec<&'a Event> {
    if read_model.projections.is_empty() {
        return context.aggregates.iter().flat_map(|a| &a.events).collect();
    }
    read_model
        .projections
        .iter()
        .filter_map(|p| model.aggregate(&p.bounded_context, &p.aggregate).and_then(|a| a.event(&p.event)))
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

/// The static of a read model: its collection, columns, indexes and derived fields.
pub fn model_name(read_model: &ReadModel) -> String {
    snake(&read_model.name).to_uppercase()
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
pub fn read_module(model: &Model, context: &BoundedContext) -> Result<String, String> {
    let mut body = Lines::default();
    for read_model in &context.read_models {
        if let (_, Some(spec)) = hidden(context, read_model)? {
            body.push(query::spec_static(&spec_name(read_model), &spec));
            body.blank();
        }
        model_static(&mut body, model, context, read_model)?;
        projector(&mut body, model, context, read_model);
    }
    let queries = resolvable_queries(context);
    for (q, rm) in &queries {
        feel_query(&mut body, context, q, rm)?;
    }
    let code = body.finish();
    let uses = |name: &str| code.contains(name);
    let mut out = Lines::default();
    if !queries.is_empty() {
        out.push("use std::sync::LazyLock;");
        out.blank();
        out.push("use axum::Json;");
        out.push("use axum::extract::{RawQuery, State};");
    }
    let json: Vec<&str> = [("Value", !queries.is_empty()), ("json", uses("= document(json!("))].into_iter().filter_map(|(n, used)| used.then_some(n)).collect();
    match json.as_slice() {
        [] => {}
        [one] => out.push(format!("use serde_json::{one};")),
        many => out.push(format!("use serde_json::{{{}}};", many.join(", "))),
    }
    out.blank();
    out.push("use crate::AppState;");
    if !queries.is_empty() {
        out.push("use crate::error::ApiError;");
        out.push("use crate::http::CorrelationId;");
    }
    let items: Vec<&str> = ["bson", "document", "payload"].into_iter().filter(|name| uses(&format!("{name}("))).collect();
    if !items.is_empty() {
        out.push(format!("use crate::projection::{{{}}};", items.join(", ")));
    }
    if uses("listing::") {
        out.push("use crate::query_runtime as listing;");
    }
    out.push(if uses("Some(Derived {") { "use crate::rows::{self, Derived, ReadModel};" } else if uses("rows::") { "use crate::rows::{self, ReadModel};" } else { "use crate::rows::ReadModel;" });
    if uses("search::") {
        out.push("use crate::search_runtime as search;");
    }
    out.push("use crate::store::Event;");
    out.blank();
    for line in code.lines() {
        out.push(line);
    }
    Ok(out.finish())
}

/// The static of one read model.
fn model_static(out: &mut Lines, model: &Model, context: &BoundedContext, read_model: &ReadModel) -> Result<(), String> {
    let (sorted, search) = hidden(context, read_model)?;
    let list = |names: &[String]| names.iter().map(|n| rust_string(n)).collect::<Vec<_>>().join(", ");
    let columns: Vec<String> = read_model.columns.fields.iter().map(|c| key(&c.name)).collect();
    let name = model_name(read_model);
    out.push(format!("pub static {name}: ReadModel = ReadModel {{"));
    out.push(format!("    collection: {},", rust_string(&collection(read_model))));
    out.push(format!("    subscription: {},", rust_string(&format!("{}_1", super::snake(&read_model.name)))));
    out.push(format!("    columns: &[{}],", list(&columns)));
    out.push(format!("    indexed: &[{}],", list(&indexed_fields(context, read_model)?)));
    out.push(format!("    deletes: {},", deletes(model, context, read_model)));
    if sorted.is_empty() && search.is_none() {
        out.push("    derived: None,");
    } else {
        let spec = spec_name(read_model);
        out.push("    derived: Some(Derived {");
        out.push(format!("        definition: {},", rust_string(&query::definition(&sorted, search.as_ref()))));
        if search.is_some() {
            out.push(format!("        of: |row| search::reindex(row, &[{}], &{spec}),", list(&sorted)));
            out.push(format!("        settle: Some(|db| Box::pin(async move {{ search::reconcile_words(&db, &{name}, &{spec}).await }})),"));
        } else {
            out.push(format!("        of: |row| listing::reindex(row, &[{}]),", list(&sorted)));
            out.push("        settle: None,");
        }
        out.push("    }),");
    }
    out.push("};");
    out.blank();
    Ok(())
}

/// Whether an event removes rows of the read model.
pub fn deletes(model: &Model, context: &BoundedContext, read_model: &ReadModel) -> bool {
    let events = projected_events(model, context, read_model);
    events.iter().any(|e| e.lifecycle == Lifecycle::Delete && !inserts(model, &events, e))
}

/// The anchor, the first create or else the first event, inserts its row, and so does every free-standing create.
fn inserts(model: &Model, events: &[&Event], event: &Event) -> bool {
    let anchor = events.iter().find(|e| e.lifecycle == Lifecycle::Create).or(events.first());
    let free = || model.aggregate(&event.bounded_context, &event.aggregate).is_some_and(|a| a.free);
    anchor.is_some_and(|a| std::ptr::eq(*a, event)) || event.lifecycle == Lifecycle::Create && free()
}

/// A 0008 query handler: parse the request, apply the present constraints, page or look up one row;
/// over a search index, the 0009 search instead.
fn feel_query(out: &mut Lines, context: &BoundedContext, q: &Query, rm: &ReadModel) -> Result<(), String> {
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
    let schema = query::params_schema(q).to_string();
    let model = model_name(rm);
    let fn_name = query_fn(q);
    let params_const = format!("{}_PARAMS", fn_name.to_uppercase());
    out.push(format!("static {params_const}: LazyLock<Value> = LazyLock::new(|| serde_json::from_str({}).expect(\"the parameters of the query\"));", rust_string(&schema)));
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
    out.push(format!("    let {} = listing::parse_params({}, &{params_const}, raw.as_deref())?;", if uses_p { "p" } else { "_p" }, rust_string(&q.name)));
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
            "    let search = search::Search {{ query: {}, model: &{model}, spec: &{}, params: &p, filters: &filters, facets: &[{}], sort: &keys }};",
            rust_string(&q.name),
            spec_name(rm),
            facets.join(", ")
        ));
        out.push("    search.run(&app.db).await.map(Json)");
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
        out.push(format!("    listing::run(&app, &{model}, &filters, order, &p).await.map(Json)"));
    } else {
        out.push(format!("    listing::one(&app, &{model}, &filters).await.map(Json)"));
    }
    out.push("}");
    out.blank();
    Ok(())
}

fn projector(out: &mut Lines, model: &Model, context: &BoundedContext, read_model: &ReadModel) {
    let events = projected_events(model, context, read_model);
    let pk = primary_key(read_model);
    out.push(format!("pub async fn {}(app: AppState, event: Event) -> mongodb::error::Result<()> {{", projector_fn(read_model)));
    let mut arms: Vec<(String, Vec<String>)> = Vec::new();
    for event in &events {
        let lines = branch(model, read_model, event, &pk, inserts(model, &events, event));
        if !lines.is_empty() && !arms.iter().any(|(ty, _)| ty == &event.r#type) {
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
        return;
    }
    // Every arm writes exactly the row its key expression names; the key fn must name the same one.
    let mut keys: Vec<(String, Vec<String>)> = Vec::new();
    for (ty, _) in &arms {
        let Some(event) = events.iter().find(|e| &e.r#type == ty) else { continue };
        let expr = row_key_expr(model, event, &pk);
        match keys.iter_mut().find(|(e, _)| *e == expr) {
            Some((_, types)) => types.push(rust_string(ty)),
            None => keys.push((expr, vec![rust_string(ty)])),
        }
    }
    out.push("    let p = payload(&event);");
    out.push("    let position = rows::position(&event);");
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
}

fn row_key_expr(model: &Model, event: &Event, pk: &str) -> String {
    let identity = model.aggregate(&event.bounded_context, &event.aggregate).map_or_else(|| pk.to_owned(), |a| a.identity_field.clone());
    let row_key = if event.data.has(pk) { pk.to_owned() } else { identity };
    format!("p[{}]", rust_string(&key(&row_key)))
}

/// One event's effect on a read model: one that inserts replaces a row, a delete removes it, the rest update it.
fn branch(model: &Model, read_model: &ReadModel, event: &Event, pk: &str, inserts: bool) -> Vec<String> {
    let identity = model.aggregate(&event.bounded_context, &event.aggregate).map_or_else(|| pk.to_owned(), |a| a.identity_field.clone());
    // A row keyed by a non-identity column is addressed by the event's own field of that name.
    let row_key = if event.data.has(pk) { pk.to_owned() } else { identity.clone() };
    let key_expr = format!("p[{}]", rust_string(&key(&row_key)));
    let model = model_name(read_model);
    // The words of a search index follow what the row holds after the write.
    let written = |write: String| {
        if query::is_search(read_model) {
            vec![
                "let key = bson(&{KEY});".replace("{KEY}", &key_expr),
                format!("search::write_words(&app.db, &{model}, &{}, &key, {}).await?;", spec_name(read_model), write.replace("{KEY}", "key.clone()")),
            ]
        } else {
            vec![format!("{}.await?;", write.replace("{KEY}", &format!("bson(&{key_expr})")))]
        }
    };
    if !inserts && event.lifecycle == Lifecycle::Delete {
        return written(format!("rows::delete(&app.db, &{model}, {{KEY}}, position)"));
    }
    if inserts {
        let mut fields = Vec::new();
        for column in &read_model.columns.fields {
            let value = if column.name == pk {
                key_expr.clone()
            } else if column.name == identity {
                format!("p[{}]", rust_string(&key(&identity)))
            } else if let Some(field) = event.data.fields.iter().find(|f| f.name == column.name) {
                let name = rust_string(&key(&column.name));
                if field.required { format!("p[{name}]") } else { format!("rows::given(p, {name}, json!({}))", json_default(column)) }
            } else {
                json_default(column).to_string()
            };
            fields.push(format!("{}: {value}", rust_string(&key(&column.name))));
        }
        let row = format!("let row = document(json!({{ {} }}));", fields.join(", "));
        return [vec![row], written(format!("rows::upsert(&app.db, &{model}, {{KEY}}, row, position)"))].concat();
    }
    let changed = event.data.fields.iter().filter(|f| f.name != identity && f.name != pk && read_model.columns.has(&f.name));
    let fields: Vec<String> = changed.map(|f| rust_string(&key(&f.name))).collect();
    if fields.is_empty() {
        return Vec::new();
    }
    let set = format!("let set = rows::stated(p, &[{}]);", fields.join(", "));
    [vec![set], written(format!("rows::update(&app.db, &{model}, {{KEY}}, set, position)"))].concat()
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
        let code = read_module(&model, &model.bounded_contexts[0]).unwrap();
        // Gating the envelope on the FEEL annotation would leave these bare arrays and a 404.
        assert!(code.contains("listing::run(&app, &TASKS,"));
        assert!(code.contains("listing::one(&app, &TASKS,"));
        assert!(!code.contains("TASKS_NOT_FOUND"));
    }

    #[test]
    fn a_one_row_query_without_constraints_looks_up_its_first_parameter_as_the_key() {
        let code = read_module(&todo(), &todo().bounded_contexts[0]).unwrap();
        // Without the key lookup a one-row query would answer the first row of the whole table.
        assert!(code.contains(r#"filters.push((&[], serde_json::json!({ "_id": p["id"].clone() })));"#));
    }
}
