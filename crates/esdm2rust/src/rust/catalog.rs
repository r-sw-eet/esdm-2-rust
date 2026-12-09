use esdm_model::{Model, Query, ReadModel};
use serde_json::{Value, json};

use super::feel;
use super::types::key;

/// The 1003 model catalog the domain console reads from `GET /_dev/catalog`.
pub fn catalog(model: &Model) -> String {
    let mut contexts = Vec::new();
    for context in &model.bounded_contexts {
        let base = format!("/{}", context.name);
        let mut commands = Vec::new();
        for aggregate in &context.aggregates {
            let hints = feel::field_hints(aggregate);
            for command in &aggregate.commands {
                let fields: Vec<Value> = command
                    .data
                    .fields
                    .iter()
                    .map(|f| json!({ "name": key(&f.name), "type": f.json_type, "feel": hints.get(&f.name).cloned().unwrap_or(Value::Null) }))
                    .collect();
                let guard = aggregate
                    .state_machine
                    .as_ref()
                    .and_then(|m| m.admit_for(&command.name))
                    .filter(|a| !a.from.is_empty() || a.when.is_some())
                    .map_or(Value::Null, |a| json!({ "from": a.from, "when": a.when }));
                commands.push(json!({
                    "name": command.name,
                    "lifecycle": command.lifecycle.as_str(),
                    "path": format!("{base}/{}", command.name),
                    "fields": fields,
                    "guard": guard,
                }));
            }
        }
        let queries: Vec<Value> = context
            .queries
            .iter()
            .map(|q| {
                let mut entry = json!({
                    "name": q.name,
                    "path": format!("{base}/{}", q.name),
                    "kind": if q.is_list { "list" } else { "get" },
                    "params": parameter_details(q),
                    "readModel": q.read_model,
                });
                if let Some(search) = context.read_models.iter().find(|r| r.name == q.read_model).and_then(|r| search_part(q, r)) {
                    entry["search"] = search;
                }
                entry
            })
            .collect();
        let mut read_models = Vec::new();
        for read_model in &context.read_models {
            let columns: Vec<Value> = read_model
                .columns
                .fields
                .iter()
                .map(|c| json!({ "name": key(&c.name), "type": c.json_type, "identity": c.name == read_model.key() }))
                .collect();
            let list_path = context
                .queries
                .iter()
                .find(|q| q.read_model == read_model.name && q.is_list && !q.parameters.fields.iter().any(|f| f.required && !f.has_default))
                .map(|q| format!("{base}/{}", q.name));
            let projected = read_model.projections.iter().find_map(|p| context.aggregate(&p.aggregate));
            let state_machine = match (projected, read_model.columns.has("status")) {
                (Some(aggregate), true) => aggregate.state_machine.as_ref().map_or(Value::Null, |machine| {
                    let admits: Vec<Value> = machine
                        .admits
                        .iter()
                        .map(|admit| {
                            let to = aggregate
                                .command(&admit.command)
                                .and_then(|c| c.primary_event())
                                .and_then(|e| machine.transition_target(e));
                            json!({ "command": admit.command, "from": admit.from, "when": admit.when, "to": to })
                        })
                        .collect();
                    let states: Vec<Value> = machine.states.iter().map(|s| json!({ "name": s.name, "final": s.r#final })).collect();
                    json!({ "statusColumn": "status", "initial": machine.initial, "states": states, "admits": admits })
                }),
                _ => Value::Null,
            };
            read_models.push(json!({
                "name": read_model.name,
                "columns": columns,
                "listPath": list_path,
                "stateMachine": state_machine,
            }));
        }
        contexts.push(json!({ "name": context.name, "commands": commands, "queries": queries, "readModels": read_models }));
    }
    // Keep the catalog's policy inventory in step with modules.json. Policies are not HTTP
    // command routes, but the console still needs to know every generated reaction, including
    // library policies whose handlers live in the generated worker.
    let policies: Vec<&str> = model.policies.iter().map(|policy| policy.name.as_str()).collect();
    let catalog = json!({ "domain": model.domain, "contexts": contexts, "policies": policies });
    serde_json::to_string_pretty(&catalog).expect("a catalog always serializes") + "\n"
}

/// 0008 section 5: each parameter with its `type`, `required`, `default`, `maximum` and `enum`.
fn parameter_details(q: &Query) -> Vec<Value> {
    let schema = super::query::params_schema(q);
    let required: Vec<&str> = schema["required"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    let properties = schema["properties"].as_object().cloned().unwrap_or_default();
    properties
        .iter()
        .map(|(name, def)| {
            let mut entry = json!({ "name": name, "type": def["type"], "required": required.contains(&name.as_str()) });
            for detail in ["default", "maximum", "enum"] {
                entry[detail] = def.get(detail).cloned().unwrap_or_default();
            }
            entry
        })
        .collect()
}

/// The search settings of a list query, named like the annotations and with their defaults filled in.
fn search_part(query: &Query, read_model: &ReadModel) -> Option<Value> {
    let spec = super::query::search_spec(read_model).ok()?.filter(|_| query.is_list)?;
    Some(json!({
        "fields": spec.fields.iter().map(|(name, weight)| json!({ "name": key(name), "weight": whole(*weight) })).collect::<Vec<_>>(),
        "settings": {
            "search-prefix": spec.prefix,
            "search-typos": spec.typos,
            "search-second-spelling": spec.second_spelling,
            "search-synonyms": spec.synonyms,
            "search-stemming": if spec.stemming { "light" } else { "off" },
            "search-prefixes": spec.branch_fields,
        },
        "facets": super::query::facets(query).iter().map(|f| key(f)).collect::<Vec<_>>(),
        "near": spec.geo.is_some() && query.parameters.has("near"),
    }))
}

fn whole(weight: f64) -> Value {
    if weight.fract() == 0.0 { json!(weight as i64) } else { json!(weight) }
}
