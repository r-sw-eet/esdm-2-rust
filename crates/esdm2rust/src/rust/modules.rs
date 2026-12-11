//! `modules.json` (1001 section 5.1): the app's cut into the modules of the map, with the files
//! and symbols of each, and the operator-visible names it uses.

use esdm_model::Model;
use serde_json::{Map, Value, json};

use super::types::ident;
use super::{Backend, Features, external, module_name, process, query, read_module_name, snake, subscriptions};

/// One module: its files and its functions, by the neutral name; Rust symbols are the neutral
/// names themselves (snake case), a dotted one a type and its method.
fn module(files: &[String], functions: &[String]) -> Value {
    let functions: Map<String, Value> = functions
        .iter()
        .map(|name| {
            let symbol = match name.split_once('.') {
                Some((ty, method)) => format!("{}{}.{method}", ty[..1].to_uppercase(), &ty[1..]),
                None => name.clone(),
            };
            (name.clone(), Value::from(symbol))
        })
        .collect();
    json!({ "files": files, "functions": functions })
}

fn owned(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

fn bare(name: &str) -> String {
    ident(name).trim_start_matches("r#").to_owned()
}

/// The family blueprint version this generator implements (esdm-extensions blueprint/BLUEPRINT.md).
pub const BLUEPRINT: &str = "0.3.1";

pub fn modules_json(model: &Model, features: &Features, app: &str, target: &str) -> String {
    let file = |p: &str| vec![p.to_owned()];
    let mut modules = Map::new();
    let mut store = owned(&["load", "append", "observe", "head", "probe", "recent", "classify"]);
    if features.boundaries {
        store.push("query".to_owned());
    }
    modules.insert("store".into(), module(&file("src/store.rs"), &store));
    let mut write = owned(&["create", "mutate", "backoff", "assert_safe_id", "minted_id", "replayed"]);
    if features.boundaries {
        write.push("mutate_checked".to_owned());
    }
    modules.insert("write".into(), module(&file("src/write.rs"), &write));
    let mut errors = owned(&[
        "subject_not_pristine", "concurrency_conflict", "illegal_transition", "guard_violation", "invalid_id", "invalid_input", "is_transient",
        "is_refusal", "is_misconfigured", "to_http",
    ]);
    if features.boundaries {
        errors.extend(owned(&["concurrent_write", "invariant_violation"]));
    }
    modules.insert("errors".into(), module(&file("src/error.rs"), &errors));
    modules.insert("failure".into(), module(&file("src/failure.rs"), &owned(&["classify", "delay", "handle_or_halt", "value_or_halt", "read_or_halt"])));
    let registry = owned(&[
        "register", "retrying", "passed", "failed", "halt", "halt_process", "retry", "skip", "statuses", "halted", "halted_processes", "degraded",
    ]);
    modules.insert("registry".into(), module(&file("src/registry.rs"), &registry));
    modules.insert("cursor".into(), module(&file("src/cursor.rs"), &owned(&["load", "save", "ensure", "carry_over"])));
    let subscription_files = vec!["src/subscription.rs".to_owned(), "src/projection.rs".to_owned()];
    modules.insert("subscription".into(), module(&subscription_files, &owned(&["run", "window.admit", "window.done", "lanes.queue"])));
    modules.insert("reaction".into(), module(&file("src/reaction.rs"), &owned(&["causation_id", "minted_id"])));
    let mut process_files = vec!["src/process.rs".to_owned(), "src/process_core.rs".to_owned()];
    if features.processes {
        process_files.push("src/processes.rs".to_owned());
    }
    let process_functions = owned(&[
        "key", "on_event", "on_timer", "outbox_id", "handle", "commit", "dispatch", "tick", "park", "retry_instance", "skip_instance",
        "halted_instances",
    ]);
    modules.insert("process".into(), module(&process_files, &process_functions));
    let mut rows = owned(&["upsert", "delete", "find", "page", "distinct", "ensure_indexes"]);
    if features.search {
        rows.push("candidates".to_owned());
    }
    modules.insert("rows".into(), module(&file("src/rows.rs"), &rows));
    let mut query_files = vec!["src/query_runtime.rs".to_owned(), "src/text_runtime.rs".to_owned()];
    let mut query_functions = owned(&["parse_params", "run", "reindex", "words", "sort_copy", "stem", "osa_distance"]);
    if features.search {
        query_files.push("src/search_runtime.rs".to_owned());
        query_functions.push("distance_m".to_owned());
    }
    modules.insert("query".into(), module(&query_files, &query_functions));
    let (boundary_files, boundary_functions) = if features.boundaries {
        (vec!["src/dcb.rs".to_owned(), "src/boundaries.rs".to_owned()], owned(&["plan", "check", "guard", "refuse"]))
    } else {
        (Vec::new(), Vec::new())
    };
    modules.insert("boundary".into(), module(&boundary_files, &boundary_functions));
    let mut app_files = owned(&["src/main.rs", "src/app.rs", "src/health.rs", "src/dev.rs", "src/ops.rs"]);
    let mut app_functions = owned(&[
        "main", "probe_stores", "health", "health_subscriptions", "dev_catalog", "dev_bpmn", "dev_events", "ops_status", "ops_retry", "ops_skip",
        "ops_retry_instance", "ops_skip_instance",
    ]);
    if features.external {
        app_files.push("src/external_runtime.rs".to_owned());
        app_functions.extend(owned(&["send", "run_effects", "signature_ok", "fingerprint", "seen", "remember"]));
    }
    modules.insert("app".into(), module(&app_files, &app_functions));

    let mut aggregates = Vec::new();
    let mut read_models = Vec::new();
    for context in &model.bounded_contexts {
        for aggregate in &context.aggregates {
            let commands: Vec<&str> = aggregate.commands.iter().map(|c| c.name.as_str()).collect();
            aggregates.push(json!({ "name": aggregate.name, "commands": commands }));
            let mut functions = owned(&["evolve", "fold", "admit", "subject"]);
            for (command, _) in super::write::runnable_commands(aggregate) {
                functions.push(format!("decide_{}", bare(&command.name)));
                functions.push(format!("run_{}", bare(&command.name)));
            }
            let path = format!("src/{}/{}.rs", module_name(&context.name), module_name(&aggregate.name));
            modules.insert(format!("aggregate.{}", aggregate.name), module(&[path], &functions));
        }
        for read_model in &context.read_models {
            read_models.push(json!({ "name": read_model.name, "search": query::is_search(read_model) }));
            let path = format!("src/{}/{}.rs", module_name(&context.name), read_module_name(context));
            let functions = vec![format!("key_{}", bare(&read_model.name)), format!("project_{}", bare(&read_model.name))];
            modules.insert(format!("projection.{}", read_model.name), module(&[path], &functions));
        }
    }
    for policy in &model.policies {
        let functions = vec![format!("key_{}", bare(&policy.name)), format!("on_{}", bare(&policy.name))];
        modules.insert(format!("policy.{}", policy.name), module(&file("src/policies.rs"), &functions));
    }
    let names = |items: Vec<&String>| -> Vec<String> { items.into_iter().cloned().collect() };
    let declared: Vec<Value> = subscriptions(model, features)
        .iter()
        .map(|d| json!({ "id": d.id, "kind": d.kind, "item": d.item, "start": d.start.to_lowercase() }))
        .collect();
    let rows: Map<String, Value> =
        model.bounded_contexts.iter().flat_map(|c| &c.read_models).map(|r| (r.name.clone(), Value::from(super::read::collection(r)))).collect();
    let managers = process::active(model);
    let instances: Map<String, Value> = managers.iter().map(|pm| (pm.name.clone(), Value::from(format!("pm_{}", snake(&pm.name))))).collect();
    let inbox: Map<String, Value> = managers.iter().map(|pm| (pm.name.clone(), Value::from(format!("pm_{}_inbox", snake(&pm.name))))).collect();
    let mut names_doc = json!({
        "subscriptions": declared,
        "collections": {
            "subscriptions": "subscriptions",
            "inboundCalls": "inbound_calls",
            "rows": rows,
            "processInstances": instances,
            "processInbox": inbox,
        },
        "roles": ["api", "worker", "all"],
        "services": ["eventstore", "readstore", "api", "worker"],
        "ops": ["status", "retry", "skip", "retry-instance", "skip-instance"],
        "healthStatus": ["httpApi", "eventStore", "readStore", "subscriptions", "processes", "worker"],
    });
    if features.backend == Backend::Postgres {
        names_doc["eventStore"] = json!({ "table": "eventstore", "appendLock": 4711, "notifyChannel": "eventstore" });
    }
    let handlers: Vec<&String> = if features.external { external::handlers(model).into_iter().map(|h| &h.name).collect() } else { Vec::new() };
    let document = json!({
        "format": "esdm-extensions.io/modules/v1",
        "generator": "esdm-2-rust",
        "generatorVersion": env!("CARGO_PKG_VERSION"),
        "blueprint": BLUEPRINT,
        "target": target,
        "language": "rust",
        "eventStore": if features.backend == Backend::Postgres { "postgresql" } else { "eventsourcingdb" },
        "readStore": "mongodb",
        "app": app,
        "model": {
            "aggregates": aggregates,
            "readModels": read_models,
            "policies": names(model.policies.iter().map(|p| &p.name).collect()),
            "processManagers": names(model.process_managers.iter().map(|p| &p.name).collect()),
            "eventHandlers": names(handlers),
            "boundaries": names(model.boundaries.iter().map(|b| &b.name).collect()),
            "externalSystems": names(model.external_systems.iter().map(|s| &s.name).collect()),
        },
        "modules": modules,
        "names": names_doc,
    });
    serde_json::to_string_pretty(&document).expect("a JSON value serializes") + "\n"
}
