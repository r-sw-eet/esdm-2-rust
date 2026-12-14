use std::path::{Path, PathBuf};

use esdm_model::{Field, Lifecycle, Model, Schema, load_model};
use serde_json::{Value, json};

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The spec folder: `$ESDM_EXTENSIONS`, else the copy pinned by `scripts/spec-pin.sh`.
fn spec() -> PathBuf {
    let dir = std::env::var_os("ESDM_EXTENSIONS").map_or_else(|| repo().join("../esdm-extensions-pin/v0.3.1/esdm-extensions"), PathBuf::from);
    assert!(dir.is_dir(), "no spec folder at {}: run scripts/spec-pin.sh", dir.display());
    dir
}

fn example(name: &str) -> Model {
    load_model(&repo().join("examples").join(name).join("model"))
        .unwrap_or_else(|e| panic!("{name}: {e}"))
}

fn extension(dir: &str) -> Model {
    let path = spec().join("examples").join(dir);
    load_model(&path).unwrap_or_else(|e| panic!("{dir}: {e}"))
}

/// Every directory below `root` that directly holds a `*.esdm.yaml` file.
fn model_dirs(root: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        let mut holds_model = false;
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.to_string_lossy().ends_with(".esdm.yaml") {
                holds_model = true;
            }
        }
        if holds_model {
            found.push(dir);
        }
    }
    found.sort();
    found
}

#[test]
fn every_example_and_extension_model_loads() {
    let mut dirs = model_dirs(&repo().join("examples"));
    dirs.extend(model_dirs(&spec().join("examples")));
    assert!(dirs.len() >= 15, "found only {} model dirs", dirs.len());

    for dir in &dirs {
        let model = load_model(dir).unwrap_or_else(|e| panic!("{}: {e}", dir.display()));
        assert!(!model.domain.is_empty(), "{}", dir.display());
        assert!(
            !model.aggregates().is_empty(),
            "{} has no aggregate",
            dir.display()
        );
        for aggregate in model.aggregates().into_iter().filter(|a| !a.free) {
            assert!(
                aggregate.state.has(&aggregate.identity_field),
                "{}: {}",
                dir.display(),
                aggregate.name
            );
            assert!(
                !aggregate.events.is_empty(),
                "{}: {}",
                dir.display(),
                aggregate.name
            );
        }
    }
}

#[test]
fn todo_resolves_lifecycles_types_and_the_state_machine() {
    let model = example("todo");
    assert_eq!(model.domain, "todo");
    let task = model.aggregate("tasks", "task").unwrap();
    assert_eq!(task.identity_field, "id");
    assert_eq!(task.non_identity_state().len(), 2);
    assert_eq!(task.state.field("completed").unwrap().default, json!(false));

    let lifecycles: Vec<_> = task
        .commands
        .iter()
        .map(|c| (c.name.as_str(), c.lifecycle))
        .collect();
    assert_eq!(
        lifecycles,
        [
            ("add-task", Lifecycle::Create),
            ("rename-task", Lifecycle::Mutate),
            ("set-completion", Lifecycle::Mutate),
            ("delete-task", Lifecycle::Delete),
        ]
    );
    assert_eq!(
        task.event("task-deleted").unwrap().lifecycle,
        Lifecycle::Delete
    );
    assert_eq!(
        task.event("task-completion-changed").unwrap().r#type,
        "todo.task.task-completion-changed"
    );
    assert!(
        task.event("task-added")
            .unwrap()
            .data
            .field("id")
            .unwrap()
            .is_identity
    );

    let machine = task.state_machine.as_ref().unwrap();
    assert_eq!(machine.transition_target("task-deleted"), Some("deleted"));
    assert_eq!(machine.state_names(), ["open", "deleted"]);
    assert_eq!(machine.admit_for("rename-task").unwrap().from, ["open"]);

    let tasks = model.bounded_context("tasks").unwrap();
    let read_models: Vec<_> = tasks.read_models.iter().map(|r| r.name.as_str()).collect();
    assert_eq!(read_models, ["tasks", "deleted-tasks"]);
    assert_eq!(
        tasks.read_model("tasks").unwrap().paradigm.as_deref(),
        Some("tabular")
    );
    let get_task = tasks.queries.iter().find(|q| q.name == "get-task").unwrap();
    assert_eq!(get_task.read_model, "tasks");
    assert!(get_task.parameters.field("id").unwrap().required);

    let feature = &model.features[0];
    assert_eq!(
        (feature.bounded_context.as_str(), feature.aggregate.as_str()),
        ("tasks", "task")
    );
    assert_eq!(feature.scenarios.len(), 5);
    let reject = &feature.scenarios[4];
    assert_eq!(reject.given.len(), 2);
    assert_eq!(
        reject.rejection_reason.as_deref(),
        Some("a-deleted-task-cannot-be-renamed")
    );
    assert_eq!(feature.scenarios[2].command_data["completed"], json!(true));
}

#[test]
fn manufacturing_carries_feel_guards_and_the_policy_mapping() {
    let model = example("manufacturing");
    let quote = model.aggregate("quoting", "quote").unwrap();
    let machine = quote.state_machine.as_ref().unwrap();
    assert_eq!(machine.initial, "drafted");
    assert_eq!(
        machine.admit_for("send-quote").unwrap().when.as_deref(),
        Some("contains(product, \"c\")")
    );
    assert_eq!(
        machine.admit_for("price-quote").unwrap().from,
        ["drafted", "sent"]
    );
    assert!(machine.states.iter().filter(|s| s.r#final).count() == 2);
    assert_eq!(quote.create_event().unwrap().name, "quote-drafted");

    assert_eq!(model.policies.len(), 1);
    let policy = &model.policies[0];
    assert_eq!(
        (policy.handles[0].bounded_context.as_str(), policy.handles[0].event.as_str()),
        ("intake", "request-submitted")
    );
    assert_eq!(
        (policy.emits[0].aggregate.as_str(), policy.emits[0].command.as_str()),
        ("quote", "draft-quote")
    );
    assert!(policy.mapping.starts_with("{ requestId: id,"));
}

#[test]
fn commerce_and_factory_span_contexts_with_policies() {
    let commerce = example("commerce");
    let contexts: Vec<_> = commerce
        .bounded_contexts
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(contexts, ["sales", "warehouse"]);
    let fulfil = &commerce.policies[0];
    assert_eq!(fulfil.handles[0].event, "order-approved");
    assert_eq!(fulfil.emits[0].bounded_context, "warehouse");
    assert_eq!(fulfil.mapping, "");
    let order_feature = commerce
        .features
        .iter()
        .find(|f| f.name == "order-lifecycle")
        .unwrap();
    assert_eq!(
        order_feature
            .scenarios
            .iter()
            .filter(|s| s.is_rejection())
            .count(),
        2
    );

    let factory = example("factory");
    assert_eq!(factory.bounded_contexts.len(), 5);
    assert_eq!(factory.policies.len(), 4);
    assert_eq!(factory.features.len(), 5);
    assert!(
        factory
            .aggregates()
            .iter()
            .all(|a| a.state_machine.is_some())
    );
}

#[test]
fn orders_has_one_aggregate_with_a_full_lifecycle() {
    let model = example("orders");
    let order = model.aggregate("orders", "order").unwrap();
    assert_eq!(order.events.len(), 4);
    assert_eq!(order.commands.len(), 4);
    assert_eq!(order.commands[0].lifecycle, Lifecycle::Create);
    assert_eq!(model.features[0].scenarios.len(), 6);
}

#[test]
fn extension_examples_resolve_their_specific_parts() {
    let params = extension("0008-query-parameters/model");
    let find = params.bounded_contexts[0]
        .queries
        .iter()
        .find(|q| q.name == "find-companies")
        .unwrap();
    let districts = find.parameters.field("districts").unwrap();
    assert!(districts.is_collection());
    assert_eq!(districts.element.as_ref().unwrap().json_type, "string");
    let sort = find.parameters.field("sort").unwrap();
    assert_eq!((sort.has_default, &sort.default), (true, &json!("name")));

    let dcb = extension("0007-dynamic-consistency-boundary/model");
    assert_eq!(dcb.domain, "accounts");
    let user = dcb.aggregate("identity", "user").unwrap();
    assert_eq!(
        user.state_machine
            .as_ref()
            .unwrap()
            .transition_target("registered"),
        Some("active")
    );

    let external = extension("0010-external-systems/model");
    let contexts: Vec<_> = external
        .bounded_contexts
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(contexts, ["billing", "listing"]);

    let bpmn = extension("2001-bpmn-to-esdm/emitted");
    assert!(
        bpmn.aggregate("orders", "order")
            .unwrap()
            .state_machine
            .is_some()
    );
}

fn field_json(field: &Field) -> Value {
    json!({
        "name": field.name, "type": field.json_type, "required": field.required, "default": field.default,
        "hasDefault": field.has_default, "identity": field.is_identity,
        "nested": field.nested.iter().map(field_json).collect::<Vec<_>>(),
        "element": field.element.as_deref().map(field_json),
    })
}

fn schema_json(schema: &Schema) -> Value {
    Value::Array(schema.iter().map(field_json).collect())
}

/// The model in the shape of the sibling's differential dump script.
fn dump(model: &Model) -> Value {
    json!({
        "domain": model.domain,
        "contexts": model.bounded_contexts.iter().map(|c| json!({
            "name": c.name, "domain": c.domain,
            "aggregates": c.aggregates.iter().map(|a| json!({
                "name": a.name, "ctx": a.bounded_context, "identity": a.identity_field, "state": schema_json(&a.state),
                "events": a.events.iter().map(|e| json!({ "name": e.name, "ctx": e.bounded_context, "agg": e.aggregate,
                    "data": schema_json(&e.data), "lifecycle": e.lifecycle.as_str(), "type": e.r#type })).collect::<Vec<_>>(),
                "commands": a.commands.iter().map(|e| json!({ "name": e.name, "ctx": e.bounded_context, "agg": e.aggregate,
                    "data": schema_json(&e.data), "publishes": e.publishes, "lifecycle": e.lifecycle.as_str() })).collect::<Vec<_>>(),
                "sm": a.state_machine.as_ref().map(|m| json!({ "ctx": m.bounded_context, "agg": m.aggregate, "initial": m.initial,
                    "states": m.states.iter().map(|s| json!([s.name, s.r#final])).collect::<Vec<_>>(),
                    "transitions": m.transitions.iter().map(|t| json!([t.event, t.to])).collect::<Vec<_>>(),
                    "admits": m.admits.iter().map(|x| json!([x.command, x.from, x.when])).collect::<Vec<_>>() })),
            })).collect::<Vec<_>>(),
            "readModels": c.read_models.iter().map(|r| json!({ "name": r.name, "ctx": r.bounded_context, "paradigm": r.paradigm,
                "columns": schema_json(&r.columns),
                "projections": r.projections.iter().map(|p| json!([p.aggregate, p.event, p.rule])).collect::<Vec<_>>() })).collect::<Vec<_>>(),
            "queries": c.queries.iter().map(|q| json!({ "name": q.name, "ctx": q.bounded_context, "readModel": q.read_model,
                "parameters": schema_json(&q.parameters) })).collect::<Vec<_>>(),
        })).collect::<Vec<_>>(),
        "features": model.features.iter().map(|f| json!({ "name": f.name, "ctx": f.bounded_context, "agg": f.aggregate,
            "scenarios": f.scenarios.iter().map(|s| json!({ "name": s.name,
                "given": s.given.iter().map(|g| json!([g.event, g.data])).collect::<Vec<_>>(),
                "command": s.command_name, "data": s.command_data,
                "then": s.then_events.iter().map(|g| json!([g.event, g.data])).collect::<Vec<_>>(),
                "rejection": s.rejection_reason })).collect::<Vec<_>>() })).collect::<Vec<_>>(),
        "policies": model.policies.iter().map(|p| json!([p.name,
            p.handles.iter().map(|h| json!([h.bounded_context, h.aggregate, h.event])).collect::<Vec<_>>(),
            p.emits.iter().map(|c| json!([c.bounded_context, c.aggregate, c.command])).collect::<Vec<_>>(), p.mapping])).collect::<Vec<_>>(),
    })
}

/// Writes one JSON dump per model dir to `$ESDM_MODEL_DUMP_DIR`, for a diff against the sibling.
#[test]
fn dump_models_for_differential_check() {
    let Some(out) = std::env::var_os("ESDM_MODEL_DUMP_DIR") else {
        return;
    };
    let mut dirs = model_dirs(&repo().join("examples"));
    dirs.extend(model_dirs(&spec().join("examples")));
    for dir in dirs {
        let canonical = dir.canonicalize().unwrap();
        let text = canonical.to_string_lossy();
        let name = text.split("/examples/").last().unwrap().replace('/', "_");
        let model = load_model(&dir).unwrap();
        let path = Path::new(&out).join(format!("rs_{name}.json"));
        std::fs::write(path, serde_json::to_string_pretty(&dump(&model)).unwrap()).unwrap();
    }
}
