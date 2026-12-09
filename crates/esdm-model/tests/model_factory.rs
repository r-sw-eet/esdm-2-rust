use esdm_model::{Lifecycle, ModelError, ModelOptions, RawDocument, create_model, lifecycle_from_name};
use serde_json::{Value, json};

fn doc(value: Value) -> RawDocument {
    value.as_object().unwrap().clone()
}

fn documents() -> Vec<RawDocument> {
    vec![
        doc(json!({ "kind": "domain", "name": "shop" })),
        doc(json!({ "kind": "bounded-context", "name": "sales" })),
        doc(json!({
            "kind": "aggregate",
            "name": "order",
            "scope": { "boundedContext": "sales" },
            "identifiedBy": { "field": "order-id" },
            "state": {
                "type": "object",
                "properties": {
                    "order-id": { "type": "string" },
                    "total": { "type": "number", "default": 0 },
                    "paid": { "type": "boolean" }
                },
                "required": ["order-id"]
            }
        })),
        doc(json!({
            "kind": "command",
            "name": "place-order",
            "scope": { "boundedContext": "sales", "aggregate": "order" },
            "data": { "type": "object", "properties": { "total": { "type": "number" } }, "required": ["total"] },
            "publishes": ["order-placed"]
        })),
        doc(json!({
            "kind": "command",
            "name": "pay-order",
            "scope": { "boundedContext": "sales", "aggregate": "order" },
            "data": { "type": "object", "properties": { "order-id": { "type": "string" } }, "required": ["order-id"] },
            "publishes": ["order-paid"],
            "metadata": { "annotations": { "esdm-extensions.io/lifecycle": "mutate" } }
        })),
        doc(json!({
            "kind": "event",
            "name": "order-placed",
            "scope": { "boundedContext": "sales", "aggregate": "order" },
            "data": {
                "type": "object",
                "properties": { "order-id": { "type": "string" }, "total": { "type": "number" } },
                "required": ["order-id", "total"]
            }
        })),
        doc(json!({
            "kind": "event",
            "name": "order-paid",
            "scope": { "boundedContext": "sales", "aggregate": "order" },
            "data": { "type": "object", "properties": { "order-id": { "type": "string" } }, "required": ["order-id"] }
        })),
        doc(json!({
            "kind": "state-machine",
            "name": "order-lifecycle",
            "scope": { "boundedContext": "sales", "aggregate": "order" },
            "initial": "placed",
            "states": [{ "name": "placed" }, { "name": "paid", "final": true }],
            "transitions": [{ "on": "order-paid", "to": "paid" }],
            "admits": [{ "command": "pay-order", "from": ["placed"], "when": "total > 0" }]
        })),
        doc(json!({
            "kind": "read-model",
            "name": "order-list",
            "scope": { "boundedContext": "sales" },
            "schema": {
                "type": "object",
                "properties": { "order-id": { "type": "string" }, "total": { "type": "number" } },
                "required": ["order-id"]
            },
            "projections": [
                { "aggregate": "order", "event": "order-placed" },
                { "aggregate": "order", "event": "order-paid" }
            ]
        })),
        doc(json!({
            "kind": "query",
            "name": "list-orders",
            "scope": { "boundedContext": "sales" },
            "readModel": "order-list",
            "parameters": {}
        })),
    ]
}

#[test]
fn wires_aggregates_commands_events_and_the_state_machine() {
    let model = create_model(&documents(), &ModelOptions::default()).unwrap();

    assert_eq!(model.domain, "shop");
    let order = model.aggregate("sales", "order").unwrap();
    assert_eq!(order.identity_field, "order-id");
    assert!(order.state.field("order-id").unwrap().is_identity);
    assert!(order.state.field("total").unwrap().has_default);

    // place-order matches the create-verb heuristic; the event inherits it.
    let lifecycles: Vec<_> = order.commands.iter().map(|c| c.lifecycle).collect();
    assert_eq!(lifecycles, [Lifecycle::Create, Lifecycle::Mutate]);
    assert_eq!(
        order.event("order-placed").unwrap().lifecycle,
        Lifecycle::Create
    );
    assert_eq!(
        order.event("order-paid").unwrap().lifecycle,
        Lifecycle::Mutate
    );
    assert_eq!(
        order.event("order-placed").unwrap().r#type,
        "shop.order.order-placed"
    );
    assert_eq!(order.create_event().unwrap().name, "order-placed");

    let machine = order.state_machine.as_ref().unwrap();
    assert_eq!(machine.initial, "placed");
    assert_eq!(machine.transition_target("order-paid"), Some("paid"));
    assert_eq!(
        machine.admit_for("pay-order").unwrap().when.as_deref(),
        Some("total > 0")
    );
    assert!(machine.states[1].r#final);
}

#[test]
fn wires_read_models_and_queries_into_the_context() {
    let model = create_model(&documents(), &ModelOptions::default()).unwrap();
    let sales = model.bounded_context("sales").unwrap();

    let read_model = sales.read_model("order-list").unwrap();
    assert_eq!(read_model.projections.len(), 2);
    assert!(read_model.projects_event("order-paid"));
    let queries: Vec<_> = sales.queries.iter().map(|q| q.name.as_str()).collect();
    assert_eq!(queries, ["list-orders"]);
}

#[test]
fn rejects_a_model_without_a_domain_document() {
    let err = create_model(&[doc(json!({ "kind": "bounded-context", "name": "x" }))], &ModelOptions::default()).unwrap_err();
    assert!(matches!(err, ModelError::NoDomain));
    assert!(err.to_string().contains("no `domain` document"));
}

#[test]
fn rejects_an_invalid_lifecycle_annotation() {
    let mut docs = documents();
    docs[3].insert(
        "metadata".into(),
        json!({ "annotations": { "esdm-extensions.io/lifecycle": "explode" } }),
    );
    let err = create_model(&docs, &ModelOptions::default()).unwrap_err();
    assert_eq!(err.to_string(), "place-order: \"explode\" is not a valid lifecycle (create, mutate or delete)");
}

#[test]
fn lifecycle_heuristic_reads_the_first_segment() {
    assert_eq!(
        lifecycle_from_name("submit_request", None).unwrap(),
        Lifecycle::Create
    );
    assert_eq!(
        lifecycle_from_name("cancel-order", None).unwrap(),
        Lifecycle::Delete
    );
    assert_eq!(
        lifecycle_from_name("added-thing", None).unwrap(),
        Lifecycle::Mutate
    );
    assert_eq!(
        lifecycle_from_name("add-task", Some("delete")).unwrap(),
        Lifecycle::Delete
    );
}

#[test]
fn event_annotations_override_type_and_lifecycle() {
    let mut docs = documents();
    let annotations = json!({ "annotations": {
        "cloudevents.type": "com.example.paid",
        "esdm-extensions.io/lifecycle": "delete"
    } });
    docs[6].insert("metadata".into(), annotations);
    let model = create_model(&docs, &ModelOptions::default()).unwrap();
    let paid = model
        .aggregate("sales", "order")
        .unwrap()
        .event("order-paid")
        .unwrap();
    assert_eq!(paid.r#type, "com.example.paid");
    assert_eq!(paid.lifecycle, Lifecycle::Delete);
}

#[test]
fn keeps_nested_properties_and_array_elements() {
    let mut docs = documents();
    docs[2]["state"]["properties"]["address"] = json!({
        "type": "object",
        "properties": { "city": { "type": "string" } },
        "required": ["city"]
    });
    docs[2]["state"]["properties"]["tags"] =
        json!({ "type": "array", "items": { "type": "string" } });
    docs[2]["state"]["properties"]["blob"] = json!({});
    let model = create_model(&docs, &ModelOptions::default()).unwrap();
    let state = &model.aggregate("sales", "order").unwrap().state;

    let city = state.field("address").unwrap().property("city").unwrap();
    assert!(city.required);
    let tags = state.field("tags").unwrap();
    assert!(tags.is_collection());
    assert_eq!(tags.element.as_ref().unwrap().name, "item");
    assert_eq!(tags.element.as_ref().unwrap().json_type, "string");
    assert_eq!(state.field("blob").unwrap().json_type, "mixed");
}

#[test]
fn skips_events_and_commands_of_unknown_aggregates_and_creates_implicit_contexts() {
    let mut docs = documents();
    docs.push(doc(json!({ "kind": "event", "name": "ghost", "scope": { "boundedContext": "nowhere", "aggregate": "x" } })));
    docs.push(doc(
        json!({ "kind": "query", "name": "q", "scope": {}, "readModel": "r" }),
    ));
    let model = create_model(&docs, &ModelOptions::default()).unwrap();
    let names: Vec<_> = model
        .bounded_contexts
        .iter()
        .map(|c| c.name.as_str())
        .collect();
    assert_eq!(names, ["sales", "default"]);
    assert_eq!(model.aggregates().len(), 1);
}

#[test]
fn reads_policies_and_aggregate_features() {
    let mut docs = documents();
    docs.push(doc(json!({
        "kind": "policy",
        "name": "auto-pay",
        "metadata": { "annotations": { "esdm-extensions.io/mapping": "{ orderId: order-id }" } },
        "handles": [{ "boundedContext": "sales", "aggregate": "order", "event": "order-placed" }],
        "emits": { "aggregate": "order", "command": "pay-order" }
    })));
    docs.push(doc(json!({
        "kind": "feature",
        "name": "order-lifecycle",
        "scope": { "boundedContext": "sales", "aggregate": "order" },
        "scenarios": [
            {
                "name": "pay",
                "given": [{ "event": "order-placed", "data": { "order-id": "o1", "total": 5 } }],
                "when": { "command": "pay-order", "data": { "order-id": "o1" } },
                "then": { "events": [{ "event": "order-paid", "data": { "order-id": "o1" } }] }
            },
            { "name": "no", "when": { "command": "pay-order" }, "then": { "rejection": {} } }
        ]
    })));
    docs.push(doc(
        json!({ "kind": "feature", "name": "read-side", "scope": { "readModel": "order-list" } }),
    ));
    let model = create_model(&docs, &ModelOptions::default()).unwrap();

    assert_eq!(model.policies.len(), 1);
    let policy = &model.policies[0];
    assert_eq!(policy.handles[0].event, "order-placed");
    assert_eq!((policy.emits[0].bounded_context.as_str(), policy.emits[0].command.as_str()), ("default", "pay-order"));
    assert_eq!(policy.mapping, "{ orderId: order-id }");

    assert_eq!(model.features.len(), 1);
    let scenarios = &model.features[0].scenarios;
    assert_eq!(scenarios[0].given[0].data["total"], 5);
    assert_eq!(scenarios[0].then_events[0].event, "order-paid");
    assert!(!scenarios[0].is_rejection());
    assert_eq!(scenarios[1].rejection_reason.as_deref(), Some("rejected"));
}
