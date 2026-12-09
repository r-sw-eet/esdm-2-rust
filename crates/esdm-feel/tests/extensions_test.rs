//! The FEEL the wave of proposals 0006 to 0008 adds: list filters, context literals and
//! `list contains`. Each emitted expression is pasted and evaluated, as in `runtime_test.rs`.

#[path = "../runtime/feel_runtime.rs"]
mod feel_runtime;

use esdm_feel::{Binding, Emitter, FeelType, Names, Node, Type, Wanted, parse, read, schema_type};
use feel_runtime as rt;
use serde_json::{Value, json};

fn scope(name: &str) -> Option<Binding> {
    match name {
        "events" | "email" | "state" | "districts" => Some(Binding::new(name, FeelType::Any, false)),
        _ => None,
    }
}

fn squash(code: &str) -> String {
    code.chars().filter(|c| !c.is_whitespace()).collect()
}

fn names() -> Names {
    let events = json!({ "type": "array", "items": { "type": "object", "properties": { "type": { "type": "string" }, "data": { "type": "object" } } } });
    [("events", schema_type(events.as_object().unwrap())), ("email", Type::Any), ("state", Type::Any), ("districts", Type::Any)].into_iter().collect()
}

fn emitted(feel: &str) -> String {
    let (node, errors) = read(feel, &names(), Wanted::Value);
    assert_eq!(errors, Vec::<String>::new());
    squash(&Emitter::new("rt").value(&node.unwrap(), &scope).unwrap())
}

#[test]
fn a_list_filter_counts_only_the_items_whose_properties_match() {
    let feel = r#"count(events[type = "registered"]) - count(events[type = "removed"]) <= 1"#;
    let code = stringify!(rt::le(&rt::sub(&rt::count(&rt::filter(&rt::val(&events), |_feel_item0: &rt::Value| rt::truthy(&rt::eq(&rt::property(_feel_item0, "type"), &rt::Value::from("registered"))))), &rt::count(&rt::filter(&rt::val(&events), |_feel_item0: &rt::Value| rt::truthy(&rt::eq(&rt::property(_feel_item0, "type"), &rt::Value::from("removed")))))), &rt::Value::from(1_i64)));
    assert_eq!(emitted(feel), squash(code));
    let check = |events: Value| -> Value {
        rt::le(&rt::sub(&rt::count(&rt::filter(&rt::val(&events), |_feel_item0: &rt::Value| rt::truthy(&rt::eq(&rt::property(_feel_item0, "type"), &rt::Value::from("registered"))))), &rt::count(&rt::filter(&rt::val(&events), |_feel_item0: &rt::Value| rt::truthy(&rt::eq(&rt::property(_feel_item0, "type"), &rt::Value::from("removed")))))), &rt::Value::from(1_i64))
    };
    // A filter that ignored its condition would count 3 - 3 and let the third holder through.
    let two_holders = json!([{"type": "registered"}, {"type": "removed"}, {"type": "registered"}, {"type": "registered"}]);
    assert_eq!(check(two_holders), json!(false));
    assert_eq!(check(json!([{"type": "registered"}, {"type": "removed"}, {"type": "registered"}])), json!(true));
}

#[test]
fn a_declared_property_of_the_item_shadows_an_outer_name() {
    let code = emitted("count(events[data.email = email])");
    assert!(code.contains(r#"rt::eq(&rt::property(&rt::property(_feel_item0,"data"),"email"),&rt::val(&email))"#), "{code}");
    let nested = emitted("count(events[count(events[item.type = type]) = 1])");
    assert!(nested.contains(r#"rt::eq(&rt::property(&rt::val(_feel_item1),"type"),&rt::property(_feel_item1,"type"))"#), "{nested}");
}

#[test]
fn an_unchecked_filter_is_not_compiled() {
    assert!(Emitter::new("rt").value(&parse("count(events[type = 1])").unwrap(), &scope).is_err());
}

#[test]
fn list_contains_is_membership_not_substring() {
    assert_eq!(emitted("list contains(districts, \"ML\")"), squash(r#"rt::list_contains(&rt::val(&districts),&rt::Value::from("ML"))"#));
    assert_eq!(rt::list_contains(&json!(["ML", "OQ"]), &json!("ML")), json!(true));
    // The string helper `contains` would say "MLX" contains "ML"; a list does not.
    assert_eq!(rt::list_contains(&json!(["MLX"]), &json!("ML")), json!(false));
    assert_eq!(rt::list_contains(&json!([1, 2]), &json!(2.0)), json!(true));
    assert_eq!(rt::list_contains(&json!("ML"), &json!("ML")), Value::Null);
}

#[test]
fn a_context_literal_keeps_string_keys_and_nests() {
    let node = parse(r#"{ set: { outcome: "expired" }, emit: { "move-to-free-plan": { id: state.id } } }"#).unwrap();
    let Node::Context(entries) = &node else { panic!("not a context: {node:?}") };
    let keys: Vec<&str> = entries.iter().map(|(k, _)| k.as_str()).collect();
    assert_eq!(keys, ["set", "emit"]);
    let Node::Context(emit) = &entries[1].1 else { panic!("emit is no context") };
    assert_eq!(emit[0].0, "move-to-free-plan");
    assert_eq!(read("{ id: state.id }", &names(), Wanted::Value).1, ["a context literal is no value inside an expression"]);
}

#[test]
fn malformed_contexts_and_filters_are_parse_errors() {
    assert!(parse("{ a: 1, a: 2 }").is_err(), "a repeated key must not silently win");
    assert!(parse("{ 1: 2 }").is_err());
    assert!(parse("events[type = 1").is_err());
    assert!(parse("{ a: 1 ").is_err());
}

#[test]
fn a_filter_binds_its_list_and_the_names_of_its_items() {
    let errors = |feel: &str| read(feel, &names(), Wanted::Value).1;
    assert!(errors(r#"count(events[type = "x"])"#).is_empty());
    assert_eq!(errors(r#"count(nope[type = "x"])"#)[0], "unknown field \"nope\"");
    assert_eq!(errors(r#"count(events[kind = "x"])"#), ["unknown field \"kind\""]);
}
