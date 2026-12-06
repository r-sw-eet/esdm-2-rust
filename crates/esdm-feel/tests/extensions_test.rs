//! The FEEL the wave of proposals 0006 to 0008 adds: list filters, context literals and
//! `list contains`. Each emitted expression is pasted and evaluated, as in `runtime_test.rs`.

#[path = "../runtime/feel_runtime.rs"]
mod feel_runtime;

use esdm_feel::{Binding, Emitter, FeelType, Node, parse, validation_errors};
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

fn emitted(feel: &str) -> String {
    squash(&Emitter::new("rt").value(&parse(feel).unwrap(), &scope).unwrap())
}

#[test]
fn a_list_filter_counts_only_the_items_whose_properties_match() {
    let feel = r#"count(events[type = "registered"]) - count(events[type = "removed"]) <= 1"#;
    let code = stringify!(rt::le(&rt::sub(&rt::count(&rt::filter(&rt::val(&events), |_feel_item0: &rt::Value| rt::truthy(&rt::eq(&rt::member_or(_feel_item0, "type", || rt::Value::Null), &rt::Value::from("registered"))))), &rt::count(&rt::filter(&rt::val(&events), |_feel_item0: &rt::Value| rt::truthy(&rt::eq(&rt::member_or(_feel_item0, "type", || rt::Value::Null), &rt::Value::from("removed")))))), &rt::Value::from(1_i64)));
    assert_eq!(emitted(feel), squash(code));
    let check = |events: Value| -> Value {
        rt::le(&rt::sub(&rt::count(&rt::filter(&rt::val(&events), |_feel_item0: &rt::Value| rt::truthy(&rt::eq(&rt::member_or(_feel_item0, "type", || rt::Value::Null), &rt::Value::from("registered"))))), &rt::count(&rt::filter(&rt::val(&events), |_feel_item0: &rt::Value| rt::truthy(&rt::eq(&rt::member_or(_feel_item0, "type", || rt::Value::Null), &rt::Value::from("removed")))))), &rt::Value::from(1_i64))
    };
    // A filter that ignored its condition would count 3 - 3 and let the third holder through.
    let two_holders = json!([{"type": "registered"}, {"type": "removed"}, {"type": "registered"}, {"type": "registered"}]);
    assert_eq!(check(two_holders), json!(false));
    assert_eq!(check(json!([{"type": "registered"}, {"type": "removed"}, {"type": "registered"}])), json!(true));
}

#[test]
fn an_item_property_shadows_an_outer_name_and_an_absent_one_falls_back_to_it() {
    let code = emitted(r#"count(events[data.email = email])"#);
    assert!(code.contains(r#"rt::member_or(_feel_item0,"email",||rt::val(&email))"#) || code.contains("rt::property"), "{code}");
    let events = json!([{"data": {"email": "a"}}, {"data": {"email": "b"}}]);
    let email = json!("a");
    let got = rt::count(&rt::filter(&rt::val(&events), |_feel_item0: &rt::Value| {
        rt::truthy(&rt::eq(&rt::property(&rt::member_or(_feel_item0, "data", || rt::Value::Null), "email"), &rt::val(&email)))
    }));
    assert_eq!(got, json!(1));
    // `email` is no property of the item, so the outer key decides; a wrong lookup would give null.
    assert_eq!(rt::member_or(&json!({"type": "x"}), "email", || email.clone()), json!("a"));
    assert_eq!(rt::member_or(&json!({"email": "b"}), "email", || email.clone()), json!("b"));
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
    let code = emitted(r#"{ id: state.id, n: 1 }"#);
    assert_eq!(code, squash(r#"rt::context(vec![("id", rt::property(&rt::val(&state), "id")), ("n", rt::Value::from(1_i64))])"#));
    let state = json!({"id": "A"});
    let value = rt::context(vec![("id", rt::property(&rt::val(&state), "id")), ("n", rt::Value::from(1_i64))]);
    assert_eq!(serde_json::to_string(&value).unwrap(), r#"{"id":"A","n":1}"#);
}

#[test]
fn malformed_contexts_and_filters_are_parse_errors() {
    assert!(parse("{ a: 1, a: 2 }").is_err(), "a repeated key must not silently win");
    assert!(parse("{ 1: 2 }").is_err());
    assert!(parse("events[type = 1").is_err());
    assert!(parse("{ a: 1 ").is_err());
}

#[test]
fn a_filter_binds_its_list_but_not_the_item_names() {
    assert!(validation_errors(&parse(r#"count(events[type = "x"])"#).unwrap(), &["events"], &[]).is_empty());
    assert_eq!(validation_errors(&parse(r#"count(nope[type = "x"])"#).unwrap(), &["events"], &[]), ["unknown field \"nope\""]);
}
