use serde_json::{Value, json};

use crate::boundaries::BOUNDARIES;
use crate::dcb::{Keys, check as breaks, plan};
use crate::kit::{check, env, load, text, value};

pub fn event(value: &Value) -> (String, Value) {
    (text(value, "type").to_owned(), value["data"].clone())
}

/// The instances the event belongs to, each with the invariant it would break.
pub fn judge(stored: &[(String, Value)], append: &(String, Value), bound: Option<(&str, Keys)>, allowed: &[&str]) -> Vec<Value> {
    let new = std::slice::from_ref(append);
    let mut judged: Vec<Value> = plan(BOUNDARIES, new, bound).iter().map(|i| json!({ "boundary": i.boundary.name, "keys": i.keys, "breaks": breaks(i, stored, new, allowed) })).collect();
    judged.sort_by_key(|j| format!("{}{}", j["boundary"], j["keys"]));
    judged
}

// blueprint-test: V.boundary-check
#[test]
fn v_boundary_check() {
    let suite = load("boundary-check", &["model", "stored", "append", "bound", "allowed"], &[]);
    let models = suite.data["models"].as_object().expect("models");
    assert_eq!(models.keys().collect::<Vec<_>>(), ["courses", "users", "email-change", "library"], "each model has a suite of its own");
    let own = suite.cases.iter().filter(|c| c.input["model"] == env("APP_SUITE"));
    check("boundary-check", own, |c| {
        let stored: Vec<_> = c.input["stored"].as_array().expect("events").iter().map(event).collect();
        let bound = c.input.get("bound").map(|b| (text(b, "boundary"), b["keys"].as_object().expect("keys").clone().into_iter().collect()));
        let allowed: Vec<&str> = c.input["allowed"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
        value(judge(&stored, &event(&c.input["append"]), bound, &allowed))
    });
}
