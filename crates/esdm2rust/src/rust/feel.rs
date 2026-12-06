use std::collections::HashMap;

use esdm_feel::{Binding, Emitter, FeelType};
use esdm_model::{Aggregate, Field, Schema};
use serde_json::{Value, json};

use super::types::{ident, key, rust_string};

pub const RUNTIME: &str = esdm_feel::RUNTIME_SOURCE;

fn feel_type(field: &Field) -> FeelType {
    match field.json_type.as_str() {
        "string" => FeelType::String,
        "integer" => FeelType::Integer,
        "number" => FeelType::Number,
        "boolean" => FeelType::Boolean,
        "array" => FeelType::List(Box::new(field.element.as_deref().map_or(FeelType::Any, feel_type))),
        "object" => FeelType::Object,
        _ => FeelType::Any,
    }
}

/// A 0001 `admits[].when` guard as a Rust boolean expression over `state`.
pub fn guard(aggregate: &Aggregate, when: &str) -> Result<String, String> {
    let node = esdm_feel::parse(when).map_err(|e| e.to_string())?;
    let mut allowed: Vec<&str> = aggregate.state.fields.iter().map(|f| f.name.as_str()).collect();
    allowed.push("status");
    let types: Vec<(&str, &str)> = aggregate.state.fields.iter().map(|f| (f.name.as_str(), f.json_type.as_str())).collect();
    esdm_feel::validate(&node, &allowed, &types).map_err(|e| e.errors.join("; "))?;
    let scope = |name: &str| -> Option<Binding> {
        if name == "status" && aggregate.state_machine.is_some() && !aggregate.state.has("status") {
            return Some(Binding::new("state.status", FeelType::String, true));
        }
        aggregate.state.field(name).map(|f| Binding::new(format!("state.{}", ident(&f.name)), feel_type(f), false))
    };
    Emitter::default().guard(&node, &scope).map_err(|e| e.to_string())
}

/// A 0005 reaction mapping: command field name to a Rust expression for its JSON value, read from `p`.
pub fn mapping(text: &str, event: &Schema) -> Result<HashMap<String, String>, String> {
    let mapping = esdm_feel::parse_mapping(text).map_err(|e| e.to_string())?;
    let allowed: Vec<&str> = event.fields.iter().map(|f| f.name.as_str()).collect();
    let types: Vec<(&str, &str)> = event.fields.iter().map(|f| (f.name.as_str(), f.json_type.as_str())).collect();
    esdm_feel::validate_mapping(&mapping, &allowed, &types).map_err(|e| e.errors.join("; "))?;
    let scope = |name: &str| -> Option<Binding> {
        event.field(name).map(|f| Binding::new(format!("p[{}]", rust_string(&key(&f.name))), feel_type(f), false))
    };
    let emitter = Emitter::default();
    mapping
        .entries
        .iter()
        .map(|(field, node)| emitter.value(node, &scope).map(|expr| (field.clone(), expr)).map_err(|e| e.to_string()))
        .collect()
}

/// Per-field value hints for the console, derived from the aggregate's FEEL guards.
pub fn field_hints(aggregate: &Aggregate) -> HashMap<String, Value> {
    let Some(machine) = &aggregate.state_machine else {
        return HashMap::new();
    };
    let guards: Vec<&str> = machine.admits.iter().filter_map(|a| a.when.as_deref()).collect();
    esdm_feel::hints(&guards)
        .into_iter()
        .map(|h| (h.field, json!({ "temporal": h.temporal, "values": h.values, "rules": h.rules })))
        .collect()
}
