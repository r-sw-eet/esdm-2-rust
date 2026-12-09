//! The value words of a command's JSON Schema: which are checked when the command comes from outside, and which not.

use esdm_model::{Aggregate, Command, Findings, Model};
use serde_json::{Map, Value};

use super::commands;
use crate::values::judge;

const TYPES: [&str; 7] = ["string", "integer", "number", "boolean", "array", "object", "null"];

/// Words that narrow a value and that no generator checks.
const UNCHECKED: [&str; 25] = [
    "pattern", "allOf", "anyOf", "oneOf", "not", "if", "then", "else", "$ref", "$dynamicRef", "contains", "minContains", "maxContains", "prefixItems",
    "additionalItems", "unevaluatedItems", "additionalProperties", "unevaluatedProperties", "patternProperties", "propertyNames", "minProperties",
    "maxProperties", "dependencies", "dependentRequired", "dependentSchemas",
];

/// Whether a checked word may have this value; nothing for a word that is not checked.
fn admits(word: &str, value: &Value) -> Option<bool> {
    let is_type = |t: &Value| t.as_str().is_some_and(|t| TYPES.contains(&t));
    Some(match word {
        "type" => value.as_array().map_or_else(|| is_type(value), |types| !types.is_empty() && types.iter().all(is_type)),
        "enum" => value.as_array().is_some_and(|known| !known.is_empty()),
        "const" | "items" => true,
        "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" => value.is_number(),
        "multipleOf" => value.as_f64().is_some_and(|n| n > 0.0),
        "minLength" | "maxLength" | "minItems" | "maxItems" => value.as_f64().is_some_and(|n| n >= 0.0 && n.fract() == 0.0),
        "format" => value.is_string(),
        "uniqueItems" => value.is_boolean(),
        "required" => value.as_array().is_some_and(|names| names.iter().all(Value::is_string)),
        "properties" => value.is_object(),
        _ => return None,
    })
}

fn admits_all(schema: &Value) -> bool {
    *schema == Value::Bool(true) || schema.as_object().is_some_and(Map::is_empty)
}

/// One finding per word that is not checked or has a value it cannot have.
fn words(schema: &Value, at: &str, found: &mut Findings) {
    if admits_all(schema) {
        return;
    }
    let Some(schema) = schema.as_object() else {
        found.errors.push(format!("{at} has the schema {schema}, which is none a value can have"));
        return;
    };
    for (word, value) in schema {
        let other_format = word == "format" && !matches!(value.as_str(), Some("date" | "date-time"));
        if UNCHECKED.contains(&word.as_str()) && !admits_all(value) {
            found.warnings.push(format!("{at} has \"{word}\", which is not checked"));
        } else if other_format {
            found.warnings.push(format!("{at} has the format \"{}\", which is not checked", value.as_str().map_or_else(|| value.to_string(), str::to_owned)));
        } else if admits(word, value) == Some(false) {
            found.errors.push(format!("{at} has \"{word}\" with the value {value}"));
        } else if word == "items" {
            words(value, &format!("an item of {at}"), found);
        } else if word == "properties" {
            value.as_object().into_iter().flatten().for_each(|(name, s)| words(s, &format!("\"{name}\" of {at}"), found));
        }
    }
}

fn of_command(aggregate: &Aggregate, command: &Command) -> Findings {
    let mut found = Findings::default();
    let unchecked = |word: &str, value: &Value| UNCHECKED.contains(&word) && !admits_all(value);
    for (word, value) in command.data.raw.iter().filter(|(w, _)| !["type", "properties", "required"].contains(&w.as_str())) {
        if admits(word, value).is_some() || unchecked(word, value) {
            found.warnings.push(format!("its data has \"{word}\", which is not checked"));
        }
    }
    for field in &command.data {
        // The identity is judged by its own rule (1002), so the words of its schema are not asked.
        if !aggregate.free && field.name == aggregate.identity_field {
            for word in field.schema.iter().filter(|(w, v)| *w != "type" && (admits(w, v).is_some() || UNCHECKED.contains(&w.as_str()))).map(|(w, _)| w) {
                found.warnings.push(format!("the identity \"{}\" has \"{word}\", which is not checked", field.name));
            }
            continue;
        }
        let before = found.errors.len();
        let schema = Value::Object(field.schema.clone());
        words(&schema, &format!("\"{}\"", field.name), &mut found);
        if !field.has_default || found.errors.len() > before {
            continue;
        }
        if let Some(issue) = judge(&mut field.default.clone(), &schema).first() {
            found.errors.push(format!("the default {} of \"{}\" {}", field.default, field.name, issue.message));
        }
    }
    let at = |texts: Vec<String>| texts.into_iter().map(|t| format!("core: command \"{}\": {t}", command.name)).collect();
    Findings { errors: at(found.errors), warnings: at(found.warnings) }
}

pub fn findings(model: &Model) -> Findings {
    let mut found = Findings::default();
    commands(model).into_iter().for_each(|(a, c)| found.extend(of_command(a, c)));
    found
}
