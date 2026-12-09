use esdm_model::Field;
use esdm_model::names::{camel, snake};
use serde_json::Value;

const KEYWORDS: &[&str] = &[
    "as", "async", "await", "break", "const", "continue", "crate", "dyn", "else", "enum", "extern", "false", "fn",
    "for", "gen", "if", "impl", "in", "let", "loop", "match", "mod", "move", "mut", "pub", "ref", "return", "static",
    "struct", "super", "trait", "true", "type", "unsafe", "use", "where", "while", "abstract", "become", "box", "do",
    "final", "macro", "override", "priv", "try", "typeof", "unsized", "virtual", "yield",
];

/// A snake_case Rust identifier for a model name; keywords become raw identifiers.
pub fn ident(name: &str) -> String {
    let mut out = snake(name).replace('-', "_");
    if out.is_empty() || out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    match out.as_str() {
        "self" | "Self" | "crate" | "super" => format!("{out}_"),
        _ if KEYWORDS.contains(&out.as_str()) => format!("r#{out}"),
        _ => out,
    }
}

/// The JSON key the family uses for a field: camelCase of its model name.
pub fn key(name: &str) -> String {
    camel(name)
}

pub fn rust_type(field: &Field) -> &'static str {
    match field.json_type.as_str() {
        "string" => "String",
        "boolean" => "bool",
        "integer" => "i64",
        "number" => "f64",
        "array" => "Vec<serde_json::Value>",
        "object" => "serde_json::Map<String, serde_json::Value>",
        _ => "serde_json::Value",
    }
}

pub fn is_copy(field: &Field) -> bool {
    matches!(field.json_type.as_str(), "boolean" | "integer" | "number")
}

/// `expr`, cloned unless the field's Rust type is `Copy`.
pub fn owned(expr: &str, field: &Field) -> String {
    if is_copy(field) { expr.to_owned() } else { format!("{expr}.clone()") }
}

/// A command field is `Option<T>` unless it is required or carries a default.
pub fn is_optional_input(field: &Field) -> bool {
    !field.required && !field.has_default
}

/// The optional fields with a type of a command, in their wire form, as a Rust slice: a mapped null leaves them out.
pub fn optional_fields(schema: &esdm_model::Schema) -> String {
    let names: Vec<String> = schema.fields.iter().filter(|f| !f.required && f.json_type != "mixed").map(|f| rust_string(&key(&f.name))).collect();
    format!("&[{}]", names.join(", "))
}

/// The Rust value of a field's model default, or the type's empty value.
pub fn default_literal(field: &Field) -> String {
    let value = if field.has_default { &field.default } else { &Value::Null };
    match field.json_type.as_str() {
        "string" => format!("{}.to_owned()", rust_string(value.as_str().unwrap_or_default())),
        "boolean" => value.as_bool().unwrap_or(false).to_string(),
        "integer" => value.as_i64().unwrap_or(0).to_string(),
        "number" => float_literal(value.as_f64().unwrap_or(0.0)),
        "array" if value.is_array() && !value.as_array().is_some_and(Vec::is_empty) => {
            format!("serde_json::json!({value}).as_array().cloned().unwrap_or_default()")
        }
        "array" => "Vec::new()".to_owned(),
        "object" if value.is_object() && !value.as_object().is_some_and(serde_json::Map::is_empty) => {
            format!("serde_json::json!({value}).as_object().cloned().unwrap_or_default()")
        }
        "object" => "serde_json::Map::new()".to_owned(),
        _ if value.is_null() => "serde_json::Value::Null".to_owned(),
        _ => format!("serde_json::json!({value})"),
    }
}

/// The JSON a read-model row gets for a column no event fills: its default if it has one, else null.
pub fn json_default(field: &Field) -> Value {
    if field.has_default {
        return field.default.clone();
    }
    if !field.required {
        return Value::Null;
    }
    match field.json_type.as_str() {
        "string" => Value::from(""),
        "boolean" => Value::from(false),
        "integer" | "number" => Value::from(0),
        "array" => Value::Array(Vec::new()),
        "object" => Value::Object(serde_json::Map::new()),
        _ => Value::Null,
    }
}

pub fn float_literal(value: f64) -> String {
    let text = format!("{value:?}");
    if text.contains('.') || text.contains('e') || text.contains("inf") || text.contains("NaN") {
        text
    } else {
        format!("{text}.0")
    }
}

/// A Rust string literal.
pub fn rust_string(value: &str) -> String {
    format!("{value:?}")
}

/// A field's model default as JSON, else its type's empty value (never null for a typed field).
pub fn json_value_default(field: &Field) -> Value {
    if field.has_default {
        return field.default.clone();
    }
    match field.json_type.as_str() {
        "string" => Value::from(""),
        "boolean" => Value::from(false),
        "integer" | "number" => Value::from(0),
        "array" => Value::Array(Vec::new()),
        "object" => Value::Object(serde_json::Map::new()),
        _ => Value::Null,
    }
}
