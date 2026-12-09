//! Query parameters (proposal 0008): the request checked against the query's JSON Schema, the
//! constraint filters, the order and the pages, answered as `{ items, total }`.
#![allow(dead_code, reason = "an app uses only the query shapes its model has")]

use mongodb::bson::{Bson, Document, doc};
use serde_json::{Map, Value, json};
use unicode_normalization::UnicodeNormalization;

use crate::AppState;
use crate::error::ApiError;
use crate::projection::document;
use crate::rows::ReadModel;

/// One applied-when-present constraint: the row fields its rule names, and its filter document.
pub type Filter = (&'static [&'static str], Value);

fn refuse(query: &str, parameter: &str, message: String) -> ApiError {
    ApiError::bad_parameter(query, parameter, message, "INVALID_PARAMETER")
}

/// M14 `parse_params`: the parameters of the request, typed by `schema` (`{ properties, required }`), defaults filled in.
/// An unknown key, a value of the wrong type or one that breaks the schema is a `400`.
pub fn parse_params(query: &str, schema: &Value, raw: Option<&str>) -> Result<Map<String, Value>, ApiError> {
    let none = Map::new();
    let properties = schema["properties"].as_object().unwrap_or(&none);
    let given: Vec<(String, String)> = url::form_urlencoded::parse(raw.unwrap_or_default().as_bytes()).into_owned().collect();
    if let Some(key) = given.iter().map(|(key, _)| key).filter(|key| !properties.contains_key(*key)).min() {
        return Err(ApiError::bad_parameter(query, key, format!("{key} is not a parameter of {query}"), "UNKNOWN_PARAMETER"));
    }
    let mut out = Map::new();
    for (key, definition) in properties {
        let mut values = given.iter().filter(|(name, _)| name == key).map(|(_, value)| value.as_str());
        let typed = |definition: &Value, text: &str| convert(query, key, definition["type"].as_str().unwrap_or("string"), text);
        let Some(first) = values.next() else {
            if let Some(default) = definition.get("default") {
                out.insert(key.clone(), check(query, key, definition, default.clone())?);
            } else if schema["required"].as_array().is_some_and(|required| required.iter().any(|name| name == key)) {
                return Err(refuse(query, key, format!("{key} is required")));
            }
            continue;
        };
        let value = if definition["type"] == "array" {
            Value::Array(std::iter::once(first).chain(values).map(|text| typed(&definition["items"], text)).collect::<Result<_, _>>()?)
        } else if values.next().is_some() {
            return Err(refuse(query, key, format!("{key} takes one value")));
        } else {
            typed(definition, first)?
        };
        out.insert(key.clone(), check(query, key, definition, value)?);
    }
    Ok(out)
}

/// The largest number every JSON reader holds exactly.
const SAFE_INTEGER: i64 = (1 << 53) - 1;

fn convert(query: &str, key: &str, ty: &str, text: &str) -> Result<Value, ApiError> {
    let digits = |t: &str| !t.is_empty() && t.bytes().all(|c| c.is_ascii_digit());
    let integer = |t: &str| {
        let t = t.strip_prefix('-').unwrap_or(t);
        digits(t) && (t == "0" || !t.starts_with('0'))
    };
    match ty {
        "integer" if !integer(text) => Err(refuse(query, key, format!("{key} must be an integer"))),
        // Only a page has no upper limit: one beyond the last is empty (0008 section 5).
        "integer" if key == "page" => Ok(Value::from(text.parse().unwrap_or(if text.starts_with('-') { i64::MIN } else { i64::MAX }))),
        "integer" => text
            .parse::<i64>()
            .ok()
            .filter(|n| (-SAFE_INTEGER..=SAFE_INTEGER).contains(n))
            .map(Value::from)
            .ok_or_else(|| refuse(query, key, format!("{key} must be an integer"))),
        "number" => {
            let (mantissa, exponent) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
            let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, "0"));
            let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            let number = text.parse::<f64>().ok().filter(|f| integer(whole) && digits(fraction) && digits(exponent) && f.is_finite());
            // -0 reads as 0.
            number.map(|n| Value::from(n + 0.0)).ok_or_else(|| refuse(query, key, format!("{key} must be a number")))
        }
        "boolean" => match text {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Err(refuse(query, key, format!("{key} must be true or false"))),
        },
        _ => Ok(Value::String(text.nfc().collect())),
    }
}

/// The value by the words of its schema, with its date-times in UTC.
fn check(query: &str, key: &str, definition: &Value, mut value: Value) -> Result<Value, ApiError> {
    match crate::values::judge(&mut value, definition).first() {
        None => Ok(value),
        Some(issue) => Err(refuse(query, key, format!("{key} {}", told(issue, definition)))),
    }
}

/// What a parameter must be, by the word that its value breaks.
fn told(issue: &crate::values::Issue, definition: &Value) -> String {
    let words = issue.path.iter().fold(definition, |at, _| &at["items"]);
    let broken = issue.message.strip_prefix("breaks ").and_then(|rest| rest.split(':').next()).unwrap_or_default();
    let asked = &words[broken];
    let plain = |value: &Value| match value {
        Value::String(text) => text.clone(),
        Value::Number(n) => n.as_f64().filter(|f| f.fract() == 0.0 && f.abs() < 1e15).map_or_else(|| n.to_string(), |f| (f as i64).to_string()),
        other => other.to_string(),
    };
    match broken {
        "minimum" => format!("must be at least {}", plain(asked)),
        "maximum" => format!("must be at most {}", plain(asked)),
        "maxLength" => format!("must be at most {} characters", plain(asked)),
        "enum" => format!("must be one of: {}", asked.as_array().into_iter().flatten().map(plain).collect::<Vec<_>>().join(" | ")),
        "format" => format!("must be a {}", plain(asked)),
        _ => issue.message.clone(),
    }
}

/// A constraint applies only when every parameter it names is present (0008 section 2).
pub fn present(params: &Map<String, Value>, names: &[&str]) -> bool {
    names.iter().all(|n| params.contains_key(*n))
}

/// Every filter, or every filter but those that name `field` (a facet ignores its own filter).
pub fn combined(filters: &[Filter], except: Option<&str>) -> Document {
    let parts: Vec<Value> = filters
        .iter()
        .filter(|(fields, _)| except.is_none_or(|f| !fields.contains(&f)))
        .map(|(_, filter)| filter.clone())
        .collect();
    match parts.len() {
        0 => Document::new(),
        1 => document(parts.into_iter().next().unwrap_or_default()),
        _ => document(json!({ "$and": parts })),
    }
}

/// The sort document: each `(field, direction)` in turn, then the key (`_id`) ascending.
pub fn order(keys: &[(&str, i32)]) -> Document {
    let mut sort = Document::new();
    for (field, direction) in keys {
        sort.insert(*field, *direction);
    }
    sort.insert("_id", 1);
    sort
}

/// The page a list asks for, as its size and the rows before it.
pub fn paging(params: &Map<String, Value>) -> (u64, u64) {
    let number = |key: &str, default: u64| params.get(key).and_then(Value::as_u64).unwrap_or(default);
    let size = number("pageSize", 50);
    (size, (number("page", 1).max(1) - 1).saturating_mul(size))
}

/// M14 `run` of a list query: one page in `sort` order, and how many rows match across all pages.
pub async fn run(app: &AppState, model: &ReadModel, filters: &[Filter], sort: Document, params: &Map<String, Value>) -> Result<Value, ApiError> {
    let (size, before) = paging(params);
    answer(app, model, filters, sort, size, before).await
}

/// A one-row query: the first match in key order, or none, never `404` (0008 section 5). Its total says whether the key
/// is ambiguous.
pub async fn one(app: &AppState, model: &ReadModel, filters: &[Filter]) -> Result<Value, ApiError> {
    answer(app, model, filters, order(&[]), 1, 0).await
}

async fn answer(app: &AppState, model: &ReadModel, filters: &[Filter], sort: Document, size: u64, before: u64) -> Result<Value, ApiError> {
    let (found, total) = crate::rows::page(&app.db, model, combined(filters, None), sort, size, before).await?;
    Ok(json!({ "items": found.into_iter().map(|row| shown(model, row)).collect::<Vec<_>>(), "total": total }))
}

/// A stored row as an answer shows it: the columns in model order, null where the row has none.
pub fn shown(model: &ReadModel, mut row: Document) -> Value {
    Value::Object(model.columns.iter().map(|name| ((*name).to_owned(), row.remove(*name).map_or(Value::Null, Bson::into_relaxed_extjson))).collect())
}

/// What a comparison of a parameter with a literal leaves: every row, or none (0008 section 2).
pub fn given(holds: bool) -> Value {
    if holds { json!({}) } else { json!({ "_id": { "$exists": false } }) }
}

/// The sort copy of each sorted text field of a row (`_sort.<field>`).
pub fn sort_copies(row: &Document, sorted: &[&str]) -> Document {
    sorted.iter().map(|field| ((*field).to_owned(), Bson::from(crate::text_runtime::sort_copy(row.get_str(field).unwrap_or_default())))).collect()
}

/// M14 `reindex` of a read model without a search: the sort copies of a row.
pub fn reindex(row: &Document, sorted: &[&str]) -> Document {
    doc! { "_sort": sort_copies(row, sorted) }
}
