//! Query parameters (proposal 0008): the request checked against the query's JSON Schema, the
//! constraint filters, the order and the pages, answered as `{ items, total }`.
#![allow(dead_code, reason = "an app uses only the query shapes its model has")]

use mongodb::{Collection, Database};
use mongodb::bson::{Bson, Document, doc};
use serde_json::{Map, Value, json};
use unicode_normalization::UnicodeNormalization;

use crate::AppState;
use crate::error::ApiError;
use crate::projection::{document, row_to_json};

/// One applied-when-present constraint: the row fields its rule names, and its filter document.
pub type Filter = (&'static [&'static str], Value);

fn refuse(query: &str, parameter: &str, message: String) -> ApiError {
    ApiError::bad_parameter(query, parameter, message, "INVALID_PARAMETER")
}

/// The request's parameters, typed by `schema` (`{ query, properties, required }`), defaults filled
/// in. An unknown key, a value of the wrong type or one that breaks the schema is a `400`.
pub fn parse_params(raw: Option<&str>, schema: &str) -> Result<Map<String, Value>, ApiError> {
    let schema: Value = serde_json::from_str(schema).expect("the generator writes a valid schema");
    let query = schema["query"].as_str().unwrap_or_default();
    let properties = schema["properties"].as_object().cloned().unwrap_or_default();
    let required: Vec<&str> = schema["required"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
    let mut given: Map<String, Value> = Map::new();
    for (key, value) in url::form_urlencoded::parse(raw.unwrap_or_default().as_bytes()) {
        let values = given.entry(key.into_owned()).or_insert_with(|| Value::Array(Vec::new()));
        if let Value::Array(list) = values {
            list.push(Value::from(value.into_owned()));
        }
    }
    let mut unknown: Vec<&String> = given.keys().filter(|k| !properties.contains_key(*k)).collect();
    unknown.sort();
    if let Some(key) = unknown.first() {
        return Err(ApiError::bad_parameter(query, key, format!("{key} is not a parameter of {query}"), "UNKNOWN_PARAMETER"));
    }
    let mut out = Map::new();
    for (key, definition) in &properties {
        let values: Vec<&str> = given.get(key).and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str).collect();
        if values.is_empty() {
            if let Some(default) = definition.get("default") {
                out.insert(key.clone(), default.clone());
            } else if required.contains(&key.as_str()) {
                return Err(refuse(query, key, format!("{key} is required")));
            }
            continue;
        }
        let value = if definition["type"] == "array" {
            let item = definition["items"]["type"].as_str().unwrap_or("string");
            Value::Array(values.iter().map(|v| convert(query, key, item, v)).collect::<Result<_, _>>()?)
        } else if values.len() > 1 {
            return Err(refuse(query, key, format!("{key} takes one value")));
        } else {
            let value = convert(query, key, definition["type"].as_str().unwrap_or("string"), values[0])?;
            check(query, key, definition, &value)?;
            value
        };
        out.insert(key.clone(), value);
    }
    Ok(out)
}

fn convert(query: &str, key: &str, ty: &str, text: &str) -> Result<Value, ApiError> {
    let digits = |t: &str| !t.is_empty() && t.chars().all(|c| c.is_ascii_digit());
    let integer = |t: &str| digits(t.strip_prefix('-').unwrap_or(t));
    match ty {
        "integer" => text.parse::<i64>().ok().filter(|_| integer(text)).map(Value::from).ok_or_else(|| refuse(query, key, format!("{key} must be an integer"))),
        "number" => {
            let (mantissa, exponent) = text.split_once(['e', 'E']).unwrap_or((text, "0"));
            let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, "0"));
            let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            let ok = integer(whole) && digits(fraction) && digits(exponent);
            text.parse::<f64>()
                .ok()
                .filter(|f| ok && f.is_finite())
                .and_then(serde_json::Number::from_f64)
                .map(Value::Number)
                .ok_or_else(|| refuse(query, key, format!("{key} must be a number")))
        }
        "boolean" => match text {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Err(refuse(query, key, format!("{key} must be true or false"))),
        },
        _ => Ok(Value::String(text.nfc().collect())),
    }
}

fn bound(value: &Value) -> String {
    value.as_f64().map_or_else(|| value.to_string(), |f| if f.fract() == 0.0 { format!("{}", f as i64) } else { f.to_string() })
}

fn check(query: &str, key: &str, definition: &Value, value: &Value) -> Result<(), ApiError> {
    if let (Some(x), Some(min)) = (value.as_f64(), definition["minimum"].as_f64())
        && x < min
    {
        return Err(refuse(query, key, format!("{key} must be at least {}", bound(&definition["minimum"]))));
    }
    if let (Some(x), Some(max)) = (value.as_f64(), definition["maximum"].as_f64())
        && x > max
    {
        return Err(refuse(query, key, format!("{key} must be at most {}", bound(&definition["maximum"]))));
    }
    if let (Some(text), Some(max)) = (value.as_str(), definition["maxLength"].as_u64())
        && text.chars().count() as u64 > max
    {
        return Err(refuse(query, key, format!("{key} must be at most {max} characters")));
    }
    if let Some(allowed) = definition["enum"].as_array()
        && !allowed.contains(value)
    {
        let names: Vec<String> = allowed.iter().map(|v| v.as_str().map_or_else(|| v.to_string(), str::to_owned)).collect();
        return Err(refuse(query, key, format!("{key} must be one of: {}", names.join(" | "))));
    }
    Ok(())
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

fn number(params: &Map<String, Value>, key: &str, default: u64) -> u64 {
    params.get(key).and_then(Value::as_u64).unwrap_or(default)
}

/// M14 `run` of a list query: one page in `sort` order, and how many rows match across all pages.
pub async fn run(
    app: &AppState,
    collection: &str,
    filters: &[Filter],
    sort: Document,
    params: &Map<String, Value>,
) -> Result<Value, ApiError> {
    let page = number(params, "page", 1).max(1);
    let size = number(params, "pageSize", 50);
    let (found, total) = crate::rows::page(&app.db, collection, combined(filters, None), sort, size, (page - 1).saturating_mul(size)).await?;
    Ok(json!({ "items": found.into_iter().map(row_to_json).collect::<Vec<_>>(), "total": total }))
}

/// A one-row query: the first match in key order, or none, never `404` (0008 section 5). The key
/// lookup is a page of one in key order, so its total says whether the key is ambiguous.
pub async fn one(app: &AppState, collection: &str, filters: &[Filter]) -> Result<Value, ApiError> {
    let filter = combined(filters, None);
    let (found, total) = crate::rows::page(&app.db, collection, filter, doc! { "_id": 1 }, 1, 0).await?;
    Ok(json!({ "items": found.into_iter().map(row_to_json).collect::<Vec<_>>(), "total": total }))
}

/// One single-field index per field a query constraint filters on; creating one twice is a no-op.
pub async fn ensure_indexes(db: &Database, collection: &str, fields: &[&str]) -> mongodb::error::Result<()> {
    crate::rows::ensure_indexes(db, collection, fields).await
}

/// The version document of a collection's vocabulary (`<collection>_vocabulary`, `_id` 0).
pub fn vocabulary_versions(db: &Database, collection: &str) -> Collection<Document> {
    db.collection::<Document>(&format!("{collection}_vocabulary"))
}

/// The sort copy of each sorted text field of a row (`_sort.<field>`).
pub fn sort_copies(json: &Value, sorted: &[&str]) -> Map<String, Value> {
    sorted
        .iter()
        .filter_map(|f| json.get(*f).and_then(Value::as_str).map(|t| ((*f).to_owned(), Value::from(crate::text_runtime::sort_copy(t)))))
        .collect()
}

/// Rewrites a row's sort copies after a write; a search row goes through `search_runtime::reindex_words`.
pub async fn reindex(rows: &Collection<Document>, id: Bson, sorted: &[&str]) -> mongodb::error::Result<()> {
    let Some(row) = rows.find_one(doc! { "_id": id.clone() }).await? else {
        return Ok(());
    };
    let copies = sort_copies(&row_to_json(row), sorted);
    rows.update_one(doc! { "_id": id }, doc! { "$set": { "_sort": document(Value::Object(copies)) } }).await.map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    // The family names a query refusal by `details.errorCode` (0008): a bad value or an unknown key.
    #[test]
    fn a_refused_query_parameter_answers_invalid_parameter_or_unknown_parameter() {
        let schema = r#"{"query":"directory.listing.find-companies","properties":{"page":{"type":"integer","minimum":1,"default":1}},"required":[]}"#;
        let answer = |raw: &str| parse_params(Some(raw), schema).unwrap_err().to_http();
        for (raw, code, parameter) in [("page=two", "INVALID_PARAMETER", "page"), ("district=ML", "UNKNOWN_PARAMETER", "district")] {
            let (status, body) = answer(raw);
            assert_eq!(status.as_u16(), 400);
            assert_eq!(body["error"], json!("INVALID_INPUT"));
            assert_eq!(body["details"], json!({ "errorCode": code, "query": "directory.listing.find-companies", "parameter": parameter }), "{raw}");
        }
    }
}
