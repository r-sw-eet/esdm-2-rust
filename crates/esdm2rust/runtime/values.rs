//! The value words of JSON Schema, days, date-times and equality, the same in every language of the family. Pure.
#![allow(dead_code, reason = "a model without days, date-times or value words asks for a part of it")]

use serde_json::{Number, Value};

/// One place where a value leaves its schema.
#[derive(Debug, PartialEq)]
pub struct Issue {
    pub path: Vec<Value>,
    pub message: String,
}

/// Whether two JSON values are equal: 1 and 1.0 are one number, the order of the keys does not count.
pub fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => a == b || (a.is_f64() || b.is_f64()) && a.as_f64() == b.as_f64(),
        (Value::Array(a), Value::Array(b)) => a.len() == b.len() && a.iter().zip(b).all(|(a, b)| same(a, b)),
        (Value::Object(a), Value::Object(b)) => a.len() == b.len() && a.iter().all(|(key, a)| b.get(key).is_some_and(|b| same(a, b))),
        _ => a == b,
    }
}

/// A number as its digits and a power of ten, the way it is written in its shortest form.
fn decimal(number: &Number) -> Option<(u128, i32)> {
    if let Some(whole) = number.as_i64().map(i64::unsigned_abs).or_else(|| number.as_u64()) {
        return Some((u128::from(whole), 0));
    }
    let text = format!("{:e}", number.as_f64()?.abs());
    let (digits, power) = text.split_once('e')?;
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    Some((format!("{whole}{fraction}").parse().ok()?, power.parse::<i32>().ok()? - fraction.len() as i32))
}

/// As decimals: 0.3 is a multiple of 0.1, although its binary form is not.
fn is_multiple(value: &Number, of: &Number) -> bool {
    let (Some((a, x)), Some((b, y))) = (decimal(value), decimal(of)) else { return false };
    if a == 0 || b == 0 {
        return a == 0;
    }
    if x >= y {
        return (y..x).fold(a % b, |rest, _| rest * 10 % b) == 0;
    }
    let scaled = (x..y).try_fold(b, |of, _| of.checked_mul(10));
    scaled.is_some_and(|of| a % of == 0)
}

fn digits(text: &str, length: usize) -> Option<u32> {
    (text.len() == length && text.bytes().all(|b| b.is_ascii_digit())).then(|| text.parse().ok())?
}

fn day(text: &str) -> Option<chrono::NaiveDate> {
    let mut parts = text.split('-');
    let (year, month, day) = (digits(parts.next()?, 4)?, digits(parts.next()?, 2)?, digits(parts.next()?, 2)?);
    let date = chrono::NaiveDate::from_ymd_opt(year as i32, month, day)?;
    (year > 0 && parts.next().is_none()).then_some(date)
}

/// A day that exists, in the years 0001 to 9999.
pub fn is_day(text: &str) -> bool {
    day(text).is_some()
}

fn minutes(text: &str) -> Option<(u32, u32)> {
    let (hour, minute) = text.split_once(':')?;
    let (hour, minute) = (digits(hour, 2)?, digits(minute, 2)?);
    (hour < 24 && minute < 60).then_some((hour, minute))
}

/// A date-time in UTC with milliseconds, the rest cut off; nothing when the text is none.
pub fn in_utc(text: &str) -> Option<String> {
    let (date, rest) = text.split_once('T')?;
    let zone = rest.find(['Z', '+', '-'])?;
    let (time, zone) = rest.split_at(zone);
    let (clock, fraction) = match time.split_once('.') {
        Some((clock, fraction)) if !fraction.is_empty() && fraction.bytes().all(|b| b.is_ascii_digit()) => (clock, fraction),
        Some(_) => return None,
        None => (time, ""),
    };
    let (clock, second) = clock.rsplit_once(':')?;
    let ((hour, minute), second) = (minutes(clock)?, digits(second, 2)?);
    let offset = match zone.strip_prefix(['+', '-']) {
        Some(given) => minutes(given).map(|(h, m)| i64::from(h * 60 + m) * if zone.starts_with('-') { -1 } else { 1 })?,
        None if zone == "Z" => 0,
        None => return None,
    };
    let millis: u32 = fraction.chars().chain("000".chars()).take(3).collect::<String>().parse().ok()?;
    let utc = day(date)?.and_hms_milli_opt(hour, minute, second, millis).filter(|_| second < 60)?.checked_sub_signed(chrono::Duration::minutes(offset))?;
    let utc = utc.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
    (utc.len() == 24 && is_day(&utc[..10])).then_some(utc)
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// The types a schema admits; none where it names none.
fn types(schema: &Value) -> Vec<&str> {
    match schema.get("type") {
        Some(Value::String(one)) => vec![one.as_str()],
        Some(Value::Array(many)) => many.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

fn is_type(value: &Value, ty: &str) -> bool {
    match ty {
        "integer" => value.is_i64() || value.is_u64() || value.as_f64().is_some_and(|x| x.fract() == 0.0),
        "string" | "number" | "boolean" | "array" | "object" | "null" => kind(value) == ty,
        _ => true,
    }
}

fn holds(word: &str, asked: &Value, value: &Value) -> bool {
    let limit = |text: usize| asked.as_f64().map(|limit| (text as f64, limit));
    match (word, value) {
        ("enum", _) => asked.as_array().is_none_or(|known| known.iter().any(|known| same(known, value))),
        ("const", _) => same(asked, value),
        ("minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum", Value::Number(n)) => {
            let (Some(n), Some(limit)) = (n.as_f64(), asked.as_f64()) else { return true };
            match word {
                "minimum" => n >= limit,
                "maximum" => n <= limit,
                "exclusiveMinimum" => n > limit,
                _ => n < limit,
            }
        }
        ("multipleOf", Value::Number(n)) => asked.as_number().is_none_or(|of| is_multiple(n, of)),
        ("minLength", Value::String(text)) => limit(text.chars().count()).is_none_or(|(n, limit)| n >= limit),
        ("maxLength", Value::String(text)) => limit(text.chars().count()).is_none_or(|(n, limit)| n <= limit),
        ("format", Value::String(text)) => match asked.as_str() {
            Some("date") => is_day(text),
            Some("date-time") => in_utc(text).is_some(),
            _ => true,
        },
        ("minItems", Value::Array(items)) => limit(items.len()).is_none_or(|(n, limit)| n >= limit),
        ("maxItems", Value::Array(items)) => limit(items.len()).is_none_or(|(n, limit)| n <= limit),
        ("uniqueItems", Value::Array(items)) => asked != &Value::Bool(true) || !twice(items),
        _ => true,
    }
}

/// Whether two items are equal. Each is compared by one text, so a long list takes no square of its length.
fn twice(items: &[Value]) -> bool {
    let mut seen = std::collections::HashSet::new();
    items.iter().any(|item| !seen.insert(canonical(item)))
}

fn canonical(value: &Value) -> String {
    match value {
        Value::Number(n) => match n.as_f64() {
            Some(x) if n.is_f64() && x.fract() == 0.0 && x.abs() < 9_007_199_254_740_992.0 => (x as i64).to_string(),
            _ => n.to_string(),
        },
        Value::Array(items) => format!("[{}]", items.iter().map(canonical).collect::<Vec<_>>().join(",")),
        Value::Object(fields) => {
            let mut fields: Vec<String> = fields.iter().map(|(key, inner)| format!("{}:{}", Value::from(key.as_str()), canonical(inner))).collect();
            fields.sort();
            format!("{{{}}}", fields.join(","))
        }
        _ => value.to_string(),
    }
}

const WORDS: [&str; 13] = [
    "enum", "const", "minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "multipleOf", "minLength", "maxLength", "format", "minItems", "maxItems",
    "uniqueItems",
];

/// Every place where `value` leaves the types of its schema, in the order of the schema.
pub fn shape(value: &Value, schema: &Value) -> Vec<Issue> {
    let mut found = Vec::new();
    walk(&mut value.clone(), schema, false, &mut Vec::new(), &mut found);
    found
}

/// The same for every value word, and the date-times of `value` are in UTC afterwards.
pub fn judge(value: &mut Value, schema: &Value) -> Vec<Issue> {
    let mut found = Vec::new();
    walk(value, schema, true, &mut Vec::new(), &mut found);
    found
}

/// The data of a command from outside, by the value words of its fields, and that the stores keep every open value as
/// it was sent. The places start with `data`; an `identity` has a check of its own.
pub fn judge_command(data: &mut Value, schema: &Value, identity: Option<&str>) -> Vec<Issue> {
    let fields = schema["properties"].as_object().into_iter().flatten();
    let open = fields.filter(|(name, field)| identity != Some(name.as_str()) && is_open(field));
    let mut found: Vec<Issue> =
        open.filter_map(|(name, _)| data.get(name).and_then(unkept).map(|message| Issue { path: vec![Value::from(name.as_str())], message })).collect();
    found.extend(judge(data, schema));
    for issue in &mut found {
        issue.path.insert(0, Value::from("data"));
    }
    found
}

/// Whether the model leaves the value to its sender: an object, no type at all, or a list of those.
fn is_open(schema: &Value) -> bool {
    match schema["type"].as_str() {
        Some("array") => schema.get("items").is_none_or(is_open),
        ty => ty.is_none_or(|ty| ty == "object"),
    }
}

/// Why an open value would not come back from every store as it was sent.
fn unkept(value: &Value) -> Option<String> {
    match value {
        Value::Number(n) => n.as_f64().filter(|x| x.abs() > 9_007_199_254_740_991.0).map(|_| "a number beyond 2^53 is not kept".to_owned()),
        Value::Array(items) => items.iter().find_map(unkept),
        Value::Object(fields) => fields.iter().find_map(|(key, inner)| {
            let foreign = key.starts_with('$') || key == "__proto__" || key == "_bsontype";
            if foreign { Some(format!("the key \"{key}\" is not kept")) } else { unkept(inner) }
        }),
        _ => None,
    }
}

/// Where and why, such as `branchCodes[1]: expected string, received number`.
pub fn told(issues: &[Issue]) -> String {
    let place = |path: &[Value]| {
        path.iter().fold(String::new(), |at, step| match step.as_str() {
            Some(name) if at.is_empty() => name.to_owned(),
            Some(name) => format!("{at}.{name}"),
            None => format!("{at}[{step}]"),
        })
    };
    issues.iter().map(|i| format!("{}: {}", place(&i.path), i.message)).collect::<Vec<_>>().join("; ")
}

fn walk(value: &mut Value, schema: &Value, words: bool, path: &mut Vec<Value>, found: &mut Vec<Issue>) {
    let types = types(schema);
    if !types.is_empty() && !types.iter().any(|ty| is_type(value, ty)) {
        found.push(Issue { path: path.clone(), message: format!("expected {}, received {}", types.join(" or "), kind(value)) });
        return;
    }
    if words && let Some((word, asked)) = WORDS.iter().filter_map(|word| schema.get(word).map(|asked| (word, asked))).find(|(word, asked)| !holds(word, asked, value)) {
        found.push(Issue { path: path.clone(), message: format!("breaks {word}: {asked}") });
        return;
    }
    match value {
        Value::String(text) => {
            if words && schema.get("format").is_some_and(|format| format == "date-time") && let Some(utc) = in_utc(text) {
                *text = utc;
            }
        }
        Value::Array(list) => {
            let Some(items) = schema.get("items") else { return };
            for (i, item) in list.iter_mut().enumerate() {
                path.push(Value::from(i));
                walk(item, items, words, path, found);
                path.pop();
            }
        }
        Value::Object(object) => {
            let required: Vec<&str> = schema.get("required").and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str).collect();
            let properties = schema.get("properties").and_then(Value::as_object);
            let missing = |name: &str, path: &[Value]| Issue {
                path: path.iter().cloned().chain([Value::from(name)]).collect(),
                message: "expected a value, received none".to_owned(),
            };
            for (name, property) in properties.into_iter().flatten() {
                match object.get_mut(name) {
                    Some(inner) => {
                        path.push(Value::from(name.as_str()));
                        walk(inner, property, words, path, found);
                        path.pop();
                    }
                    None if required.contains(&name.as_str()) => found.push(missing(name, path)),
                    None => {}
                }
            }
            let beside = required.iter().filter(|name| words && !object.contains_key(**name) && properties.is_none_or(|p| !p.contains_key(**name)));
            found.extend(beside.map(|name| missing(name, path)));
        }
        _ => {}
    }
}
