//! Runtime for FEEL expressions compiled to Rust (ESDM proposals 0002 and 0005).
//! Every value is a `serde_json::Value`: dates are ISO-8601 strings, numbers are binary64.
#![allow(dead_code)]

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};

pub use serde_json::Value;

/// Turns a model field into a FEEL value.
pub trait IntoFeel {
    fn to_feel(&self) -> Value;
}

impl IntoFeel for Value {
    fn to_feel(&self) -> Value {
        self.clone()
    }
}

impl IntoFeel for str {
    fn to_feel(&self) -> Value {
        Value::String(self.to_owned())
    }
}

impl IntoFeel for String {
    fn to_feel(&self) -> Value {
        Value::String(self.clone())
    }
}

impl IntoFeel for bool {
    fn to_feel(&self) -> Value {
        Value::Bool(*self)
    }
}

macro_rules! into_feel_int {
    ($($t:ty),*) => {$(
        impl IntoFeel for $t {
            fn to_feel(&self) -> Value {
                Value::from(*self)
            }
        }
    )*};
}
into_feel_int!(i8, i16, i32, i64, isize, u8, u16, u32, u64, usize);

impl IntoFeel for f64 {
    fn to_feel(&self) -> Value {
        num(*self)
    }
}

impl IntoFeel for f32 {
    fn to_feel(&self) -> Value {
        num(f64::from(*self))
    }
}

impl<T: IntoFeel> IntoFeel for Option<T> {
    fn to_feel(&self) -> Value {
        self.as_ref().map_or(Value::Null, IntoFeel::to_feel)
    }
}

impl<T: IntoFeel> IntoFeel for [T] {
    fn to_feel(&self) -> Value {
        Value::Array(self.iter().map(IntoFeel::to_feel).collect())
    }
}

impl<T: IntoFeel> IntoFeel for Vec<T> {
    fn to_feel(&self) -> Value {
        self.as_slice().to_feel()
    }
}

impl<T: IntoFeel + ?Sized> IntoFeel for &T {
    fn to_feel(&self) -> Value {
        (**self).to_feel()
    }
}

impl<T: IntoFeel + ?Sized> IntoFeel for Box<T> {
    fn to_feel(&self) -> Value {
        (**self).to_feel()
    }
}

impl<T: IntoFeel> IntoFeel for BTreeMap<String, T> {
    fn to_feel(&self) -> Value {
        Value::Object(self.iter().map(|(k, v)| (k.clone(), v.to_feel())).collect())
    }
}

impl<T: IntoFeel, S> IntoFeel for HashMap<String, T, S> {
    fn to_feel(&self) -> Value {
        Value::Object(self.iter().map(|(k, v)| (k.clone(), v.to_feel())).collect())
    }
}

impl IntoFeel for serde_json::Map<String, Value> {
    fn to_feel(&self) -> Value {
        Value::Object(self.clone())
    }
}

pub fn val<T: IntoFeel + ?Sized>(value: &T) -> Value {
    value.to_feel()
}

/// A binary64 result as a value: integral results stay integers so they render as `93`, not
/// `93.0`, and a non-finite result is FEEL's null.
pub fn num(x: f64) -> Value {
    if !x.is_finite() {
        Value::Null
    } else if x.fract() == 0.0 && x.abs() < 9_007_199_254_740_992.0 {
        Value::from(x as i64)
    } else {
        Value::from(x)
    }
}

fn number(v: &Value) -> Option<f64> {
    v.as_f64()
}

/// Null, or anything but `true`, fails a predicate.
pub fn truthy(v: &Value) -> bool {
    matches!(v, Value::Bool(true))
}

pub fn and(l: Value, r: impl FnOnce() -> Value) -> Value {
    if l == Value::Bool(false) {
        return Value::Bool(false);
    }
    let r = r();
    match (l, r) {
        (_, Value::Bool(false)) => Value::Bool(false),
        (Value::Bool(true), Value::Bool(true)) => Value::Bool(true),
        _ => Value::Null,
    }
}

pub fn or(l: Value, r: impl FnOnce() -> Value) -> Value {
    if l == Value::Bool(true) {
        return Value::Bool(true);
    }
    let r = r();
    match (l, r) {
        (_, Value::Bool(true)) => Value::Bool(true),
        (Value::Bool(false), Value::Bool(false)) => Value::Bool(false),
        _ => Value::Null,
    }
}

pub fn not(v: Value) -> Value {
    match v {
        Value::Bool(b) => Value::Bool(!b),
        _ => Value::Null,
    }
}

/// FEEL equality: numbers by value whatever their Rust type, so an `i64` field equals the literal `0`.
pub fn equal(l: &Value, r: &Value) -> bool {
    match (l, r) {
        (Value::Number(_), Value::Number(_)) => number(l) == number(r),
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| equal(x, y))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len() && a.iter().all(|(k, x)| b.get(k).is_some_and(|y| equal(x, y)))
        }
        _ => l == r,
    }
}

pub fn eq(l: &Value, r: &Value) -> Value {
    Value::Bool(equal(l, r))
}

pub fn ne(l: &Value, r: &Value) -> Value {
    Value::Bool(!equal(l, r))
}

/// Numbers by value, strings lexically (ISO dates and timestamps order chronologically that way).
fn order(l: &Value, r: &Value) -> Option<Ordering> {
    match (l, r) {
        (Value::Number(_), Value::Number(_)) => number(l)?.partial_cmp(&number(r)?),
        (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
        (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

/// An incomparable pair answers false in both directions, as in every sibling target.
pub fn lt(l: &Value, r: &Value) -> Value {
    Value::Bool(order(l, r) == Some(Ordering::Less))
}

pub fn le(l: &Value, r: &Value) -> Value {
    Value::Bool(matches!(
        order(l, r),
        Some(Ordering::Less | Ordering::Equal)
    ))
}

pub fn gt(l: &Value, r: &Value) -> Value {
    Value::Bool(order(l, r) == Some(Ordering::Greater))
}

pub fn ge(l: &Value, r: &Value) -> Value {
    Value::Bool(matches!(
        order(l, r),
        Some(Ordering::Greater | Ordering::Equal)
    ))
}

fn arithmetic(l: &Value, r: &Value, f: impl FnOnce(f64, f64) -> f64) -> Value {
    match (number(l), number(r)) {
        (Some(a), Some(b)) => num(f(a, b)),
        _ => Value::Null,
    }
}

/// Arithmetic is always real-valued: `7 / 2` is `3.5`, never integer division.
pub fn add(l: &Value, r: &Value) -> Value {
    arithmetic(l, r, |a, b| a + b)
}

pub fn sub(l: &Value, r: &Value) -> Value {
    arithmetic(l, r, |a, b| a - b)
}

pub fn mul(l: &Value, r: &Value) -> Value {
    arithmetic(l, r, |a, b| a * b)
}

/// A zero divisor yields null, so every comparison against the quotient is false.
pub fn div(l: &Value, r: &Value) -> Value {
    if number(r) == Some(0.0) {
        return Value::Null;
    }
    arithmetic(l, r, |a, b| a / b)
}

pub fn neg(v: &Value) -> Value {
    number(v).map_or(Value::Null, |x| num(-x))
}

pub fn is_in(v: &Value, list: &[Value]) -> Value {
    Value::Bool(list.iter().any(|item| equal(v, item)))
}

/// `a.b` on an object-typed field.
pub fn property(v: &Value, name: &str) -> Value {
    v.get(name).cloned().unwrap_or(Value::Null)
}

pub fn every(collection: &Value, predicate: impl Fn(&Value) -> bool) -> Value {
    match collection {
        Value::Array(items) => Value::Bool(items.iter().all(predicate)),
        _ => Value::Null,
    }
}

pub fn some(collection: &Value, predicate: impl Fn(&Value) -> bool) -> Value {
    match collection {
        Value::Array(items) => Value::Bool(items.iter().any(predicate)),
        _ => Value::Null,
    }
}

/// `list[condition]`: the items for which `predicate` holds; null for a non-list.
pub fn filter(collection: &Value, predicate: impl Fn(&Value) -> bool) -> Value {
    match collection {
        Value::Array(items) => Value::Array(items.iter().filter(|i| predicate(i)).cloned().collect()),
        _ => Value::Null,
    }
}

/// Inside a filter, a name is the item's property when the item has it, else the outer name.
pub fn member_or(item: &Value, name: &str, outer: impl FnOnce() -> Value) -> Value {
    match item.as_object().and_then(|o| o.get(name)) {
        Some(value) => value.clone(),
        None => outer(),
    }
}

/// `list contains(list, element)`: null when `list` is not a list.
pub fn list_contains(collection: &Value, element: &Value) -> Value {
    match collection {
        Value::Array(items) => Value::Bool(items.iter().any(|i| equal(i, element))),
        _ => Value::Null,
    }
}

/// A context literal as an object, entries in their written order.
pub fn context(entries: Vec<(&str, Value)>) -> Value {
    Value::Object(entries.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
}

pub fn count(v: &Value) -> Value {
    Value::from(v.as_array().map_or(0, Vec::len))
}

/// Null when an item is not a number, matching the NaN the siblings reach.
pub fn sum(v: &Value) -> Value {
    let Some(items) = v.as_array() else {
        return Value::from(0);
    };
    let mut total = 0.0;
    for item in items {
        match number(item) {
            Some(x) => total += x,
            None => return Value::Null,
        }
    }
    num(total)
}

fn text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn string_test(l: &Value, r: &Value, f: impl FnOnce(&str, &str) -> bool) -> Value {
    match (text(l), text(r)) {
        (Some(a), Some(b)) => Value::Bool(f(&a, &b)),
        _ => Value::Null,
    }
}

pub fn starts_with(l: &Value, r: &Value) -> Value {
    string_test(l, r, |a, b| a.starts_with(b))
}

pub fn ends_with(l: &Value, r: &Value) -> Value {
    string_test(l, r, |a, b| a.ends_with(b))
}

pub fn contains(l: &Value, r: &Value) -> Value {
    string_test(l, r, |a, b| a.contains(b))
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (
        if m <= 2 {
            yoe + era * 400 + 1
        } else {
            yoe + era * 400
        },
        m,
        d,
    )
}

/// Day number of an ISO `YYYY-MM-DD`, or of the date part of an ISO timestamp.
fn parse_date(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 10 || b[4] != b'-' || b[7] != b'-' || (b.len() > 10 && b[10] != b'T') {
        return None;
    }
    let digits = |r: std::ops::Range<usize>| -> Option<i64> {
        b[r].iter().try_fold(0i64, |acc, c| {
            c.is_ascii_digit().then(|| acc * 10 + i64::from(c - b'0'))
        })
    };
    let (y, m, d) = (digits(0..4)?, digits(5..7)?, digits(8..10)?);
    if !(1..=12).contains(&m) || d < 1 {
        return None;
    }
    let days = days_from_civil(y, m, d);
    (civil_from_days(days) == (y, m, d)).then_some(days)
}

fn format_date(days: i64) -> String {
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

/// `date(x)`: the ISO date of a date or timestamp string, null when it is not one.
pub fn date(v: &Value) -> Value {
    v.as_str()
        .and_then(parse_date)
        .map_or(Value::Null, |days| Value::String(format_date(days)))
}

/// A date shifted by whole days, back in ISO form.
pub fn date_plus_days(v: &Value, days: i64) -> Value {
    v.as_str()
        .and_then(parse_date)
        .map_or(Value::Null, |d| Value::String(format_date(d + days)))
}

fn unix_millis() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

/// Today's UTC date as `YYYY-MM-DD`.
pub fn today() -> Value {
    Value::String(format_date(unix_millis().div_euclid(86_400_000)))
}

/// Now as a UTC ISO timestamp with milliseconds, `YYYY-MM-DDTHH:MM:SS.mmmZ`.
pub fn now() -> Value {
    let ms = unix_millis();
    let of_day = ms.rem_euclid(86_400_000);
    Value::String(format!(
        "{}T{:02}:{:02}:{:02}.{:03}Z",
        format_date(ms.div_euclid(86_400_000)),
        of_day / 3_600_000,
        of_day / 60_000 % 60,
        of_day / 1000 % 60,
        of_day % 1000
    ))
}

/// Conversions for a mapping (0005) that assigns a computed value to a typed command field.
pub fn as_text(v: &Value) -> Option<String> {
    v.as_str().map(str::to_owned)
}

/// Only an integral number fits an `integer` field; `93.5` does not silently become `93`.
pub fn as_i64(v: &Value) -> Option<i64> {
    v.as_i64().or_else(|| {
        v.as_f64()
            .filter(|x| x.fract() == 0.0 && x.abs() < 9_007_199_254_740_992.0)
            .map(|x| x as i64)
    })
}

pub fn as_f64(v: &Value) -> Option<f64> {
    v.as_f64()
}

pub fn as_bool(v: &Value) -> Option<bool> {
    v.as_bool()
}
