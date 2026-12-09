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

/// Null equals null and nothing else; between two types the answer is null.
pub fn eq(l: &Value, r: &Value) -> Value {
    let kind = std::mem::discriminant::<Value>;
    if l.is_null() || r.is_null() {
        return Value::Bool(l.is_null() && r.is_null());
    }
    if kind(l) != kind(r) {
        return Value::Null;
    }
    Value::Bool(equal(l, r))
}

pub fn ne(l: &Value, r: &Value) -> Value {
    not(eq(l, r))
}

/// Numbers by value, texts by code point (ISO dates and timestamps order chronologically that way); nothing else has an order.
fn ordered(l: &Value, r: &Value, test: impl FnOnce(Ordering) -> bool) -> Value {
    let order = match (l, r) {
        (Value::Number(_), Value::Number(_)) => number(l).zip(number(r)).and_then(|(a, b)| a.partial_cmp(&b)),
        (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
        _ => None,
    };
    order.map_or(Value::Null, |o| Value::Bool(test(o)))
}

pub fn lt(l: &Value, r: &Value) -> Value {
    ordered(l, r, Ordering::is_lt)
}

pub fn le(l: &Value, r: &Value) -> Value {
    ordered(l, r, Ordering::is_le)
}

pub fn gt(l: &Value, r: &Value) -> Value {
    ordered(l, r, Ordering::is_gt)
}

pub fn ge(l: &Value, r: &Value) -> Value {
    ordered(l, r, Ordering::is_ge)
}

/// Two texts of which one is declared as a date or a date-time, as instants; a date is its midnight in UTC.
fn instants(l: &Value, r: &Value) -> Option<(Value, Value)> {
    let at = |v: &Value| v.as_str().and_then(moment).map(|(ms, _)| Value::from(ms));
    at(l).zip(at(r))
}

/// A text that is no date equals the same text only, and has no order.
pub fn eq_time(l: &Value, r: &Value) -> Value {
    instants(l, r).map_or_else(|| eq(l, r), |(a, b)| eq(&a, &b))
}

pub fn ne_time(l: &Value, r: &Value) -> Value {
    not(eq_time(l, r))
}

pub fn lt_time(l: &Value, r: &Value) -> Value {
    instants(l, r).map_or(Value::Null, |(a, b)| lt(&a, &b))
}

pub fn le_time(l: &Value, r: &Value) -> Value {
    instants(l, r).map_or(Value::Null, |(a, b)| le(&a, &b))
}

pub fn gt_time(l: &Value, r: &Value) -> Value {
    instants(l, r).map_or(Value::Null, |(a, b)| gt(&a, &b))
}

pub fn ge_time(l: &Value, r: &Value) -> Value {
    instants(l, r).map_or(Value::Null, |(a, b)| ge(&a, &b))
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

/// `x in [p, q]`: true or false, never null; a null matches a null item only.
pub fn is_in(v: &Value, list: &[Value]) -> Value {
    Value::Bool(list.iter().any(|item| truthy(&eq(v, item))))
}

pub fn is_in_time(v: &Value, list: &[Value]) -> Value {
    Value::Bool(list.iter().any(|item| truthy(&eq_time(v, item))))
}

/// `a.b` on an object-typed field.
pub fn property(v: &Value, name: &str) -> Value {
    v.get(name).cloned().unwrap_or(Value::Null)
}

/// True when the predicate holds for every item, false when it is false for one, else null.
pub fn every(collection: &Value, predicate: impl Fn(&Value) -> Value) -> Value {
    match collection {
        Value::Array(items) => items.iter().fold(Value::Bool(true), |all, item| and(all, || predicate(item))),
        _ => Value::Null,
    }
}

pub fn some(collection: &Value, predicate: impl Fn(&Value) -> Value) -> Value {
    match collection {
        Value::Array(items) => items.iter().fold(Value::Bool(false), |any, item| or(any, || predicate(item))),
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

/// `list contains(list, element)`: null when `list` is not a list.
pub fn list_contains(collection: &Value, element: &Value) -> Value {
    match collection {
        Value::Array(items) => is_in(element, items),
        _ => Value::Null,
    }
}

pub fn list_contains_time(collection: &Value, element: &Value) -> Value {
    match collection {
        Value::Array(items) => is_in_time(element, items),
        _ => Value::Null,
    }
}

/// A context literal as an object, entries in their written order.
pub fn context(entries: Vec<(&str, Value)>) -> Value {
    Value::Object(entries.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
}

pub fn count(v: &Value) -> Value {
    v.as_array().map_or(Value::Null, |items| Value::from(items.len()))
}

/// In list order as binary64; the sum of nothing is 0, and one item that is no number makes it null.
pub fn sum(v: &Value) -> Value {
    let Some(items) = v.as_array() else {
        return Value::Null;
    };
    items.iter().map(number).sum::<Option<f64>>().map_or(Value::Null, |total| num(total + 0.0))
}

fn string_test(l: &Value, r: &Value, f: impl FnOnce(&str, &str) -> bool) -> Value {
    match (l, r) {
        (Value::String(a), Value::String(b)) => Value::Bool(f(a, b)),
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

/// The two digits at `at`, when they are digits and at most `max`.
fn two(b: &[u8], at: usize, max: i64) -> Option<i64> {
    let pair = b.get(at..at + 2).filter(|p| p.iter().all(u8::is_ascii_digit))?;
    Some(i64::from(pair[0] - b'0') * 10 + i64::from(pair[1] - b'0')).filter(|n| *n <= max)
}

const DAY_MS: i64 = 86_400_000;

/// The years 0001 to 9999: what every language of the family can hold.
fn in_range(millis: i64) -> bool {
    (-62_135_596_800_000..=253_402_300_799_999).contains(&millis)
}

/// The instant of a date or date-time text in milliseconds, and whether it has a time of day.
fn moment(s: &str) -> Option<(i64, bool)> {
    let b = s.as_bytes();
    let year = two(b, 0, 99)? * 100 + two(b, 2, 99)?;
    let (month, day) = (two(b, 5, 12).filter(|m| *m > 0)?, two(b, 8, 31)?);
    if b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if civil_from_days(days) != (year, month, day) {
        return None;
    }
    if b.len() == 10 {
        return Some((days * DAY_MS, false)).filter(|(at, _)| in_range(*at));
    }
    let (hour, minute) = (two(b, 11, 23)?, two(b, 14, 59)?);
    if b[10] != b'T' || b[13] != b':' {
        return None;
    }
    let mut at = 16;
    let mut millis = (hour * 60 + minute) * 60_000;
    if b.get(at) == Some(&b':') {
        millis += two(b, at + 1, 59)? * 1000;
        at += 3;
        if b.get(at) == Some(&b'.') {
            let digits = b[at + 1..].iter().take_while(|c| c.is_ascii_digit()).count();
            if digits == 0 {
                return None;
            }
            millis += (0..3).fold(0, |n, i| n * 10 + if i < digits { i64::from(b[at + 1 + i] - b'0') } else { 0 });
            at += 1 + digits;
        }
    }
    let offset = match b.get(at) {
        None => 0,
        Some(b'Z') if b.len() == at + 1 => 0,
        Some(sign @ (b'+' | b'-')) if b.len() == at + 6 && b[at + 3] == b':' => {
            let minutes = two(b, at + 1, 23)? * 60 + two(b, at + 4, 59)?;
            if *sign == b'+' { minutes } else { -minutes }
        }
        _ => return None,
    };
    Some((days * DAY_MS + millis - offset * 60_000, true)).filter(|(at, _)| in_range(*at))
}

fn format_date(days: i64) -> String {
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

/// `date(x)`: the day of a date or date-time text in UTC, null when it is none.
pub fn date(v: &Value) -> Value {
    v.as_str().and_then(moment).map_or(Value::Null, |(ms, _)| Value::String(format_date(ms.div_euclid(DAY_MS))))
}

/// A date stays a date; a date-time keeps its time of day, in UTC with milliseconds.
pub fn date_plus_days(v: &Value, days: i64) -> Value {
    let moment = v.as_str().and_then(moment);
    let shifted = moment.and_then(|(ms, timed)| Some((days.checked_mul(DAY_MS)?.checked_add(ms).filter(|at| in_range(*at))?, timed)));
    shifted.map_or(Value::Null, |(shifted, timed)| {
        Value::String(if timed { format_moment(shifted) } else { format_date(shifted.div_euclid(DAY_MS)) })
    })
}

#[cfg(test)]
static STOPPED: std::sync::Mutex<Option<i64>> = std::sync::Mutex::new(None);

/// The clock stands here from now on.
#[cfg(test)]
#[allow(dead_code, reason = "only tests of the clock stop it")]
pub fn stop_at(millis: i64) {
    *STOPPED.lock().expect("the clock") = Some(millis);
}

fn unix_millis() -> i64 {
    #[cfg(test)]
    if let Some(at) = *STOPPED.lock().expect("the clock") {
        return at;
    }
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

/// Today's UTC date as `YYYY-MM-DD`.
pub fn today() -> Value {
    Value::String(format_date(unix_millis().div_euclid(DAY_MS)))
}

fn format_moment(ms: i64) -> String {
    let of_day = ms.rem_euclid(DAY_MS);
    format!(
        "{}T{:02}:{:02}:{:02}.{:03}Z",
        format_date(ms.div_euclid(DAY_MS)),
        of_day / 3_600_000,
        of_day / 60_000 % 60,
        of_day / 1000 % 60,
        of_day % 1000
    )
}

/// Now as a UTC ISO timestamp with milliseconds, `YYYY-MM-DDTHH:MM:SS.mmmZ`.
pub fn now() -> Value {
    Value::String(format_moment(unix_millis()))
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
