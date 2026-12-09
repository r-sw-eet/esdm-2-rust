use serde_json::{Value, json};

use crate::feel_cases::{Case, feel, feel_product, mapping};
use crate::kit::{check, load, report, same};

/// A predicate that gives null is false, whatever site asks it.
fn predicate(expression: &str) -> bool {
    let node_is_value = ["if ", "{", "date(", "count(", "sum("];
    let compares = [" = ", " != ", " < ", " <= ", " > ", " >= ", " in ", " between ", " and ", " or ", " satisfies "];
    let logical = expression.starts_with("not(") || expression.starts_with("not (");
    logical || (compares.iter().any(|c| top_level(expression, c)) && !node_is_value[..2].iter().any(|s| expression.starts_with(s)))
}

/// Whether `part` stands outside every bracket of the expression.
fn top_level(expression: &str, part: &str) -> bool {
    let mut depth = 0;
    let mut quoted = false;
    for (i, c) in expression.char_indices() {
        match c {
            '"' => quoted = !quoted,
            '(' | '[' if !quoted => depth += 1,
            ')' | ']' if !quoted => depth -= 1,
            ' ' if !quoted && depth == 0 && expression[i..].starts_with(part) => return true,
            _ => {}
        }
    }
    false
}

fn ask(case: &Case, expression: &str, context: &Value) -> Value {
    match case {
        Case::Error(class) => json!({ "error": class }),
        Case::Value(eval) => {
            let (value, holds) = eval(context);
            assert_eq!(holds, value == Value::Bool(true), "{expression}: a predicate site disagrees");
            json!({ "value": if value.is_null() && predicate(expression) { Value::Bool(false) } else { value } })
        }
    }
}

// blueprint-test: V.feel
#[test]
fn v_feel() {
    let suite = load("feel", &["expression", "fields", "context"], &["error"]);
    let cases = feel();
    assert_eq!(cases.len(), suite.cases.len());
    let mut n = 0;
    check("feel", &suite.cases, |c| {
        n += 1;
        ask(&cases[n - 1], c.input["expression"].as_str().unwrap(), &c.input["context"])
    });
}

fn product(places: impl Fn(&str) -> Option<Vec<usize>>) {
    let suite = load("feel-product", &["expression", "fields", "over"], &[]);
    let cases = feel_product();
    assert_eq!(cases.len(), suite.cases.len());
    let mut failures = Vec::new();
    let mut asked = 0;
    for (case, compiled) in suite.cases.iter().zip(&cases) {
        let over = case.input["over"].as_object().unwrap();
        let mut contexts = vec![json!({})];
        for (name, list) in over {
            let values = suite.data["values"][list.as_str().unwrap()].as_array().unwrap();
            contexts = contexts
                .iter()
                .flat_map(|context| {
                    values.iter().map(|v| {
                        let mut next = context.clone();
                        next[name] = v.clone();
                        next
                    })
                })
                .collect();
        }
        let want = case.expect["value"].as_array().unwrap();
        assert_eq!(contexts.len(), want.len(), "{}", case.id);
        let expression = case.input["expression"].as_str().unwrap();
        for place in places(&case.id).unwrap_or_else(|| (0..contexts.len()).collect()) {
            asked += 1;
            let got = ask(compiled, expression, &contexts[place]);
            if !same(&got["value"], &want[place]) || got.get("value").is_none() {
                failures.push(format!("feel-product/{} at {place}: got {got}, want {}", case.id, want[place]));
            }
        }
    }
    report("feel-product", &failures, asked);
}

// blueprint-test: V.feel-product-sample
#[test]
fn v_feel_product_sample() {
    let suite = load("feel-product", &["expression", "fields", "over"], &[]);
    let sample = suite.data["sample"].as_array().unwrap();
    product(|id| Some(sample.iter().filter(|s| s["case"] == id).map(|s| usize::try_from(s["place"].as_u64().unwrap()).unwrap()).collect()));
}

// blueprint-test: V.feel-product
#[test]
#[ignore = "full"]
fn v_feel_product() {
    product(|_| None);
}

// blueprint-test: V.mapping
#[test]
fn v_mapping() {
    let suite = load("mapping", &["mapping", "event"], &["error"]);
    let cases = mapping();
    let mut n = 0;
    check("mapping", &suite.cases, |c| {
        n += 1;
        match &cases[n - 1] {
            Case::Error(class) => json!({ "error": class }),
            Case::Value(eval) => json!({ "value": eval(&c.input["event"]).0 }),
        }
    });
}

// blueprint-test: R7-3.clock-texts
#[test]
fn clock_texts() {
    // SAFETY: no other thread runs yet.
    unsafe { std::env::set_var("TZ", "Pacific/Auckland") };
    let at = chrono::DateTime::parse_from_rfc3339("2026-03-01T14:05:06.070Z").expect("a time");
    assert_eq!(at.with_timezone(&chrono::Local).format("%F").to_string(), "2026-03-02", "the zone is not in force");
    let clocks = |at: &str| {
        crate::feel_runtime::stop_at(chrono::DateTime::parse_from_rfc3339(at).expect("a time").timestamp_millis());
        [crate::feel_runtime::today(), crate::feel_runtime::now()]
    };
    assert_eq!(clocks("2026-03-01T04:05:06.070Z"), ["2026-03-01", "2026-03-01T04:05:06.070Z"]);
    // Already the next day in the zone of the process.
    assert_eq!(clocks("2026-03-01T12:30:00.000Z"), ["2026-03-01", "2026-03-01T12:30:00.000Z"]);
}
