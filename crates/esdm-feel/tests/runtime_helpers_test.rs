//! The runtime's own semantics, where a plausible wrong helper would still let a guard compile.

#[path = "../runtime/feel_runtime.rs"]
mod feel_runtime;

use feel_runtime as rt;
use rt::Value;
use serde_json::json;

#[test]
fn the_runtime_source_is_what_the_crate_ships_and_needs_only_serde_json_and_std() {
    let shipped = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/runtime/feel_runtime.rs"
    ))
    .unwrap();
    assert_eq!(esdm_feel::RUNTIME_SOURCE, shipped);
    for line in shipped
        .lines()
        .filter(|l| l.starts_with("use ") || l.starts_with("pub use "))
    {
        let path = line.trim_start_matches("pub ").trim_start_matches("use ");
        assert!(
            path.starts_with("std::") || path.starts_with("serde_json::"),
            "foreign import: {line}"
        );
    }
}

#[test]
fn numbers_compare_by_value_across_rust_types() {
    assert!(rt::equal(&rt::val(&0_u32), &Value::from(0_i64)));
    assert!(rt::equal(&rt::val(&2.0_f64), &Value::from(2_i64)));
    assert!(!rt::equal(&rt::val(&2.5_f64), &Value::from(2_i64)));
    assert!(rt::equal(&json!([1, {"a": 2.0}]), &json!([1.0, {"a": 2}])));
    assert!(!rt::equal(&json!([1, 2]), &json!([1])));
    assert!(!rt::equal(&json!({"a": 1}), &json!({"b": 1})));
    // A string that looks like a number is not one.
    assert!(!rt::equal(&Value::from("1"), &Value::from(1)));
}

#[test]
fn ordering_works_on_like_types_and_is_false_both_ways_otherwise() {
    assert!(rt::truthy(&rt::lt(&Value::from(2), &Value::from(10))));
    // Lexically "10" < "2", so this proves numbers do not fall back to string order.
    assert!(!rt::truthy(&rt::lt(&Value::from(10), &Value::from(2))));
    assert!(rt::truthy(&rt::lt(
        &Value::from("2026-01-31"),
        &Value::from("2026-02-01")
    )));
    for (l, r) in [
        (Value::from(1), Value::from("1")),
        (Value::Null, Value::from(1)),
        (Value::Null, Value::Null),
    ] {
        for f in [rt::lt, rt::le, rt::gt, rt::ge] {
            assert!(!rt::truthy(&f(&l, &r)), "{l} vs {r}");
        }
    }
    assert!(rt::truthy(&rt::le(&Value::from(3), &Value::from(3.0))));
    assert!(rt::truthy(&rt::ge(&Value::from(3), &Value::from(3.0))));
}

#[test]
fn and_or_not_follow_three_valued_logic_and_null_fails_a_guard() {
    let t = || Value::Bool(true);
    let f = || Value::Bool(false);
    let n = || Value::Null;
    assert_eq!(rt::and(t(), t), t());
    assert_eq!(rt::and(t(), f), f());
    assert_eq!(rt::and(n(), f), f());
    assert_eq!(rt::and(t(), n), n());
    assert_eq!(rt::or(f(), f), f());
    assert_eq!(rt::or(n(), t), t());
    assert_eq!(rt::or(f(), n), n());
    assert_eq!(rt::not(n()), n());
    assert_eq!(rt::not(f()), t());
    assert!(!rt::truthy(&n()));
    assert!(!rt::truthy(&Value::from(1)));
    // Short-circuit: the right side never runs once the left decides.
    assert_eq!(rt::and(f(), || panic!("evaluated")), f());
    assert_eq!(rt::or(t(), || panic!("evaluated")), t());
}

#[test]
fn arithmetic_is_real_valued_and_a_zero_divisor_is_null() {
    assert_eq!(rt::div(&Value::from(7), &Value::from(2)), json!(3.5));
    assert_eq!(rt::div(&Value::from(6), &Value::from(2)), json!(3));
    assert_eq!(rt::div(&Value::from(1), &Value::from(0)), Value::Null);
    assert_eq!(rt::div(&Value::from(1), &Value::from(0.0)), Value::Null);
    assert_eq!(rt::mul(&Value::from(2500), &Value::from(2)), json!(5000));
    assert_eq!(rt::add(&Value::from("1"), &Value::from(1)), Value::Null);
    assert_eq!(rt::sub(&Value::Null, &Value::from(1)), Value::Null);
    assert_eq!(rt::neg(&Value::from(2)), json!(-2));
    assert_eq!(rt::neg(&Value::from("2")), Value::Null);
    // Integral results render as integers, as the PHP and TypeScript oracles print them.
    assert_eq!(
        rt::add(&Value::from(0.5), &Value::from(0.5)).to_string(),
        "1"
    );
}

#[test]
fn collection_helpers() {
    assert_eq!(rt::count(&json!(["a", "b"])), json!(2));
    assert_eq!(rt::count(&Value::Null), Value::Null);
    assert_eq!(rt::sum(&json!([1, 2.5])), json!(3.5));
    assert_eq!(rt::sum(&json!([])), json!(0));
    assert_eq!(rt::sum(&json!([1, "x"])), Value::Null);
    assert_eq!(rt::every(&json!([]), |_| json!(false)), Value::Bool(true));
    assert_eq!(rt::some(&json!([]), |_| json!(true)), Value::Bool(false));
    assert_eq!(rt::every(&Value::Null, |_| json!(true)), Value::Null);
    assert_eq!(
        rt::is_in(&Value::from(2), &[Value::from(1), Value::from(2.0)]),
        Value::Bool(true)
    );
    assert_eq!(
        rt::is_in(&Value::Null, &[Value::from(1)]),
        Value::Bool(false)
    );
    assert_eq!(rt::is_in(&Value::Null, &[Value::Null]), Value::Bool(true));
    assert_eq!(rt::property(&json!({"a": {"b": 1}}), "a"), json!({"b": 1}));
    assert_eq!(rt::property(&json!("text"), "a"), Value::Null);
    assert_eq!(rt::property(&json!({"a": 1}), "missing"), Value::Null);
}

#[test]
fn string_helpers_and_null() {
    assert_eq!(
        rt::starts_with(&json!("widget"), &json!("wid")),
        json!(true)
    );
    assert_eq!(
        rt::starts_with(&json!("widget"), &json!("get")),
        json!(false)
    );
    assert_eq!(rt::ends_with(&json!("widget"), &json!("get")), json!(true));
    assert_eq!(rt::contains(&json!("widget"), &json!("dg")), json!(true));
    assert_eq!(rt::contains(&json!("widget"), &json!("x")), json!(false));
    assert_eq!(rt::contains(&Value::Null, &json!("x")), Value::Null);
}

#[test]
fn dates_are_validated_iso_strings() {
    assert_eq!(rt::date(&json!("2026-01-01")), json!("2026-01-01"));
    assert_eq!(
        rt::date(&json!("2026-01-01T10:00:00Z")),
        json!("2026-01-01")
    );
    assert_eq!(rt::date(&json!("2024-02-29")), json!("2024-02-29"));
    for bad in [
        "2026-02-29",
        "2026-13-01",
        "2026-00-10",
        "2026-04-31",
        "26-01-01",
        "2026/01/01",
        "2026-01-01x",
        "",
    ] {
        assert_eq!(rt::date(&json!(bad)), Value::Null, "{bad}");
    }
    assert_eq!(rt::date(&json!(20260101)), Value::Null);
    assert_eq!(
        rt::date_plus_days(&json!("2024-02-28"), 1),
        json!("2024-02-29")
    );
    assert_eq!(
        rt::date_plus_days(&json!("2026-02-28"), 1),
        json!("2026-03-01")
    );
    assert_eq!(
        rt::date_plus_days(&json!("2026-12-31"), 1),
        json!("2027-01-01")
    );
    assert_eq!(
        rt::date_plus_days(&json!("2026-01-01"), -1),
        json!("2025-12-31")
    );
    assert_eq!(
        rt::date_plus_days(&json!("2000-03-01"), -1),
        json!("2000-02-29")
    );
    assert_eq!(
        rt::date_plus_days(&json!("1970-01-01"), -1),
        json!("1969-12-31")
    );
    assert_eq!(rt::date_plus_days(&Value::Null, 1), Value::Null);
}

#[test]
fn the_clock_reads_iso_utc() {
    let today = rt::today();
    let today = today.as_str().unwrap();
    assert_eq!(rt::date(&json!(today)), json!(today));
    assert!(today > "2026-01-01" && today < "2100-01-01", "{today}");

    let now = rt::now();
    let now = now.as_str().unwrap();
    assert_eq!(now.len(), 24, "{now}");
    assert!(now.ends_with('Z') && now.as_bytes()[10] == b'T' && now.as_bytes()[19] == b'.');
    assert_eq!(rt::date(&json!(now)), json!(&now[..10]));
}

#[test]
fn mapping_conversions_refuse_rather_than_coerce() {
    assert_eq!(rt::as_i64(&json!(7)), Some(7));
    assert_eq!(rt::as_i64(&json!(7.0)), Some(7));
    assert_eq!(rt::as_i64(&json!(7.5)), None);
    assert_eq!(rt::as_i64(&json!("7")), None);
    assert_eq!(rt::as_f64(&json!(7)), Some(7.0));
    assert_eq!(rt::as_text(&json!("x")), Some("x".to_owned()));
    assert_eq!(rt::as_text(&json!(1)), None);
    assert_eq!(rt::as_bool(&json!(true)), Some(true));
    assert_eq!(rt::as_bool(&Value::Null), None);
}

#[test]
fn model_types_become_feel_values() {
    assert_eq!(rt::val(&Some("a".to_owned())), json!("a"));
    assert_eq!(rt::val(&None::<String>), Value::Null);
    assert_eq!(rt::val(&vec![1_i64, 2]), json!([1, 2]));
    assert_eq!(rt::val(&f64::NAN), Value::Null);
    assert_eq!(rt::val(&1.5_f32), json!(1.5));
    let map: std::collections::BTreeMap<String, i64> = [("a".to_owned(), 1)].into();
    assert_eq!(rt::val(&map), json!({"a": 1}));
    assert_eq!(rt::val("s"), json!("s"));
}
