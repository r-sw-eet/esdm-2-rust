//! Emitted Rust really compiles and evaluates: each case pastes the emitted guard verbatim (the
//! macro checks it against the emitter, whitespace aside) and runs it on a state where the guard
//! must hold and one where it must not.

#[path = "../runtime/feel_runtime.rs"]
mod feel_runtime;

use esdm_feel::{Binding, Emitter, FeelType, parse, parse_mapping};
use feel_runtime as rt;
use serde_json::{Value, json};

#[derive(Clone)]
struct State {
    amount: f64,
    quantity: i64,
    status: Option<String>,
    valid_until: String,
    tags: Vec<String>,
    customer: Value,
    cancelled_at: Option<String>,
    paid: bool,
    defects: i64,
    amounts: Vec<f64>,
    total: i64,
    count: u32,
    product: String,
    lines: Value,
}

fn base() -> State {
    State {
        amount: 0.0,
        quantity: 0,
        status: None,
        valid_until: "2026-01-01".to_owned(),
        tags: Vec::new(),
        customer: json!({}),
        cancelled_at: None,
        paid: false,
        defects: 0,
        amounts: Vec::new(),
        total: 0,
        count: 0,
        product: String::new(),
        lines: json!([]),
    }
}

fn snake(name: &str) -> String {
    name.chars()
        .flat_map(|c| {
            if c.is_ascii_uppercase() {
                vec!['_', c.to_ascii_lowercase()]
            } else {
                vec![c]
            }
        })
        .collect()
}

fn scope(name: &str) -> Option<Binding> {
    let (ty, optional) = match name {
        "amount" => (FeelType::Number, false),
        "quantity" | "defects" | "total" | "count" => (FeelType::Integer, false),
        "status" => (FeelType::String, true),
        "cancelledAt" => (FeelType::DateTime, true),
        "validUntil" => (FeelType::Date, false),
        "tags" => (FeelType::List(Box::new(FeelType::String)), false),
        "amounts" => (FeelType::List(Box::new(FeelType::Number)), false),
        "customer" => (FeelType::Object, false),
        "lines" => (FeelType::List(Box::new(FeelType::Object)), false),
        "paid" => (FeelType::Boolean, false),
        "product" => (FeelType::String, false),
        _ => return None,
    };
    Some(Binding::new(format!("state.{}", snake(name)), ty, optional))
}

fn squash(code: &str) -> String {
    code.chars().filter(|c| !c.is_whitespace()).collect()
}

macro_rules! case {
    ($feel:literal, yes: $yes:expr, no: $no:expr, $state:ident => $($code:tt)+) => {{
        let emitted = Emitter::new("rt").guard(&parse($feel).unwrap(), &scope).unwrap();
        assert_eq!(squash(&emitted), squash(stringify!($($code)+)), "pasted code is stale for {}", $feel);
        let guard = |$state: &State| -> bool { $($code)+ };
        assert!(guard(&$yes), "{} should hold", $feel);
        assert!(!guard(&$no), "{} should not hold", $feel);
    }};
}

fn st(f: impl FnOnce(&mut State)) -> State {
    let mut s = base();
    f(&mut s);
    s
}

#[test]
fn comparisons() {
    case!("amount >= 100", yes: st(|s| s.amount = 100.0), no: st(|s| s.amount = 99.5),
        state => rt::truthy(&rt::ge(&rt::val(&state.amount), &rt::Value::from(100_i64))));
    case!("status != \"sent\"", yes: st(|s| s.status = Some("draft".into())), no: st(|s| s.status = Some("sent".into())),
        state => rt::truthy(&rt::ne(&rt::val(&state.status), &rt::Value::from("sent"))));
    // An i64 field against an integer literal: equal by value.
    case!("defects = 0", yes: st(|s| s.defects = 0), no: st(|s| s.defects = 2),
        state => rt::truthy(&rt::eq(&rt::val(&state.defects), &rt::Value::from(0_i64))));
    case!("amount = 12.5", yes: st(|s| s.amount = 12.5), no: st(|s| s.amount = 12.0),
        state => rt::truthy(&rt::eq(&rt::val(&state.amount), &rt::Value::from(12.5_f64))));
    case!("quantity < 3", yes: st(|s| s.quantity = 2), no: st(|s| s.quantity = 3),
        state => rt::truthy(&rt::lt(&rt::val(&state.quantity), &rt::Value::from(3_i64))));
    case!("quantity <= 3", yes: st(|s| s.quantity = 3), no: st(|s| s.quantity = 4),
        state => rt::truthy(&rt::le(&rt::val(&state.quantity), &rt::Value::from(3_i64))));
    case!("quantity > 3", yes: st(|s| s.quantity = 4), no: st(|s| s.quantity = 3),
        state => rt::truthy(&rt::gt(&rt::val(&state.quantity), &rt::Value::from(3_i64))));
    case!("paid = true", yes: st(|s| s.paid = true), no: base(),
        state => rt::truthy(&rt::eq(&rt::val(&state.paid), &rt::Value::Bool(true))));
}

#[test]
fn boolean_logic() {
    case!("amount > 1 and status = \"sent\"",
        yes: st(|s| { s.amount = 2.0; s.status = Some("sent".into()) }),
        no: st(|s| { s.amount = 2.0; s.status = Some("draft".into()) }),
        state => rt::truthy(&rt::and(rt::gt(&rt::val(&state.amount), &rt::Value::from(1_i64)), || rt::eq(&rt::val(&state.status), &rt::Value::from("sent")))));
    case!("paid or quantity > 5", yes: st(|s| s.quantity = 6), no: st(|s| s.quantity = 5),
        state => rt::truthy(&rt::or(rt::val(&state.paid), || rt::gt(&rt::val(&state.quantity), &rt::Value::from(5_i64)))));
    case!("not(paid)", yes: base(), no: st(|s| s.paid = true),
        state => rt::truthy(&rt::not(rt::val(&state.paid))));
    case!("(paid or quantity > 5) and not(status = \"sent\")",
        yes: st(|s| s.paid = true),
        no: st(|s| { s.paid = true; s.status = Some("sent".into()) }),
        state => rt::truthy(&rt::and(rt::or(rt::val(&state.paid), || rt::gt(&rt::val(&state.quantity), &rt::Value::from(5_i64))), || rt::not(rt::eq(&rt::val(&state.status), &rt::Value::from("sent"))))));
}

#[test]
fn arithmetic() {
    case!("amount * quantity >= 5000",
        yes: st(|s| { s.amount = 2500.0; s.quantity = 2 }),
        no: st(|s| { s.amount = 2499.0; s.quantity = 2 }),
        state => rt::truthy(&rt::ge(&rt::mul(&rt::val(&state.amount), &rt::val(&state.quantity)), &rt::Value::from(5000_i64))));
    // A zero divisor is null, so the guard is false rather than a panic or infinity.
    case!("total / count > 1",
        yes: st(|s| { s.total = 3; s.count = 2 }),
        no: st(|s| { s.total = 3; s.count = 0 }),
        state => rt::truthy(&rt::gt(&rt::div(&rt::val(&state.total), &rt::val(&state.count)), &rt::Value::from(1_i64))));
    // Two integers divide in the real domain: 3 / 2 is 1.5, never 1.
    case!("quantity / 2 = 1.5", yes: st(|s| s.quantity = 3), no: st(|s| s.quantity = 2),
        state => rt::truthy(&rt::eq(&rt::div(&rt::val(&state.quantity), &rt::Value::from(2_i64)), &rt::Value::from(1.5_f64))));
    case!("amount + 1 > 10", yes: st(|s| s.amount = 9.5), no: st(|s| s.amount = 9.0),
        state => rt::truthy(&rt::gt(&rt::add(&rt::val(&state.amount), &rt::Value::from(1_i64)), &rt::Value::from(10_i64))));
    case!("amount - 1 < 0", yes: st(|s| s.amount = 0.5), no: st(|s| s.amount = 1.0),
        state => rt::truthy(&rt::lt(&rt::sub(&rt::val(&state.amount), &rt::Value::from(1_i64)), &rt::Value::from(0_i64))));
    case!("amount > -1", yes: st(|s| s.amount = -0.5), no: st(|s| s.amount = -1.0),
        state => rt::truthy(&rt::gt(&rt::val(&state.amount), &rt::Value::from(-1_i64))));
    case!("-amount > 1", yes: st(|s| s.amount = -2.0), no: st(|s| s.amount = 2.0),
        state => rt::truthy(&rt::gt(&rt::neg(&rt::val(&state.amount)), &rt::Value::from(1_i64))));
}

#[test]
fn between_ranges_and_membership() {
    case!("quantity between 1 and 10", yes: st(|s| s.quantity = 10), no: st(|s| s.quantity = 11),
        state => rt::truthy(&rt::and(rt::ge(&rt::val(&state.quantity), &rt::Value::from(1_i64)), || rt::le(&rt::val(&state.quantity), &rt::Value::from(10_i64)))));
    case!("quantity in [1..10]", yes: st(|s| s.quantity = 1), no: st(|s| s.quantity = 0),
        state => rt::truthy(&rt::and(rt::ge(&rt::val(&state.quantity), &rt::Value::from(1_i64)), || rt::le(&rt::val(&state.quantity), &rt::Value::from(10_i64)))));
    case!("status in [\"sent\", \"drafted\"]", yes: st(|s| s.status = Some("drafted".into())), no: base(),
        state => rt::truthy(&rt::is_in(&rt::val(&state.status), &[rt::Value::from("sent"), rt::Value::from("drafted")])));
    case!("quantity in [1, 2, 3]", yes: st(|s| s.quantity = 3), no: st(|s| s.quantity = 4),
        state => rt::truthy(&rt::is_in(&rt::val(&state.quantity), &[rt::Value::from(1_i64), rt::Value::from(2_i64), rt::Value::from(3_i64)])));
}

#[test]
fn empty_membership_is_always_false() {
    let code = Emitter::new("rt")
        .guard(&parse("status in []").unwrap(), &scope)
        .unwrap();
    assert_eq!(code, "rt::truthy(&rt::is_in(&rt::val(&state.status), &[]))");
    let negated = Emitter::new("rt")
        .guard(&parse("not(status in [])").unwrap(), &scope)
        .unwrap();
    assert_eq!(
        negated,
        "rt::truthy(&rt::not(rt::is_in(&rt::val(&state.status), &[])))"
    );
    for state in [base(), st(|s| s.status = Some(String::new()))] {
        assert!(!rt::truthy(&rt::is_in(&rt::val(&state.status), &[])));
        assert!(rt::truthy(&rt::not(rt::is_in(
            &rt::val(&state.status),
            &[]
        ))));
    }
}

#[test]
fn conditionals() {
    case!("if quantity > 1 then amount * quantity >= 5000 else amount >= 99999",
        yes: st(|s| { s.quantity = 2; s.amount = 2500.0 }),
        no: st(|s| { s.quantity = 1; s.amount = 2500.0 }),
        state => rt::truthy(&if rt::truthy(&rt::gt(&rt::val(&state.quantity), &rt::Value::from(1_i64))) { rt::ge(&rt::mul(&rt::val(&state.amount), &rt::val(&state.quantity)), &rt::Value::from(5000_i64)) } else { rt::ge(&rt::val(&state.amount), &rt::Value::from(99999_i64)) }));
    case!("(if paid then \"bulk\" else \"single\") = \"bulk\"", yes: st(|s| s.paid = true), no: base(),
        state => rt::truthy(&rt::eq(&if rt::truthy(&rt::val(&state.paid)) { rt::Value::from("bulk") } else { rt::Value::from("single") }, &rt::Value::from("bulk"))));
}

#[test]
fn collection_and_string_functions() {
    case!("count(tags) >= 1", yes: st(|s| s.tags = vec!["rush".into()]), no: base(),
        state => rt::truthy(&rt::ge(&rt::count(&rt::val(&state.tags)), &rt::Value::from(1_i64))));
    case!("sum(amounts) > 10", yes: st(|s| s.amounts = vec![4.5, 6.0]), no: st(|s| s.amounts = vec![4.0, 6.0]),
        state => rt::truthy(&rt::gt(&rt::sum(&rt::val(&state.amounts)), &rt::Value::from(10_i64))));
    case!("starts with(product, \"wid\")", yes: st(|s| s.product = "widget".into()), no: st(|s| s.product = "gadget".into()),
        state => rt::truthy(&rt::starts_with(&rt::val(&state.product), &rt::Value::from("wid"))));
    case!("ends with(product, \"get\")", yes: st(|s| s.product = "widget".into()), no: st(|s| s.product = "gizmo".into()),
        state => rt::truthy(&rt::ends_with(&rt::val(&state.product), &rt::Value::from("get"))));
    case!("contains(product, \"dg\")", yes: st(|s| s.product = "widget".into()), no: st(|s| s.product = "gizmo".into()),
        state => rt::truthy(&rt::contains(&rt::val(&state.product), &rt::Value::from("dg"))));
}

#[test]
fn dates_and_clock() {
    // ISO dates order as strings, which is the whole reason `>=` goes through the runtime.
    case!("validUntil >= today()", yes: st(|s| s.valid_until = "2999-01-01".into()), no: st(|s| s.valid_until = "2000-01-01".into()),
        state => rt::truthy(&rt::ge(&rt::val(&state.valid_until), &rt::today())));
    case!("date(\"2026-01-01\") <= validUntil", yes: base(), no: st(|s| s.valid_until = "2025-12-31".into()),
        state => rt::truthy(&rt::le(&rt::date(&rt::Value::from("2026-01-01")), &rt::val(&state.valid_until))));
    case!("date(validUntil) = validUntil", yes: base(), no: st(|s| s.valid_until = "2026-02-30".into()),
        state => rt::truthy(&rt::eq(&rt::date(&rt::val(&state.valid_until)), &rt::val(&state.valid_until))));
    case!("validUntil + duration(\"P14D\") >= \"2026-03-01\"",
        yes: st(|s| s.valid_until = "2026-02-15".into()), no: st(|s| s.valid_until = "2026-02-14".into()),
        state => rt::truthy(&rt::ge(&rt::date_plus_days(&rt::val(&state.valid_until), 14), &rt::Value::from("2026-03-01"))));
    case!("validUntil - duration(\"P1W\") = \"2026-02-22\"",
        yes: st(|s| s.valid_until = "2026-03-01".into()), no: st(|s| s.valid_until = "2026-02-28".into()),
        state => rt::truthy(&rt::eq(&rt::date_plus_days(&rt::val(&state.valid_until), -7), &rt::Value::from("2026-02-22"))));
    case!("validUntil + duration(\"P2W\") >= today()",
        yes: st(|s| s.valid_until = "2999-01-01".into()), no: st(|s| s.valid_until = "2000-01-01".into()),
        state => rt::truthy(&rt::ge(&rt::date_plus_days(&rt::val(&state.valid_until), 14), &rt::today())));
    case!("cancelledAt < now()",
        yes: st(|s| s.cancelled_at = Some("2001-02-03T04:05:06.000Z".into())), no: base(),
        state => rt::truthy(&rt::lt(&rt::val(&state.cancelled_at), &rt::now())));
}

#[test]
fn paths_quantifiers_and_null() {
    case!("customer.name = \"ada\"", yes: st(|s| s.customer = json!({"name": "ada"})), no: st(|s| s.customer = json!({"name": "bob"})),
        state => rt::truthy(&rt::eq(&rt::property(&rt::val(&state.customer), "name"), &rt::Value::from("ada"))));
    case!("customer.address.city = \"Habel\"",
        yes: st(|s| s.customer = json!({"address": {"city": "Habel"}})), no: base(),
        state => rt::truthy(&rt::eq(&rt::property(&rt::property(&rt::val(&state.customer), "address"), "city"), &rt::Value::from("Habel"))));
    case!("every t in tags satisfies t != \"\"",
        yes: st(|s| s.tags = vec!["a".into()]), no: st(|s| s.tags = vec!["a".into(), String::new()]),
        state => rt::truthy(&rt::every(&rt::val(&state.tags), |_feel_t: &rt::Value| rt::truthy(&rt::ne(&rt::val(_feel_t), &rt::Value::from(""))))));
    case!("some l in lines satisfies l.quantity > 5",
        yes: st(|s| s.lines = json!([{"quantity": 1}, {"quantity": 6}])), no: st(|s| s.lines = json!([{"quantity": 5}])),
        state => rt::truthy(&rt::some(&rt::val(&state.lines), |_feel_l: &rt::Value| rt::truthy(&rt::gt(&rt::property(&rt::val(_feel_l), "quantity"), &rt::Value::from(5_i64))))));
    case!("some t in tags satisfies every t in tags satisfies t = \"rush\"",
        yes: st(|s| s.tags = vec!["rush".into()]), no: st(|s| s.tags = vec!["rush".into(), "late".into()]),
        state => rt::truthy(&rt::some(&rt::val(&state.tags), |_feel_t: &rt::Value| rt::truthy(&rt::every(&rt::val(&state.tags), |_feel_t: &rt::Value| rt::truthy(&rt::eq(&rt::val(_feel_t), &rt::Value::from("rush"))))))));
    case!("cancelledAt = null", yes: base(), no: st(|s| s.cancelled_at = Some("2026-01-01T00:00:00Z".into())),
        state => rt::truthy(&rt::eq(&rt::val(&state.cancelled_at), &rt::Value::Null)));
    case!("cancelledAt != null", yes: st(|s| s.cancelled_at = Some("2026-01-01T00:00:00Z".into())), no: base(),
        state => rt::truthy(&rt::ne(&rt::val(&state.cancelled_at), &rt::Value::Null)));
}

#[test]
fn a_computed_list_goes_through_serde_into_the_field_type() {
    let node = parse("if paid then tags else customer.tags").unwrap();
    let list = FeelType::List(Box::new(FeelType::String));
    let code = Emitter::new("rt")
        .assign(&node, &scope, &list, false)
        .unwrap();
    assert_eq!(
        code,
        "serde_json::from_value(if rt::truthy(&rt::val(&state.paid)) { rt::val(&state.tags) } else { rt::property(&rt::val(&state.customer), \"tags\") }).ok().unwrap_or_default()"
    );
    let pick = |state: &State| -> Vec<String> {
        serde_json::from_value(if rt::truthy(&rt::val(&state.paid)) {
            rt::val(&state.tags)
        } else {
            rt::property(&rt::val(&state.customer), "tags")
        })
        .ok()
        .unwrap_or_default()
    };
    assert_eq!(
        pick(&st(|s| {
            s.paid = true;
            s.tags = vec!["a".into()]
        })),
        ["a"]
    );
    assert_eq!(pick(&st(|s| s.customer = json!({"tags": ["b"]}))), ["b"]);
    assert!(pick(&st(|s| s.customer = json!({"tags": "not a list"}))).is_empty());
}

#[test]
fn a_mapping_assigns_typed_fields() {
    let mapping = parse_mapping(
        "{ total: amount * quantity, half: quantity / 2, due: validUntil + duration(\"P14D\"), name: product, note: status }",
    )
    .unwrap();
    let target = |key: &str| match key {
        "total" => Some((FeelType::Integer, false)),
        "half" => Some((FeelType::Integer, true)),
        "due" => Some((FeelType::Date, false)),
        "name" => Some((FeelType::String, false)),
        "note" => Some((FeelType::String, false)),
        _ => None,
    };
    let code: Vec<(String, String)> = Emitter::new("rt")
        .mapping(&mapping, &scope, target)
        .unwrap();
    let pasted = [
        (
            "total",
            "rt::as_i64(&rt::mul(&rt::val(&state.amount), &rt::val(&state.quantity))).unwrap_or_default()",
        ),
        (
            "half",
            "rt::as_i64(&rt::div(&rt::val(&state.quantity), &rt::Value::from(2_i64)))",
        ),
        (
            "due",
            "rt::as_text(&rt::date_plus_days(&rt::val(&state.valid_until), 14)).unwrap_or_default()",
        ),
        ("name", "state.product.clone()"),
        (
            "note",
            "rt::as_text(&rt::val(&state.status)).unwrap_or_default()",
        ),
    ];
    assert_eq!(
        code,
        pasted.map(|(k, v)| (k.to_owned(), v.to_owned())).to_vec()
    );

    let state = st(|s| {
        s.amount = 2500.0;
        s.quantity = 3;
        s.valid_until = "2026-02-20".into();
        s.product = "widget".into();
        s.status = Some("sent".into());
    });
    let total: i64 = rt::as_i64(&rt::mul(&rt::val(&state.amount), &rt::val(&state.quantity)))
        .unwrap_or_default();
    let half: Option<i64> =
        rt::as_i64(&rt::div(&rt::val(&state.quantity), &rt::Value::from(2_i64)));
    let due: String =
        rt::as_text(&rt::date_plus_days(&rt::val(&state.valid_until), 14)).unwrap_or_default();
    let name: String = state.product.clone();
    let note: String = rt::as_text(&rt::val(&state.status)).unwrap_or_default();

    assert_eq!(total, 7500);
    // 3 / 2 is 1.5, which an integer field must refuse rather than truncate.
    assert_eq!(half, None);
    assert_eq!(due, "2026-03-06");
    assert_eq!(name, "widget");
    assert_eq!(note, "sent");
}
