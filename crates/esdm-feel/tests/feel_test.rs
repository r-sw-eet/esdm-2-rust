//! Port of the TypeScript sibling's `tests/feel_test.ts`; the TypeScript-emission checks become Rust-emission checks.

use esdm_feel::{
    Binding, EmitError, Emitter, FeelType, Node, Op, parse, validate, validation_errors,
};

fn id(name: &str) -> Box<Node> {
    Box::new(Node::id(name))
}

fn any(name: &str) -> Option<Binding> {
    Some(Binding::new(format!("state.{name}"), FeelType::Any, false))
}

fn rust(source: &str) -> String {
    Emitter::new("rt")
        .value(&parse(source).unwrap(), &any)
        .unwrap()
}

#[test]
fn parses_comparisons_with_clock_functions() {
    assert_eq!(
        parse("validUntil >= today()").unwrap(),
        Node::Bin {
            op: Op::Ge,
            l: id("validUntil"),
            r: Box::new(Node::Call {
                func: "today".into(),
                args: vec![],
                time: false,
            }),
            time: false,
        }
    );
}

#[test]
fn or_is_looser_than_and() {
    let Node::Or(l, _) = parse("a = 1 and b = 2 or c = 3").unwrap() else {
        panic!("expected or at the top")
    };
    assert!(matches!(*l, Node::And(..)));
    let Node::Or(_, r) = parse("a = 1 or b = 2 and c = 3").unwrap() else {
        panic!("expected or at the top")
    };
    assert!(matches!(*r, Node::And(..)));
}

#[test]
fn parses_membership_over_literal_lists() {
    assert_eq!(
        parse("status in [\"sent\", \"drafted\"]").unwrap(),
        Node::In {
            e: id("status"),
            list: vec![Node::Str("sent".into()), Node::Str("drafted".into())],
            time: false,
        }
    );
}

#[test]
fn parses_not_and_parentheses() {
    assert_eq!(
        parse("not (paid = true)").unwrap(),
        Node::Not(Box::new(Node::bin(
            Op::Eq,
            Node::id("paid"),
            Node::Bool(true)
        )))
    );
}

#[test]
fn rejects_malformed_expressions_with_the_siblings_messages() {
    let message = |s: &str| parse(s).unwrap_err().to_string();
    assert_eq!(message("("), "Unexpected token \"\"");
    assert_eq!(message("a >"), "Unexpected token \"\"");
    assert_eq!(message("a ~ b"), "Unexpected character at 2: \"~\"");
    assert_eq!(message("a in [1, 2"), "Expected \"]\", got \"\"");
    assert_eq!(message("if a then b"), "Expected \"else\" in a conditional");
}

#[test]
fn validate_binds_identifiers_against_allowed_fields() {
    let ast = parse("validUntil >= today() and status = \"sent\"").unwrap();
    assert_eq!(validate(&ast, &["validUntil", "status"], &[]), Ok(()));
    assert_eq!(
        validate(&ast, &["status"], &[]).unwrap_err().errors,
        vec!["unknown field \"validUntil\""]
    );
}

#[test]
fn null_is_a_literal_not_a_field_name() {
    let ast = parse("cancelledAt = null").unwrap();
    assert_eq!(ast, Node::bin(Op::Eq, Node::id("cancelledAt"), Node::Null));
    assert!(validation_errors(&ast, &["cancelledAt"], &[]).is_empty());
}

#[test]
fn a_negative_literal_folds() {
    assert_eq!(
        parse("amount > -1").unwrap(),
        Node::bin(Op::Gt, Node::id("amount"), Node::Num(-1.0))
    );
    assert_eq!(
        parse("-amount > 1").unwrap(),
        Node::bin(Op::Gt, Node::Neg(id("amount")), Node::Num(1.0))
    );
}

#[test]
fn between_and_ranges_desugar_into_two_comparisons() {
    let expected = parse("qty >= 1 and qty <= 10").unwrap();
    assert_eq!(parse("qty between 1 and 10").unwrap(), expected);
    assert_eq!(parse("qty in [1..10]").unwrap(), expected);
    assert!(matches!(
        parse("status in [\"a\", \"b\"]").unwrap(),
        Node::In { .. }
    ));
}

#[test]
fn arithmetic_binds_tighter_than_comparison_and_star_tighter_than_plus() {
    assert_eq!(
        parse("x = 1 + 2 * 3").unwrap(),
        parse("x = 1 + (2 * 3)").unwrap()
    );
    assert_ne!(
        parse("x = 1 + 2 * 3").unwrap(),
        parse("x = (1 + 2) * 3").unwrap()
    );
    assert_eq!(parse("a - b - c").unwrap(), parse("(a - b) - c").unwrap());
    assert_eq!(
        rust("amount * qty >= 5000"),
        "rt::ge(&rt::mul(&rt::val(&state.amount), &rt::val(&state.qty)), &rt::Value::from(5000_i64))"
    );
}

#[test]
fn the_arithmetic_gate_rejects_what_the_amendment_says_it_should() {
    let types = [
        ("amount", "number"),
        ("quantity", "integer"),
        ("status", "string"),
    ];
    let allowed = ["amount", "quantity", "status"];
    let errors = |s: &str| validation_errors(&parse(s).unwrap(), &allowed, &types);

    assert!(errors("amount * quantity >= 5000").is_empty());
    assert_eq!(
        errors("status * 2 > 1"),
        vec!["arithmetic on the string field \"status\""]
    );
    assert_eq!(errors("amount / 0 > 1"), vec!["division by a literal zero"]);
    assert!(errors("amount / 0.5 > 1").is_empty());
}

#[test]
fn conditionals_parse_bind_and_compile() {
    let e = "if quantity > 1 then amount * quantity >= 5000 else amount >= 99999";
    let types = [("amount", "number"), ("quantity", "integer")];
    assert!(validation_errors(&parse(e).unwrap(), &["amount", "quantity"], &types).is_empty());
    assert_eq!(
        rust("if a then 1 else 2"),
        "if rt::truthy(&rt::val(&state.a)) { rt::Value::from(1_i64) } else { rt::Value::from(2_i64) }"
    );
}

#[test]
fn calls_carry_arguments_and_their_arity_is_checked() {
    assert!(
        validation_errors(
            &parse("contains(product, \"c\")").unwrap(),
            &["product"],
            &[]
        )
        .is_empty()
    );
    assert_eq!(
        validation_errors(&parse("starts with(product)").unwrap(), &["product"], &[]),
        vec!["starts with takes 2 arguments, got 1"]
    );
    assert_eq!(
        Emitter::default().value(&parse("starts with(product)").unwrap(), &any),
        Err(EmitError::Arity {
            func: "starts with".into(),
            expected: 2,
            got: 1
        })
    );
}

#[test]
fn date_arithmetic_is_a_shift_and_the_duration_is_resolved_at_generation() {
    assert_eq!(
        rust("validUntil + duration(\"P2W\") >= today()"),
        "rt::ge(&rt::date_plus_days(&rt::val(&state.validUntil), 14), &rt::today())"
    );
    assert_eq!(
        rust("validUntil - duration(\"P3D\")"),
        "rt::date_plus_days(&rt::val(&state.validUntil), -3)"
    );
    let months = Emitter::default().value(
        &parse("validUntil + duration(\"P1M\") >= today()").unwrap(),
        &any,
    );
    assert_eq!(months, Err(EmitError::Duration));
    assert_eq!(
        months.unwrap_err().to_string(),
        "duration() takes a literal of the form P<n>D or P<n>W"
    );
    let computed = Emitter::default().value(&parse("validUntil + duration(unit)").unwrap(), &any);
    assert_eq!(computed, Err(EmitError::Duration));
}

#[test]
fn collections_and_paths_compile_and_the_quantifier_variable_is_scoped() {
    assert_eq!(
        rust("count(tags) >= 1"),
        "rt::ge(&rt::count(&rt::val(&state.tags)), &rt::Value::from(1_i64))"
    );
    assert!(
        rust("every t in tags satisfies t != \"\"")
            .contains("rt::every(&rt::val(&state.tags), |_feel_t: &rt::Value|")
    );
    assert_eq!(
        rust("customer.name = \"ada\""),
        "rt::eq(&rt::property(&rt::val(&state.customer), \"name\"), &rt::Value::from(\"ada\"))"
    );

    assert!(
        validation_errors(
            &parse("every t in tags satisfies t != \"\"").unwrap(),
            &["tags"],
            &[]
        )
        .is_empty()
    );
    assert_eq!(
        validation_errors(
            &parse("some t in tags satisfies u = 1").unwrap(),
            &["tags"],
            &[]
        ),
        vec!["unknown field \"u\""]
    );
    // The variable is not in scope outside its predicate.
    assert_eq!(
        validation_errors(
            &parse("(some t in tags satisfies t = 1) and t = 2").unwrap(),
            &["tags"],
            &[]
        ),
        vec!["unknown field \"t\""]
    );
}

#[test]
fn the_quantifier_variable_shadows_a_field_of_the_same_name() {
    let code = rust("some tags in tags satisfies tags = \"x\"");
    assert_eq!(
        code,
        "rt::some(&rt::val(&state.tags), |_feel_tags: &rt::Value| rt::eq(&rt::val(_feel_tags), &rt::Value::from(\"x\")))"
    );
}

#[test]
fn an_unknown_name_is_an_emit_error_not_a_guess() {
    let only_amount =
        |name: &str| (name == "amount").then(|| Binding::new("s.amount", FeelType::Number, false));
    assert_eq!(
        Emitter::default().guard(&parse("amount > 1 and missing = 2").unwrap(), &only_amount),
        Err(EmitError::UnknownName("missing".into()))
    );
    assert_eq!(
        Emitter::default()
            .guard(&parse("amount > 1").unwrap(), &only_amount)
            .unwrap(),
        "crate::feel_runtime::truthy(&crate::feel_runtime::gt(&crate::feel_runtime::val(&s.amount), &crate::feel_runtime::Value::from(1_i64)))"
    );
}

#[test]
fn literals_emit_as_valid_rust() {
    assert_eq!(rust("12.5"), "rt::Value::from(12.5_f64)");
    assert_eq!(rust("-0.25"), "rt::Value::from(-0.25_f64)");
    assert_eq!(rust("007"), "rt::Value::from(7_i64)");
    assert_eq!(rust("\"a\\b\""), "rt::Value::from(\"a\\\\b\")");
    assert_eq!(rust("null"), "rt::Value::Null");
    assert_eq!(rust("false"), "rt::Value::Bool(false)");
}
