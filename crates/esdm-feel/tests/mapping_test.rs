//! Port of the TypeScript sibling's `tests/mapping_test.ts` and the FEEL side of `reactionMapping_test.ts`.

use esdm_feel::{Binding, EmitError, Emitter, FeelType, Node, parse_mapping, validate_mapping};

#[test]
fn parse_mapping_keeps_the_author_order() {
    let mapping = parse_mapping("{ requestId: id, product: product }").unwrap();
    assert_eq!(mapping.keys().collect::<Vec<_>>(), ["requestId", "product"]);
    assert_eq!(mapping.get("requestId"), Some(&Node::id("id")));
    let reversed = parse_mapping("{ product: product, requestId: id }").unwrap();
    assert_eq!(
        reversed.keys().collect::<Vec<_>>(),
        ["product", "requestId"]
    );
}

#[test]
fn parse_mapping_keeps_commas_inside_a_nested_expression() {
    let mapping = parse_mapping("{ tier: status in [\"gold\", \"silver\"], id: id }").unwrap();
    assert_eq!(mapping.keys().collect::<Vec<_>>(), ["tier", "id"]);
    assert!(matches!(mapping.get("tier"), Some(Node::In { list, .. }) if list.len() == 2));
}

#[test]
fn a_colon_inside_a_string_is_not_the_key_separator() {
    let mapping = parse_mapping("{ a: \"x:y\", b: id }").unwrap();
    assert_eq!(mapping.get("a"), Some(&Node::Str("x:y".into())));
}

#[test]
fn validate_mapping_binds_values_against_the_handled_event_fields() {
    let mapping = parse_mapping("{ requestId: id, name: customerName }").unwrap();
    assert_eq!(validate_mapping(&mapping, &["id", "customerName"], &[]), Ok(()));
    assert_eq!(
        validate_mapping(&mapping, &["id"], &[]).unwrap_err().errors,
        vec!["name: unknown field \"customerName\""]
    );
}

#[test]
fn validate_mapping_types_values_by_the_handled_event_fields() {
    let mapping = parse_mapping("{ id: readerId, reason: readerId + 1 }").unwrap();
    assert_eq!(
        validate_mapping(&mapping, &["readerId"], &[("readerId", "string")]).unwrap_err().errors,
        vec!["reason: arithmetic on the string field \"readerId\""]
    );
}

#[test]
fn a_qualified_path_is_typed_by_its_root_and_never_by_its_bare_name() {
    use esdm_feel::{arithmetic_errors, parse};
    let types = [("state.due", "integer"), ("event.due", "string")];
    assert_eq!(arithmetic_errors(&parse("event.due + 1").unwrap(), &types), vec!["arithmetic on the string field \"event.due\""]);
    assert!(arithmetic_errors(&parse("state.due + 1").unwrap(), &types).is_empty(), "a shared name takes its own root's type");
}

#[test]
fn parse_mapping_rejects_anything_that_is_not_a_context_literal() {
    let message = |s: &str| parse_mapping(s).unwrap_err().to_string();
    assert!(message("requestId: id").contains("context literal"));
    assert!(message("{ }").contains("at least one field"));
    assert!(message("{ id }").contains("key: expression"));
    assert!(message("{ id: id, id: product }").contains("twice"));
    assert!(message("{ 1x: id }").contains("not a field name"));
    assert_eq!(message("{ a: b c }"), "Expected eof, got \"c\"");
}

fn event(name: &str) -> Option<Binding> {
    ["id", "customerName", "product", "quantity"]
        .contains(&name)
        .then(|| {
            Binding::new(
                format!("event.{name}"),
                if name == "quantity" {
                    FeelType::Integer
                } else {
                    FeelType::String
                },
                false,
            )
        })
}

fn command(key: &str) -> Option<(FeelType, bool)> {
    match key {
        "requestId" | "customerName" | "product" => Some((FeelType::String, false)),
        "quantity" => Some((FeelType::Integer, false)),
        _ => None,
    }
}

#[test]
fn the_default_mapping_passes_each_field_straight_through() {
    let mapping = parse_mapping(
        "{ requestId: id, customerName: customerName, product: product, quantity: quantity }",
    )
    .unwrap();
    let code = Emitter::default()
        .mapping(&mapping, &event, command)
        .unwrap();
    assert_eq!(
        code,
        [
            ("requestId", "event.id.clone()"),
            ("customerName", "event.customerName.clone()"),
            ("product", "event.product.clone()"),
            ("quantity", "event.quantity"),
        ]
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
    );
}

#[test]
fn a_different_mapping_reaches_the_emitted_fields() {
    let swapped = parse_mapping(
        "{ requestId: id, customerName: product, product: customerName, quantity: quantity }",
    )
    .unwrap();
    let code = Emitter::default()
        .mapping(&swapped, &event, command)
        .unwrap();
    assert_eq!(
        code[1],
        (
            "customerName".to_owned(),
            "event.product.clone()".to_owned()
        )
    );
    assert_eq!(
        code[2],
        (
            "product".to_owned(),
            "event.customerName.clone()".to_owned()
        )
    );
}

#[test]
fn a_mapping_names_only_fields_the_command_has() {
    let mapping = parse_mapping("{ requestId: id, extra: id }").unwrap();
    assert_eq!(
        Emitter::default().mapping(&mapping, &event, command),
        Err(EmitError::UnknownTarget("extra".into()))
    );
}

#[test]
fn an_optional_source_into_a_required_field_converts_instead_of_cloning() {
    let optional =
        |name: &str| (name == "note").then(|| Binding::new("event.note", FeelType::String, true));
    let mapping = parse_mapping("{ requestId: note }").unwrap();
    let code = Emitter::new("rt")
        .mapping(&mapping, &optional, command)
        .unwrap();
    assert_eq!(
        code[0].1,
        "rt::as_text(&rt::val(&event.note)).unwrap_or_default()"
    );
}
