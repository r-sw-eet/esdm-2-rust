use esdm_feel::{FieldHint, hints};

#[test]
fn hints_collect_values_and_temporal_fields_per_field() {
    let guards = [
        "status in [\"sent\", \"drafted\"]",
        "validUntil >= today() and status = \"sent\"",
        "cancelledAt < now()",
        "qty between 1 and 10",
        "not (",
        "",
    ];
    let got = hints(&guards);
    let hint = |field: &str| got.iter().find(|h| h.field == field).cloned().unwrap();

    assert_eq!(
        got.iter().map(|h| h.field.as_str()).collect::<Vec<_>>(),
        ["status", "validUntil", "cancelledAt", "qty"]
    );
    assert_eq!(
        hint("status"),
        FieldHint {
            field: "status".into(),
            temporal: None,
            values: vec!["sent".into(), "drafted".into()],
            rules: vec![guards[0].into(), guards[1].into()],
        }
    );
    assert_eq!(hint("validUntil").temporal, Some("date"));
    assert_eq!(hint("cancelledAt").temporal, Some("datetime"));
    assert_eq!(hint("qty").values, ["1", "10"]);
    assert!(hint("qty").temporal.is_none());
}
