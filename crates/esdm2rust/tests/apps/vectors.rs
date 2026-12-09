use serde_json::{Value, json};

use crate::kit::{check, load, on_postgres, text, value};

fn pure(name: &str, input: &[&str], expect: &[&str], answer: impl Fn(&Value) -> Value) {
    let suite = load(name, input, expect);
    check(name, &suite.cases, |c| value(answer(&c.input)));
}

fn size(value: &Value) -> usize {
    usize::try_from(value.as_u64().expect("a count")).expect("a count")
}

// blueprint-test: V.causation-id
#[test]
fn v_causation_id() {
    pure("causation-id", &["reactor", "eventId", "index"], &[], |i| crate::reaction::causation_id(text(i, "reactor"), text(i, "eventId"), size(&i["index"])).into());
}

// blueprint-test: V.minted-id-v5
#[test]
fn v_minted_id_v5() {
    pure("minted-id-v5", &["causation"], &[], |i| crate::reaction::minted_id(i["causation"].as_str()).into());
}

// blueprint-test: V.outbox-id
#[test]
fn v_outbox_id() {
    pure("outbox-id", &["manager", "instance", "trigger", "index"], &[], |i| {
        crate::process_core::outbox_id(text(i, "manager"), text(i, "instance"), text(i, "trigger"), size(&i["index"])).into()
    });
}

// blueprint-test: V.timer-due
#[test]
fn v_timer_due() {
    pure("timer-due", &["from", "value", "unit"], &[], |i| {
        let from = crate::process_core::at(&i["from"]).expect("a time");
        crate::process_core::iso(crate::process_core::after(from, i["value"].as_i64().expect("a number"), text(i, "unit"))).into()
    });
}

// blueprint-test: V.words
#[test]
fn v_words() {
    pure("words", &["text"], &[], |i| crate::text_runtime::words(text(i, "text")).into());
}

// blueprint-test: V.sort-copy
#[test]
fn v_sort_copy() {
    pure("sort-copy", &["text"], &[], |i| crate::text_runtime::sort_copy(text(i, "text")).into());
}

// blueprint-test: V.stem
#[test]
fn v_stem() {
    pure("stem", &["word"], &[], |i| crate::text_runtime::stem(text(i, "word")).into());
}

// blueprint-test: V.osa-distance
#[test]
fn v_osa_distance() {
    pure("osa-distance", &["a", "b", "max"], &[], |i| {
        let max = size(&i["max"]);
        let distance = crate::text_runtime::osa_distance(text(i, "a"), text(i, "b"), max);
        if distance > max { Value::Null } else { distance.into() }
    });
}

// blueprint-test: V.distance-m
#[test]
fn v_distance_m() {
    pure("distance-m", &["lat1", "lng1", "lat2", "lng2"], &["tolerance"], |i| {
        let at = |lat: &str, lng: &str| (i[lat].as_f64().expect("a number"), i[lng].as_f64().expect("a number"));
        crate::search_runtime::distance_m(at("lat1", "lng1"), at("lat2", "lng2")).into()
    });
}

// blueprint-test: V.delay
#[test]
fn v_delay() {
    pure("delay", &["n"], &[], |i| u64::try_from(crate::failure::delay(size(&i["n"])).as_millis()).expect("millis").into());
}

// blueprint-test: V.safe-id
#[test]
fn v_safe_id() {
    let suite = load("safe-id", &["id"], &["error"]);
    check("safe-id", &suite.cases, |c| match crate::write::assert_safe_id(&c.input["id"]) {
        Ok(_) => json!({ "value": true }),
        Err(error) => json!({ "error": error.to_http().1["details"]["errorCode"] }),
    });
}

// blueprint-test: V.signature
#[test]
fn v_signature() {
    pure("signature", &["kind", "secret", "body", "header"], &[], |i| {
        // SAFETY: this test is the only thread of its process that reads or writes the environment.
        unsafe { std::env::set_var("VECTOR_SECRET", text(i, "secret")) };
        crate::external_runtime::signature_ok(text(i, "kind"), "VECTOR_SECRET", i["header"].as_str(), text(i, "body").as_bytes()).into()
    });
}

// blueprint-test: V.error-envelope
#[tokio::test]
async fn v_error_envelope() {
    use crate::error::{ApiError, DomainError};
    use axum::response::IntoResponse;
    let suite = load("error-envelope", &["errorCode", "command", "state", "guard", "boundary", "invariant", "subject", "message", "cause", "limit"], &[]);
    let leak = |text: &str| -> &'static str { Box::leak(text.to_owned().into_boxed_str()) };
    let build = |i: &Value| -> ApiError {
        let command = i["command"].as_str().map(leak).unwrap_or_default();
        match i["errorCode"].as_str() {
            Some("ILLEGAL_TRANSITION") => DomainError::illegal_transition(command, i["state"].as_str()).into(),
            Some("GUARD_VIOLATION") => DomainError::guard_violation(command, text(i, "guard")).into(),
            Some("INVARIANT_VIOLATION") => ApiError::invariant_violation(command, i["boundary"].as_str(), text(i, "invariant")),
            Some("SUBJECT_NOT_PRISTINE") => ApiError::subject_not_pristine(text(i, "subject")),
            Some("CONCURRENCY_CONFLICT") => ApiError::concurrency_conflict(command),
            Some("CONCURRENT_WRITE") => ApiError::concurrent_write(command, text(i, "boundary"), crate::write::BOUNDARY_ATTEMPTS),
            Some("INVALID_ID") if !i["limit"].is_null() => ApiError::long_id(),
            Some("INVALID_ID") => ApiError::invalid_id(),
            Some("BODY_TOO_LARGE") if !i["limit"].is_null() => ApiError::body_too_large(),
            Some("BODY_TOO_LARGE") => ApiError::event_too_large("bad request"),
            Some("NOT_FOUND") => ApiError::not_found("There is nothing at this path", &[("errorCode", "NOT_FOUND")]),
            Some("UNAUTHORIZED") => ApiError::unauthorized(),
            Some(other) => panic!("no builder for {other}"),
            None => {
                let error = ApiError::internal(text(i, "message"));
                i["cause"].as_str().map_or_else(|| error, |cause| ApiError::internal(text(i, "message")).caused_by(&std::io::Error::other(cause)))
            }
        }
    };
    check("error-envelope", &suite.cases, |c| {
        let (status, body) = build(&c.input).to_http();
        json!({ "value": { "status": status.as_u16(), "body": body } })
    });
    for case in &suite.cases {
        let response = build(&case.input).into_response();
        let status = response.status().as_u16();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.expect("a body");
        let body: Value = serde_json::from_slice(&bytes).expect("JSON");
        assert_eq!(json!({ "status": status, "body": body }), case.expect["value"], "{}", case.id);
    }
}

// blueprint-test: V.check-payload
#[test]
fn v_check_payload() {
    let suite = load("check-payload", &["payload"], &["error", "path"]);
    let schema: Value = serde_json::from_str(crate::payload_case::SCHEMA).expect("a schema");
    check("check-payload", &suite.cases, |c| match crate::values::shape(&c.input["payload"], &schema).first() {
        None => value("accepted"),
        Some(issue) => json!({ "error": "SCHEMA_MISMATCH", "path": issue.path }),
    });
}

// blueprint-test: V.open-value
#[test]
fn v_open_value() {
    let suite = load("open-value", &["value"], &["error"]);
    for (kind, schema) in [("an object", json!({ "type": "object" })), ("no type", json!({}))] {
        let wanted = suite.cases.iter().filter(|c| kind == "no type" || c.input["value"].is_object());
        check("open-value", wanted, |c| {
            let mut data = json!({ "field": c.input["value"] });
            let found = crate::values::judge_command(&mut data, &json!({ "type": "object", "properties": { "field": schema } }), None);
            match found.as_slice() {
                [] => value(if crate::kit::same(&data["field"], &c.input["value"]) { "kept" } else { "changed" }),
                [one] if one.path == [json!("data"), json!("field")] => json!({ "error": "INVALID_INPUT" }),
                more => json!({ "error": format!("{:?}", more.iter().map(|i| &i.path).collect::<Vec<_>>()) }),
            }
        });
    }
}

// blueprint-test: V.door-value
#[test]
fn v_door_value() {
    let suite = load("door-value", &["schema", "value"], &["error", "path"]);
    check("door-value", &suite.cases, |c| {
        let mut data = json!({ "field": c.input["value"] });
        match crate::values::judge_command(&mut data, &json!({ "type": "object", "properties": { "field": c.input["schema"] } }), None).first() {
            None => value(data["field"].clone()),
            Some(issue) => json!({ "error": "INVALID_INPUT", "path": issue.path[2..] }),
        }
    });
}

// blueprint-test: V.window
#[test]
fn v_window() {
    pure("window", &["start", "steps"], &[], |i| {
        let mut window = crate::subscription::Window::new(i["start"].as_i64(), None);
        let steps = i["steps"].as_array().expect("steps").iter().map(|step| {
            match step["admit"].as_i64() {
                Some(position) => window.admit(position, None, 0),
                None => window.done(step["done"].as_i64().expect("a position")),
            }
            window.savable()
        });
        json!(steps.collect::<Vec<_>>())
    });
}

// blueprint-test: V.arming-id
#[test]
fn v_arming_id() {
    pure("arming-id", &["manager", "instance", "timer", "trigger"], &[], |i| {
        let part = |name: &str| i[name].as_str().expect("a text");
        json!(crate::process::arming_id(part("manager"), part("instance"), part("timer"), part("trigger")))
    });
}
