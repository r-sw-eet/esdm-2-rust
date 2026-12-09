use serde_json::{Value, json};

use crate::kit::{App, recorded};
use crate::school::{BOOKED, OPENED, POLICY, RAISED, WRITTEN, first_of, running, short, with, working};

// blueprint-test: R10-1.unset-state-field-is-null
#[tokio::test]
async fn unset_state_field_is_null() {
    let app = App::ready().await;
    let id = app.course(json!({})).await;
    assert_eq!(app.told("change-minimum", json!({ "id": id, "minimum": 2 })).await, "200");
    assert_eq!(app.told("change-minimum", json!({ "id": id, "minimum": 3, "note": "x" })).await, "200");
    assert_eq!(app.told("change-minimum", json!({ "id": id, "minimum": 4 })).await, "409 GUARD_VIOLATION");
}

// blueprint-test: R10-2.allowed-command-repairs-an-aggregate
#[tokio::test]
async fn allowed_command_repairs_an_aggregate() {
    let app = App::ready().await;
    app.put(OPENED, "/course/old", json!({ "id": "old", "title": "Old", "seats": 5, "minimum": 9, "status": "open" })).await;
    let mut told = Vec::new();
    for minimum in [8, 3, 6, 5] {
        told.push(app.told("change-minimum", json!({ "id": "old", "minimum": minimum })).await);
    }
    assert_eq!(told, ["200", "200", "409 INVARIANT_VIOLATION the-minimum-fits-the-seats", "200"]);
}

// blueprint-test: R9-15.event-takes-a-field-of-the-state
#[tokio::test]
async fn event_takes_a_field_of_the_state() {
    let app = App::ready().await;
    let id = app.course(json!({})).await;
    assert_eq!(app.told("close-course", json!({ "id": id, "minimum": 1 })).await, "200");
    let closed = app.of("courses.course.course-closed").await.remove(0);
    assert_eq!(closed.data, json!({ "id": id, "status": "closed", "title": "Yoga" }));
}

// blueprint-test: R10-3.values-are-checked-at-the-door
#[tokio::test]
async fn values_are_checked_at_the_door() {
    let app = working().await;
    for (more, path) in [
        (json!({}), Value::Null),
        (json!({ "price": 6 }), json!(["data", "price"])),
        (json!({ "student": "😀😀😀" }), Value::Null),
        (json!({ "student": "😀😀😀😀" }), json!(["data", "student"])),
        (json!({ "lines": [{ "text": "a" }, { "text": "c" }] }), json!(["data", "lines", 1, "text"])),
    ] {
        let answer = app.post("/office/raise-invoice", &with(json!({ "course": "c", "student": "s", "price": 5 }), more)).await;
        if path.is_null() {
            assert_eq!(answer.status, 200, "{}", answer.text);
            continue;
        }
        assert_eq!(answer.refusal(), (400, "INVALID_INPUT".to_owned()), "{path}");
        let issues = answer.json()["details"]["issues"].clone();
        assert_eq!((issues.as_array().map(Vec::len), &issues[0]["path"]), (Some(1), &path), "{issues}");
    }
    assert_eq!(app.open(json!({ "title": "" })).await.status, 400);
    let course = app.course(json!({})).await;
    assert_eq!(app.book(&course, "student", 10).await.status, 200);
    app.settled(POLICY).await;
    assert_eq!(app.state_of(POLICY).await, running());
    let invoices: Vec<_> = app.of(RAISED).await.into_iter().map(|e| (e.data["student"].clone(), e.data["price"].clone())).collect();
    assert_eq!(invoices, [(json!("s"), json!(5)), (json!("😀😀😀"), json!(5)), (json!("student"), json!(10))]);
}

// blueprint-test: R10-9.stored-open-value-passes-a-policy
#[tokio::test]
async fn stored_open_value_passes_a_policy() {
    let app = working().await;
    let details = json!({ "$kind": "x", "n": 2 });
    app.put(BOOKED, "/enrolment/b1", json!({ "booking": "b1", "course": "c1", "student": "s1", "price": 5, "channel": "web", "details": details })).await;
    app.settled(POLICY).await;
    assert_eq!(app.state_of(POLICY).await, running());
    assert_eq!(app.of(RAISED).await.into_iter().map(|e| e.data["details"].clone()).collect::<Vec<_>>(), [details]);
}

// blueprint-test: R10-10.date-time-is-stored-in-utc
#[tokio::test]
async fn date_time_is_stored_in_utc() {
    let app = App::ready().await;
    let mut told = Vec::new();
    for (starts, breaks) in [("2026-01-01T00:30:00+02:00", json!(["2026-06-01T12:00:00.1239Z"])), ("2026-01-01T00:30:00", json!([])), ("2026-02-30T00:30:00Z", json!([]))] {
        told.push(short(&app.open(json!({ "starts": starts, "breaks": breaks })).await));
    }
    assert_eq!(told, ["200", "400 INVALID_INPUT", "400 INVALID_INPUT"]);
    let stored: Vec<_> = app.events().await.into_iter().map(|e| (e.data["starts"].clone(), e.data["breaks"].clone())).collect();
    assert_eq!(stored, [(json!("2025-12-31T22:30:00.000Z"), json!(["2026-06-01T12:00:00.123Z"]))]);
}

// blueprint-test: R9-16.repeated-create-is-recognised-first
#[tokio::test]
async fn repeated_create_is_recognised_first() {
    let log = recorded();
    let app = App::ready().await;
    let refused = || log.lines().iter().filter(|l| l.contains(" WARN ") && l.contains("raise-invoice")).count();
    let course = app.course(json!({})).await;
    let first = app.book(&course, "s1", 10).await.json()["id"].as_str().expect("an id").to_owned();
    let event = first_of(&app, &format!("/enrolment/{first}")).await;
    for _ in 0..2 {
        crate::policies::on_bill_and_tell(app.state.clone(), event.clone()).await.expect("a reaction");
    }
    assert_eq!(refused(), 0);
    assert_eq!(app.told("release-seat", json!({ "course": course, "student": "s1" })).await, "200");
    let again = app.book(&course, "s1", 10).await.json()["id"].as_str().expect("an id").to_owned();
    crate::policies::on_bill_and_tell(app.state.clone(), first_of(&app, &format!("/enrolment/{again}")).await).await.expect("a reaction");
    assert_eq!((refused(), app.of(RAISED).await.len(), app.of(WRITTEN).await.len()), (1, 1, 2));
}
