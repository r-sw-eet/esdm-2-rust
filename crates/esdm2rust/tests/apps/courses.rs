use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use futures::FutureExt;
use futures::future::join_all;
use serde_json::{Value, json};

use crate::failure::pauses;
use crate::kit::{Act, App, Proxy, eventually, fresh, on_postgres, recorded};
use crate::kit_store::event_store_url;
use crate::school::{BOOKED, OPENED, POLICY, RAISED, WRITTEN, no_notice, running, short, working};
use crate::store::hook::before_append;

// blueprint-test: R9-1.several-events-are-one-write
#[tokio::test]
async fn several_events_are_one_write() {
    let app = App::ready().await;
    let id = app.course(json!({})).await;
    let writes = Arc::new(AtomicUsize::new(0));
    let counted = writes.clone();
    before_append(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        async {}.boxed()
    });
    assert_eq!(app.told("close-course", json!({ "id": id, "minimum": 99 })).await, "409 INVARIANT_VIOLATION the-minimum-fits-the-seats");
    assert_eq!((app.types().await, writes.load(Ordering::SeqCst)), (vec!["course-opened".to_owned()], 0));
    assert_eq!(app.told("close-course", json!({ "id": id, "minimum": 3 })).await, "200");
    let stored: Vec<_> = app.events().await.into_iter().skip(1).map(|e| (e.ty, e.data)).collect();
    let want = [("courses.course.minimum-changed", json!({ "id": id, "minimum": 3 })), ("courses.course.course-closed", json!({ "id": id, "status": "closed" }))];
    assert_eq!(stored, want.map(|(ty, data)| (ty.to_owned(), data)));
    assert_eq!(writes.load(Ordering::SeqCst), 1);
}

// blueprint-test: R9-2.broken-invariant-stores-nothing
#[tokio::test]
async fn broken_invariant_stores_nothing() {
    let app = App::ready().await;
    let refused = |answer: crate::kit::Answer, command: &str, invariant: &str| {
        let body = answer.json();
        assert_eq!((answer.status, &body["message"]), (409, &json!(format!("{command} breaks {invariant}"))), "{body}");
        assert_eq!(body["details"], json!({ "errorCode": "INVARIANT_VIOLATION", "command": command, "invariant": invariant }));
    };
    refused(app.open(json!({ "seats": 0, "minimum": 0 })).await, "open-course", "a-course-has-seats");
    refused(app.open(json!({ "seats": 0, "minimum": 5 })).await, "open-course", "a-course-has-seats");
    let id = app.course(json!({})).await;
    refused(app.post("/enrolment/change-minimum", &json!({ "id": id, "minimum": 6 })).await, "change-minimum", "the-minimum-fits-the-seats");
    assert_eq!(app.told("change-minimum", json!({ "id": id, "minimum": 5 })).await, "200");
    assert_eq!(app.types().await, ["course-opened", "minimum-changed"]);
}

// blueprint-test: R9-2.lost-race-judges-again
#[tokio::test]
async fn lost_race_judges_again() {
    let app = App::ready().await;
    let id = app.course(json!({})).await;
    let (store, course, first) = (app.state.store.clone(), id.clone(), Arc::new(AtomicBool::new(true)));
    before_append(move |_| {
        let (store, course, first) = (store.clone(), course.clone(), first.swap(false, Ordering::SeqCst));
        async move {
            if first {
                let smaller = json!({ "id": course, "title": "Yoga", "seats": 2, "minimum": 0, "status": "open" });
                crate::kit::store_fact(&store, &format!("/course/{course}"), crate::kit::fact(OPENED, smaller), Vec::new()).await.expect("a rival");
            }
        }
        .boxed()
    });
    assert_eq!(app.told("change-minimum", json!({ "id": id, "minimum": 4 })).await, "409 INVARIANT_VIOLATION the-minimum-fits-the-seats");
    assert_eq!(app.types().await, ["course-opened", "course-opened"]);
}

// blueprint-test: R9-2.stored-events-are-not-judged
#[tokio::test]
async fn stored_events_are_not_judged() {
    let app = working().await;
    app.put(OPENED, "/course/old", json!({ "id": "old", "title": "Old", "seats": 1, "minimum": 9, "status": "open" })).await;
    app.settled("courses_1").await;
    assert_eq!(app.state_of("courses_1").await, running());
    assert_eq!(app.rows("/enrolment/list-courses").await[0]["minimum"], 9);
    assert_eq!(app.told("change-details", json!({ "id": "old", "details": {} })).await, "409 INVARIANT_VIOLATION the-minimum-fits-the-seats");
    assert_eq!(app.told("change-minimum", json!({ "id": "old", "minimum": 1 })).await, "200");
}

// blueprint-test: R9-3.every-event-sends-every-command
#[tokio::test]
async fn every_event_sends_every_command() {
    let app = working().await;
    let course = app.course(json!({})).await;
    assert_eq!(app.book(&course, "s1", 10).await.status, 200);
    assert_eq!(app.told("book-guest", json!({ "course": course, "student": "s2", "price": 20 })).await, "200");
    eventually("seven events", || async { app.events().await.len() == 7 }).await;
    app.settled(POLICY).await;
    let all = app.events().await;
    for (student, price) in [("s1", 10), ("s2", 20)] {
        let booked = all.iter().find(|e| e.ty.ends_with("-booked") && e.data["student"] == student).expect("a booking");
        let sent: Vec<_> = all.iter().filter(|e| !e.causation.is_null() && e.data["student"] == student).map(|e| (e.ty.as_str(), e.causation.clone(), e.data["price"].clone())).collect();
        assert_eq!(sent, [(RAISED, json!(format!("{POLICY}:{}:0", booked.id)), json!(price)), (WRITTEN, json!(format!("{POLICY}:{}:1", booked.id)), Value::Null)]);
    }
}

// blueprint-test: R9-3.retry-sends-only-what-is-missing
#[tokio::test]
async fn retry_sends_only_what_is_missing() {
    pauses::record();
    let app = working().await;
    let course = app.course(json!({})).await;
    no_notice(2);
    assert_eq!(app.book(&course, "s1", 10).await.status, 200);
    eventually("four events", || async { app.events().await.len() == 4 }).await;
    app.settled(POLICY).await;
    assert_eq!(app.types().await[2..], ["invoice-raised", "notice-written"]);
    eventually("the policy runs", || async { app.state_of(POLICY).await == running() }).await;
}

// blueprint-test: R9-18.field-nothing-gives-has-its-default
#[tokio::test]
async fn field_nothing_gives_has_its_default() {
    let app = working().await;
    let course = app.course(json!({})).await;
    assert_eq!(app.book(&course, "s1", 10).await.status, 200);
    app.settled(POLICY).await;
    let texts: Vec<_> = app.of(WRITTEN).await.into_iter().map(|e| e.data["text"].clone()).collect();
    assert_eq!(texts, [json!("Your seat is paid for.")]);
}

// blueprint-test: R9-4.false-constraint-ends-the-reaction
#[tokio::test]
async fn false_constraint_ends_the_reaction() {
    let log = recorded();
    let app = working().await;
    let course = app.course(json!({})).await;
    assert_eq!(app.book(&course, "s1", 0).await.status, 200);
    app.settled(POLICY).await;
    assert_eq!(app.book(&course, "s2", 1).await.status, 200);
    eventually("five events", || async { app.events().await.len() == 5 }).await;
    app.settled(POLICY).await;
    assert_eq!(app.state_of(POLICY).await, running());
    assert_eq!(app.of(RAISED).await.iter().map(|e| e.data["student"].clone()).collect::<Vec<_>>(), [json!("s2")]);
    let lines: Vec<_> = log.lines().into_iter().filter(|l| l.contains("only-paid-seats")).collect();
    let free = &app.of(BOOKED).await[0].id;
    assert!(lines.len() == 1 && lines[0].contains(" INFO ") && lines[0].contains(free.as_str()), "{lines:?}");
}

// blueprint-test: R9-5.bound-command-writes-its-own-stream
#[tokio::test]
async fn bound_command_writes_its_own_stream() {
    let app = App::ready().await;
    let course = app.course(json!({})).await;
    let booked = app.book(&course, "s1", 10).await;
    let body = booked.json();
    assert_eq!((booked.status, body.as_object().expect("a body").keys().map(String::as_str).collect::<Vec<_>>()), (200, vec!["id"]), "{body}");
    let id = body["id"].as_str().expect("an id");
    let event = app.of(BOOKED).await.remove(0);
    assert_eq!(event.subject, format!("/enrolment/{id}"));
    assert_eq!(event.data, json!({ "booking": id, "course": course, "student": "s1", "price": 10, "channel": "web" }));
    let unknown = app.book("nobody", "s1", 10).await;
    assert_eq!((unknown.status, &unknown.json()["message"]), (409, &json!("book-seat breaks the-course-exists of booking")));
    assert_eq!(unknown.json()["details"], json!({ "errorCode": "INVARIANT_VIOLATION", "command": "book-seat", "boundary": "booking", "invariant": "the-course-exists" }));
    let twice = json!({ "errorCode": "INVARIANT_VIOLATION", "command": "book-seat", "boundary": "one-seat-per-student", "invariant": "one-seat-at-a-time" });
    assert_eq!(app.book(&course, "s1", 10).await.json()["details"], twice);
    assert_eq!(app.events().await.len(), 2);
}

// blueprint-test: R9-5.last-seat-goes-to-one-of-eight
#[tokio::test(flavor = "multi_thread")]
async fn last_seat_goes_to_one_of_eight() {
    let app = App::ready().await;
    let course = app.course(json!({ "seats": 1 })).await;
    // No booking is stored before all eight have read the free seat.
    let (all, begun) = (Arc::new(tokio::sync::Barrier::new(8)), AtomicUsize::new(0));
    before_append(move |_| {
        let (all, waits) = (all.clone(), begun.fetch_add(1, Ordering::SeqCst) < 8);
        async move {
            if waits {
                all.wait().await;
            }
        }
        .boxed()
    });
    let answers = join_all((0..8).map(|i| {
        let data = json!({ "course": course, "student": format!("s{i}"), "price": 0 });
        let path = if i % 2 == 0 { "/enrolment/book-seat" } else { "/enrolment/book-guest" };
        let app = &app;
        async move { app.post(path, &data).await }
    }))
    .await;
    assert_eq!(answers.iter().filter(|a| a.status == 200).count(), 1);
    for answer in answers.iter().filter(|a| a.status != 200) {
        assert!(answer.status == 409 && ["INVARIANT_VIOLATION", "CONCURRENT_WRITE"].contains(&answer.code().as_str()), "{}", answer.text);
    }
    assert_eq!(app.events().await.len(), 2);
}

// blueprint-test: R9-6.each-free-standing-event-inserts-its-row
#[tokio::test]
async fn each_free_standing_event_inserts_its_row() {
    let app = working().await;
    let course = app.course(json!({})).await;
    let guest = app.post("/enrolment/book-guest", &json!({ "course": course, "student": "s1" })).await.json()["id"].clone();
    let seat = app.book(&course, "s2", 10).await.json()["id"].clone();
    app.settled("bookings_1").await;
    let mut rows: Vec<_> = app.rows("/enrolment/list-bookings").await.iter().map(|r| (r["student"].to_string(), r["booking"].clone())).collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(rows, [("\"s1\"".to_owned(), guest), ("\"s2\"".to_owned(), seat)]);
}

fn open_values() -> [Value; 7] {
    [
        json!({}),
        json!({ "a": { "b": { "c": [1, [2, [3]], { "d": null }] } }, "e": [], "f": "" }),
        json!({ "whole": [0, -5, 2_147_483_648_i64, 9_007_199_254_740_991_i64], "decimal": [1.5, 0.1, 1e-7, 12345.678901] }),
        json!({ "a.b": 1, "c": { "d.e": { "f": 2 } }, ".": 3, "": { "": [{ "": 4 }], "g": { "": 6 } }, "x$y": 5 }),
        json!({ "_id": 1, "_position": 5, "revision": "x", "snake_case": 1, "camelCase": 2, "n": { "_id": 2 } }),
        json!({ "text": "$title", "list": ["$$ROOT"], "date": "2020-01-01T00:00:00Z", "ü\n": "😀" }),
        json!({ "10": "a", "2": "b", "constructor": 1, "toString": 2, "length": 3 }),
    ]
}

// blueprint-test: R9-12.open-value-travels-unchanged
#[tokio::test]
async fn open_value_travels_unchanged() {
    let app = working().await;
    for details in open_values() {
        let inserted = app.course(json!({ "details": details })).await;
        let updated = app.course(json!({ "details": { "old": { "left": 1 } } })).await;
        assert_eq!(app.told("change-details", json!({ "id": updated, "details": details })).await, "200", "{details}");
        app.settled("courses_1").await;
        let rows = app.rows("/enrolment/list-courses?pageSize=200").await;
        for id in [&inserted, &updated] {
            assert_eq!(rows.iter().find(|r| r["id"] == *id).expect("a row")["details"], details);
        }
        let events = app.events().await;
        let stored: Vec<_> = events.iter().rev().filter(|e| e.data["details"]["old"].is_null()).take(2).map(|e| &e.data["details"]).collect();
        assert_eq!(stored, [&details, &details]);
    }
}

// blueprint-test: R9-12.open-value-that-cannot-be-kept-is-refused
#[tokio::test]
async fn open_value_that_cannot_be_kept_is_refused() {
    let app = App::ready().await;
    let id = app.course(json!({})).await;
    for details in [r#"{"$set":{"a":1}}"#, r#"{"a":[{"$ref":"x"}]}"#, r#"{"a":{"__proto__":{"b":1}}}"#, r#"{"_bsontype":"ObjectId"}"#, r#"{"n":9007199254740993}"#, r#"{"n":[1e300]}"#] {
        for (command, rest) in [("open-course", r#""title":"T","seats":5,"minimum":1"#.to_owned()), ("change-details", format!(r#""id":"{id}""#))] {
            let refused = app.post_text(&format!("/enrolment/{command}"), &format!(r#"{{{rest},"details":{details}}}"#), &[]).await;
            assert_eq!(refused.refusal(), (400, "INVALID_INPUT".to_owned()), "{command} {details}");
            let issues = refused.json()["details"]["issues"].clone();
            assert_eq!((issues.as_array().map(Vec::len), &issues[0]["path"]), (Some(1), &json!(["data", "details"])), "{issues}");
        }
    }
    assert_eq!(app.events().await.len(), 1);
}

// blueprint-test: R9-12.stored-open-value-is-not-refused
#[tokio::test]
async fn stored_open_value_is_not_refused() {
    let app = working().await;
    app.put(OPENED, "/course/old", json!({ "id": "old", "title": "Old", "seats": 5, "minimum": 1, "status": "open", "details": { "$kind": "x" } })).await;
    app.settled("courses_1").await;
    assert_eq!(app.state_of("courses_1").await, running());
    let rows = app.rows("/enrolment/list-courses").await;
    assert_eq!((rows.len(), &rows[0]["details"]), (1, &json!({ "$kind": "x" })));
    assert_eq!(app.told("change-minimum", json!({ "id": "old", "minimum": 2 })).await, "200");
}

// blueprint-test: R9-13.half-a-character-is-refused
#[tokio::test]
async fn half_a_character_is_refused() {
    let app = App::ready().await;
    for body in [r#"{"title":"\ud800","seats":5}"#, r#"{"title":"T","seats":5,"details":{"a":["\udc00x"]}}"#, r#"{"title":"T","seats":5,"details":{"\ud800":1}}"#] {
        assert_eq!(app.post_text("/enrolment/open-course", body, &[]).await.refusal(), (400, "INVALID_INPUT".to_owned()), "{body}");
    }
    assert_eq!(app.post_text("/enrolment/open-course", r#"{"title":"😀","seats":5}"#, &[]).await.status, 200);
    assert_eq!(app.events().await.iter().map(|e| e.data["title"].clone()).collect::<Vec<_>>(), [json!("😀")]);
}

// blueprint-test: R9-15.event-default-stands-in
#[tokio::test]
async fn event_default_stands_in() {
    let app = App::ready().await;
    let course = app.course(json!({})).await;
    for data in [json!({ "course": course, "student": "s1" }), json!({ "course": course, "student": "s2", "price": 7 })] {
        assert_eq!(app.told("book-guest", data).await, "200");
    }
    let prices: Vec<_> = app.of("courses.enrolment.guest-booked").await.into_iter().map(|e| e.data["price"].clone()).collect();
    assert_eq!(prices, [json!(0), json!(7)]);
}

// blueprint-test: R10-2.allowed-command-repairs-a-boundary
#[tokio::test]
async fn allowed_command_repairs_a_boundary() {
    let app = App::ready().await;
    let course = app.course(json!({ "seats": 1 })).await;
    for student in ["s1", "s2", "s3"] {
        app.put(BOOKED, &format!("/enrolment/{student}"), json!({ "booking": student, "course": course, "student": student, "price": 1, "channel": "web" })).await;
    }
    let release = |student: &'static str| app.told("release-seat", json!({ "course": course, "student": student }));
    assert_eq!(release("s1").await, "200");
    assert_eq!(short(&app.book(&course, "s4", 1).await), "409 INVARIANT_VIOLATION no-more-students-than-seats");
    assert_eq!(release("s9").await, "409 INVARIANT_VIOLATION only-a-booked-seat-is-released");
    assert_eq!((release("s2").await, release("s3").await), ("200".to_owned(), "200".to_owned()));
}

// blueprint-test: R10-11.twenty-bookings-on-twenty-seats
#[tokio::test(flavor = "multi_thread")]
async fn twenty_bookings_on_twenty_seats() {
    let app = App::ready().await;
    let course = app.course(json!({ "seats": 20 })).await;
    let students: Vec<String> = (0..20).map(|i| format!("s{i}")).collect();
    let answers = join_all(students.iter().map(|student| app.book(&course, student, 1))).await;
    assert_eq!(answers.iter().map(short).collect::<BTreeSet<_>>(), BTreeSet::from(["200".to_owned()]));
    assert_eq!(app.of(BOOKED).await.len(), 20);
    assert_eq!(short(&app.book(&course, "late", 1).await), "409 INVARIANT_VIOLATION no-more-students-than-seats");
}

// blueprint-test: R10-12.one-read-for-all-boundaries
#[tokio::test]
async fn one_read_for_all_boundaries() {
    let (mut settings, container) = fresh().await;
    let (proxy, url) = Proxy::before(event_store_url(&mut settings)).await;
    *event_store_url(&mut settings) = url;
    let app = App::on(settings, container).await;
    app.place().await;
    let course = app.course(json!({})).await;
    assert_eq!(app.book(&course, "s1", 1).await.status, 200);
    let asked = Arc::new(AtomicUsize::new(0));
    let counted = asked.clone();
    // A call of PostgreSQL binds a statement the connection knows by name.
    let call: &[u8] = if on_postgres() { b"\0sqlx_s_" } else { b" /api/" };
    proxy.rule(move |from_the_app, bytes| {
        if from_the_app {
            counted.fetch_add(bytes.windows(call.len()).filter(|w| *w == call).count(), Ordering::SeqCst);
        }
        Act::Pass
    });
    assert_eq!(app.book(&course, "s2", 1).await.status, 200);
    assert_eq!(asked.load(Ordering::SeqCst), 3, "the head, the events of the boundaries and the append");
}
