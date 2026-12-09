use serde_json::{Value, json};

use crate::failure::pauses;
use crate::kit::{App, eventually, recorded};
use crate::school::{POLICY, RAISED, WRITTEN, no_notice, running, short, working};

fn one_room() -> Value {
    json!({ "details": { "rooms": 1 } })
}

// blueprint-test: R9-2.null-does-not-hold
#[tokio::test]
async fn null_does_not_hold() {
    let app = App::ready().await;
    for more in [json!({}), json!({ "details": {} })] {
        assert_eq!(short(&app.open(more).await), "409 INVARIANT_VIOLATION a-course-has-seats");
    }
    assert_eq!(app.open(one_room()).await.status, 200);
}

// blueprint-test: R9-3.refused-command-does-not-stop-the-next
#[tokio::test]
async fn refused_command_does_not_stop_the_next() {
    let log = recorded();
    let app = working().await;
    let course = app.course(one_room()).await;
    assert_eq!(app.book(&course, "s1", 500).await.status, 200);
    app.settled(POLICY).await;
    assert_eq!(app.state_of(POLICY).await, running());
    assert_eq!(app.types().await[2..], ["notice-written"]);
    let warned: Vec<_> = log.lines().into_iter().filter(|l| l.contains(" WARN ") && l.contains("raise-invoice")).collect();
    assert_eq!(warned.len(), 1, "{warned:?}");
}

// blueprint-test: R10-7.refused-command-before-a-failing-one
#[tokio::test]
async fn refused_command_before_a_failing_one() {
    pauses::record();
    let app = working().await;
    let course = app.course(one_room()).await;
    no_notice(2);
    assert_eq!(app.book(&course, "s1", 500).await.status, 200);
    eventually("a notice", || async { app.of(WRITTEN).await.len() == 1 }).await;
    app.settled(POLICY).await;
    eventually("the policy runs", || async { app.state_of(POLICY).await == running() }).await;
    assert_eq!((app.of(RAISED).await.len(), app.of(WRITTEN).await.len()), (0, 1));
}

// blueprint-test: R9-4.null-does-not-hold
#[tokio::test]
async fn constraint_that_gives_null_does_not_hold() {
    let log = recorded();
    let app = working().await;
    let course = app.course(one_room()).await;
    assert_eq!(app.told("book-guest", json!({ "course": course, "student": "s1" })).await, "200");
    app.settled(POLICY).await;
    assert_eq!(app.state_of(POLICY).await, running());
    assert_eq!(app.types().await, ["course-opened", "guest-booked"]);
    assert_eq!(log.lines().iter().filter(|l| l.contains(" INFO ") && l.contains("only-paid-seats")).count(), 1);
}
