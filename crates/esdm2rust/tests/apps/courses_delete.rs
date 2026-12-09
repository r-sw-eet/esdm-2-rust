use serde_json::json;

use crate::kit::App;
use crate::school::{OPENED, working};

// blueprint-test: R9-1.only-the-last-event-deletes
#[tokio::test]
async fn only_the_last_event_deletes() {
    let app = working().await;
    let id = app.course(json!({})).await;
    assert_eq!(app.told("change-minimum", json!({ "id": id, "minimum": 2 })).await, "200");
    app.settled("courses_1").await;
    assert_eq!(app.rows("/enrolment/list-courses").await.iter().map(|r| r["minimum"].clone()).collect::<Vec<_>>(), [json!(2)]);
    assert_eq!(app.told("close-course", json!({ "id": id, "minimum": 3 })).await, "200");
    app.settled("courses_1").await;
    assert!(app.rows("/enrolment/list-courses").await.is_empty());
}

// blueprint-test: R10-2.delete-is-not-judged-by-its-aggregate
#[tokio::test]
async fn delete_is_not_judged_by_its_aggregate() {
    let app = App::ready().await;
    app.put(OPENED, "/course/old", json!({ "id": "old", "title": "Old", "seats": 0, "minimum": 5, "status": "open" })).await;
    assert_eq!(app.told("change-minimum", json!({ "id": "old", "minimum": 0 })).await, "409 INVARIANT_VIOLATION a-course-has-seats");
    assert_eq!(app.told("close-course", json!({ "id": "old", "minimum": 7 })).await, "200");
    assert_eq!(app.events().await.len(), 3);
}

// blueprint-test: R10-2.boundary-judges-a-delete
#[tokio::test]
async fn boundary_judges_a_delete() {
    let app = App::ready().await;
    let id = app.course(json!({})).await;
    assert_eq!(app.book(&id, "s1", 10).await.status, 200);
    assert_eq!(app.told("close-course", json!({ "id": id, "minimum": 1 })).await, "409 INVARIANT_VIOLATION nobody-is-left-behind");
    assert_eq!(app.told("release-seat", json!({ "course": id, "student": "s1" })).await, "200");
    assert_eq!(app.told("close-course", json!({ "id": id, "minimum": 1 })).await, "200");
}
