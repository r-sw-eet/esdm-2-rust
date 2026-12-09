//! The example app `courses` with what its tests send, store and wait for.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::FutureExt;
use serde_json::{Value, json};

use crate::kit::{Answer, App, Stored, eventually, fact, store_fact};
use crate::store::Event;
use crate::store::hook::before_append;

pub const POLICY: &str = "policy_bill_and_tell_1";
pub const OPENED: &str = "courses.course.course-opened";
pub const BOOKED: &str = "courses.enrolment.seat-booked";
pub const RAISED: &str = "courses.invoice.invoice-raised";
pub const WRITTEN: &str = "courses.notice.notice-written";

/// The app with its worker.
pub async fn working() -> App {
    let app = App::ready().await;
    crate::worker(&app.state).await.expect("a worker");
    app
}

/// The fields of `more` in place of those of `data`.
pub fn with(mut data: Value, more: Value) -> Value {
    data.as_object_mut().expect("fields").extend(more.as_object().expect("fields").clone());
    data
}

impl App {
    pub async fn open(&self, more: Value) -> Answer {
        self.post("/enrolment/open-course", &with(json!({ "title": "Yoga", "seats": 5, "minimum": 1 }), more)).await
    }

    /// The id of a new course.
    pub async fn course(&self, more: Value) -> String {
        let opened = self.open(more).await;
        assert_eq!(opened.status, 200, "{}", opened.text);
        opened.json()["id"].as_str().expect("an id").to_owned()
    }

    pub async fn book(&self, course: &str, student: &str, price: i64) -> Answer {
        self.post("/enrolment/book-seat", &json!({ "course": course, "student": student, "price": price })).await
    }

    /// `200`, or the status, the code and the invariant.
    pub async fn told(&self, command: &str, data: Value) -> String {
        short(&self.post(&format!("/enrolment/{command}"), &data).await)
    }

    pub async fn put(&self, ty: &str, subject: &str, data: Value) {
        store_fact(&self.state.store, subject, fact(ty, data), Vec::new()).await.expect("an event");
    }

    /// The stored events of this type.
    pub async fn of(&self, ty: &str) -> Vec<Stored> {
        self.events().await.into_iter().filter(|e| e.ty == ty).collect()
    }

    /// The last part of the type of every stored event.
    pub async fn types(&self) -> Vec<String> {
        self.events().await.iter().map(|e| e.ty.rsplit('.').next().expect("a type").to_owned()).collect()
    }

    /// Waits until the subscription has handled every stored event.
    pub async fn settled(&self, id: &str) {
        let last = self.events().await.last().expect("an event").position();
        eventually(&format!("{id} is at {last}"), || async { crate::cursor::load(&self.state.db, id).await.expect("a cursor") >= Some(last) }).await;
    }

    /// The state and the attempts of a subscription.
    pub async fn state_of(&self, id: &str) -> (String, i64) {
        let shown = self.state.subscriptions.all().await.expect("the status").iter().map(|s| s.entry()).find(|s| s["id"] == id).expect("a subscription");
        (shown["state"].as_str().expect("a state").to_owned(), shown["attempts"].as_i64().expect("a number"))
    }

    pub async fn rows(&self, path: &str) -> Vec<Value> {
        let answer = self.get(path).await;
        assert_eq!(answer.status, 200, "{}", answer.text);
        answer.json()["items"].as_array().expect("items").clone()
    }
}

pub fn short(answer: &Answer) -> String {
    if answer.status == 200 {
        return "200".to_owned();
    }
    let details = answer.json()["details"].clone();
    let parts = [details["errorCode"].as_str(), details["invariant"].as_str()];
    std::iter::once(answer.status.to_string()).chain(parts.into_iter().flatten().map(str::to_owned)).collect::<Vec<_>>().join(" ")
}

pub fn running() -> (String, i64) {
    ("running".to_owned(), 0)
}

pub fn too_large_event() -> Value {
    json!({ "error": "BODY_TOO_LARGE", "message": "An event of this command is larger than the event store accepts", "details": { "errorCode": "BODY_TOO_LARGE" } })
}

/// The stored event of this subject as the feed gives it.
pub async fn first_of(app: &App, subject: &str) -> Event {
    app.state.store.recent(1000).await.expect("the events").into_iter().rev().map(|(event, _)| event).find(|e| e.subject() == subject).expect("an event")
}

/// The first writes of a notice fail, as many as `times`.
pub fn no_notice(times: usize) {
    let left = Arc::new(AtomicUsize::new(times));
    before_append(move |subject| {
        let fails = subject.starts_with("/notice/") && left.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok();
        async move { assert!(!fails, "no notice yet") }.boxed()
    });
}
