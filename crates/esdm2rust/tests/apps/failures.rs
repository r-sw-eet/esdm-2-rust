use mongodb::IndexModel;
use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use crate::error::{ApiError, DomainError};
use crate::failure::{DETERMINISTIC_ATTEMPTS, Failure, FailureKind, UNREADABLE_ERROR};
use crate::kit::{App, check, fact, load, on_postgres, server_error, store_fact, text, value};
use crate::kit_store::store_failure;
use crate::registry::SubscriptionState;

/// An error of no driver, with another one behind it.
#[derive(Debug)]
pub struct Wrapped {
    pub message: &'static str,
    pub cause: Option<Box<dyn std::error::Error + Send + Sync>>,
}

impl std::fmt::Display for Wrapped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message)
    }
}

impl std::error::Error for Wrapped {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause.as_deref().map(|cause| cause as _)
    }
}

fn wrapped(links: usize, root: Box<dyn std::error::Error + Send + Sync>) -> Box<dyn std::error::Error + Send + Sync> {
    (0..links).fold(root, |cause, _| Box::new(Wrapped { message: "around", cause: Some(cause) }))
}

fn app_error(code: &str) -> ApiError {
    match code {
        "ILLEGAL_TRANSITION" => DomainError::illegal_transition("probe", None).into(),
        "GUARD_VIOLATION" => DomainError::guard_violation("probe", "x > 1").into(),
        "INVARIANT_VIOLATION" => ApiError::invariant_violation("probe", Some("stock"), "x > 1"),
        "SUBJECT_NOT_PRISTINE" => ApiError::subject_not_pristine("/row/1"),
        "INVALID_ID" => ApiError::invalid_id(),
        "INVALID_INPUT" => ApiError::invalid_input("probe"),
        "SCHEMA_MISMATCH" => ApiError::schema_mismatch("probe"),
        "CONCURRENCY_CONFLICT" => ApiError::concurrency_conflict("probe"),
        "CONCURRENT_WRITE" => ApiError::concurrent_write("probe", "stock", 16),
        other => panic!("the runner does not know {other}"),
    }
}

fn told(failure: &Failure) -> &'static str {
    match failure.kind {
        FailureKind::Transient => "transient",
        _ if failure.misconfigured => "misconfigured",
        FailureKind::Refusal => "final",
        FailureKind::Fatal => "counted",
    }
}

/// What the app makes of one failure in neutral words; nothing when this target cannot meet it.
async fn classified(input: &Value, app: &App) -> Option<Failure> {
    match text(input, "source") {
        "mongodb" => {
            let labels: Vec<String> = serde_json::from_value(input["labels"].clone()).expect("labels");
            let error = server_error(&app.settings, input["code"].as_i64().expect("a code") as i32, &labels).await;
            Some(Failure::of(&error))
        }
        // The driver waits for a connection without end, so the app's own deadline ends the read.
        "pool" if input["store"] == "mongodb" => Some(Failure::from(crate::app::no_answer())),
        "app" => Some(app_error(text(input, "errorCode")).into()),
        "handler" => {
            let message: &'static str = text(input, "message").to_owned().leak();
            Some(Failure::of(&Wrapped { message, cause: None }))
        }
        "wrapped" => {
            let links = input["links"].as_u64().expect("links") as usize;
            let root: Box<dyn std::error::Error + Send + Sync> = match input["root"]["source"].as_str() {
                Some("transport") => Box::new(std::io::Error::from(std::io::ErrorKind::ConnectionRefused)),
                _ => crate::kit_store::server_error(text(&input["root"], "sqlstate"))?,
            };
            Some(Failure::of(&*wrapped(links, root)))
        }
        _ => store_failure(input).await,
    }
}

// blueprint-test: V.classify
#[tokio::test]
async fn v_classify() {
    let suite = load("classify", &["source", "sqlstate", "store", "code", "labels", "status", "body", "failure", "errorCode", "message", "links", "root"], &[]);
    let app = App::starting().await;
    let mut seen = std::collections::HashMap::new();
    for case in &suite.cases {
        if let Some(failure) = classified(&case.input, &app).await {
            seen.insert(case.id.clone(), failure);
        }
    }
    let of_other_store = suite.cases.iter().filter(|c| !seen.contains_key(&c.id)).all(|c| {
        let root = if c.input["source"] == "wrapped" { &c.input["root"] } else { &c.input };
        root["source"] == if on_postgres() { "eventsourcingdb" } else { "postgresql" } || root["store"] == "postgresql"
    });
    assert!(of_other_store, "a case of this target was not asked");
    check("classify", suite.cases.iter().filter(|c| seen.contains_key(&c.id)), |case| value(told(&seen[&case.id])));
}

// blueprint-test: R3-4.live-index-conflict-is-misconfigured
#[tokio::test]
async fn live_index_conflict_is_misconfigured() {
    let app = App::starting().await;
    let rows = app.state.db.collection::<Document>("probe");
    let index = |keys: Document, name: &str| IndexModel::builder().keys(keys).options(mongodb::options::IndexOptions::builder().name(name.to_owned()).build()).build();
    rows.create_index(index(doc! { "a": 1 }, "by_a")).await.expect("an index");
    for (keys, name, code) in [(doc! { "b": 1 }, "by_a", 86), (doc! { "a": 1 }, "a_again", 85)] {
        let error = rows.create_index(index(keys, name)).await.expect_err("a conflict");
        let mongodb::error::ErrorKind::Command(refused) = error.kind.as_ref() else { panic!("{error}") };
        assert_eq!(refused.code, code);
        assert_eq!(told(&Failure::from(error)), "misconfigured");
    }
}

// blueprint-test: R3-4.index-conflict-code-68-is-misconfigured
#[tokio::test]
async fn index_conflict_code_68_is_misconfigured() {
    let app = App::starting().await;
    assert_eq!(told(&Failure::from(server_error(&app.settings, 68, &[]).await)), "misconfigured");
}

// blueprint-test: R6-6.cause-chain-is-read-32-links-deep
#[test]
fn cause_chain_is_read_32_links_deep() {
    for (at, kind) in [(32, "transient"), (33, "counted")] {
        let behind = wrapped(40 - at, Box::new(Wrapped { message: "the end", cause: None }));
        let refused: Box<dyn std::error::Error + Send + Sync> = Box::new(std::io::Error::new(std::io::ErrorKind::ConnectionRefused, behind));
        assert_eq!(told(&Failure::of(&*wrapped(at - 1, refused))), kind, "at link {at}");
    }
}

/// A cause that panics when it is read.
#[derive(Debug)]
struct Unreadable;

impl std::fmt::Display for Unreadable {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        panic!("not to be read")
    }
}

impl std::error::Error for Unreadable {}

// blueprint-test: R6-7.unreadable-cause-is-fatal
#[test]
fn unreadable_cause_is_fatal() {
    let refused = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, Wrapped { message: "refused", cause: Some(Box::new(Unreadable)) });
    let failure = Failure::of(&Wrapped { message: "send failed", cause: Some(Box::new(refused)) });
    assert_eq!((told(&failure), failure.message.as_str()), ("counted", UNREADABLE_ERROR));
    assert_eq!(UNREADABLE_ERROR, "unreadable error");
}

// blueprint-test: S1-failure.kinds-and-states-are-the-family-names
#[test]
fn kinds_and_states_are_the_family_names() {
    let kinds = [FailureKind::Transient, FailureKind::Refusal, FailureKind::Fatal].map(|kind| format!("{kind:?}").to_lowercase());
    assert_eq!(kinds, ["transient", "refusal", "fatal"]);
    let states = [SubscriptionState::Running, SubscriptionState::Retrying, SubscriptionState::Halted].map(|state| serde_json::to_value(state).expect("a state"));
    assert_eq!(states, [json!("running"), json!("retrying"), json!("halted")]);
    assert_eq!(DETERMINISTIC_ATTEMPTS, 3);
}

// blueprint-test: P1002-5.appends-carry-their-precondition
#[tokio::test]
async fn appends_carry_their_precondition() {
    use crate::store::{AppendError, unchanged_since};
    let app = App::starting().await;
    let store = &app.state.store;
    let put = async |subject: &str, guards| store_fact(store, subject, fact("test.row.a", json!({})), guards).await;
    put("/row/1", Vec::new()).await.expect("stored");
    let loaded = store.load::<crate::kit::Fact>("/row/1").await.expect("loaded");
    put("/row/1", Vec::new()).await.expect("stored");
    let stale = || unchanged_since("/row/1", loaded.token.as_deref());
    for guards in [vec![stale()], vec![unchanged_since("/row/1", None)], vec![unchanged_since("/row/2", None), stale()]] {
        let (subject, at) = if guards.len() == 2 { ("/row/2", "/preconditions/1") } else { ("/row/1", "/preconditions/0") };
        match put(subject, guards).await {
            Err(AppendError::PreconditionFailed(named)) => assert!(named.contains(if on_postgres() { "/row/1" } else { at }), "{named}"),
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(app.events().await.len(), 2);
}
