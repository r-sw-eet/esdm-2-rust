//! M2 `write` (1001): command handling on top of either event store. A create binds its append to
//! an empty subject, a mutate to the version it read and re-decides after a lost race; a reaction
//! replayed after a crash finds its causation on the subject and writes nothing.

use serde_json::Value;

use crate::error::{ApiError, DomainError};
use crate::store::{AppendError, DomainEvent, Store, unchanged_since};
use crate::values::{Issue, shape, told};

/// Tries of a write that loses its race, re-reading and re-deciding before each new one.
pub const ATTEMPTS: usize = 3;

/// A jittered pause before a re-decision, so racing writers do not collide again in lockstep.
#[allow(dead_code, reason = "a model without mutate commands never re-decides")]
pub async fn backoff(attempt: usize) {
    let jitter = (uuid::Uuid::new_v4().as_u128() % 10) as u64;
    tokio::time::sleep(std::time::Duration::from_millis(attempt as u64 * 5 + jitter)).await;
}

/// M2 `minted_id`: the id a create mints. A reaction's is UUIDv5 of its causation (URL namespace),
/// so a replay names the same subject and finds its own events there instead of a second aggregate.
#[allow(dead_code, reason = "only a create without a caller-assigned identity mints one")]
pub fn minted_id(causation: Option<&str>) -> String {
    match causation {
        Some(causation) => uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, causation.as_bytes()).to_string(),
        None => uuid::Uuid::now_v7().to_string(),
    }
}

/// Whether the reaction `causation` already wrote to `subject`; a request from outside has none.
#[allow(dead_code, reason = "a model without create commands replays none")]
pub async fn replayed<E: DomainEvent>(store: &Store, subject: &str, causation: Option<&str>) -> Result<bool, ApiError> {
    Ok(causation.is_some() && store.load::<E>(subject).await?.caused_by(causation))
}

/// Decides a create and appends its events to a subject without events. A reaction replayed after a crash finds its
/// own events there before anything is judged: it answers like its first run and writes nothing.
#[allow(dead_code, reason = "a model without create commands creates nothing")]
pub async fn create<E: DomainEvent>(
    store: &Store,
    subject: &str,
    correlation_id: &str,
    causation: Option<&str>,
    decide: impl Fn() -> Result<Vec<E>, DomainError>,
) -> Result<(), ApiError> {
    if replayed::<E>(store, subject, causation).await? {
        return Ok(());
    }
    match store.append(subject, &decide()?, vec![unchanged_since(subject, None)], correlation_id, causation).await {
        Ok(()) => Ok(()),
        Err(AppendError::PreconditionFailed(_)) => match replayed::<E>(store, subject, causation).await? {
            true => Ok(()),
            false => Err(ApiError::subject_not_pristine(subject)),
        },
        Err(error) => Err(error.into_api(|| ApiError::subject_not_pristine(subject))),
    }
}

/// Load, decide, append on the version read; a lost race reads and decides again, up to `ATTEMPTS` times.
/// A reaction replayed after a crash finds its causation among the subject's events and writes nothing.
#[allow(dead_code, reason = "a model without mutate commands never re-decides")]
pub async fn mutate<E: DomainEvent>(
    store: &Store,
    subject: &str,
    name: &'static str,
    correlation_id: &str,
    causation: Option<&str>,
    decide: impl Fn(&[E]) -> Result<Vec<E>, DomainError>,
) -> Result<(), ApiError> {
    for attempt in 1..=ATTEMPTS {
        if attempt > 1 {
            backoff(attempt - 1).await;
        }
        let loaded = store.load::<E>(subject).await?;
        // Before deciding: the family answers an unknown subject 409 "undefined", with or without a state machine.
        let Some(token) = loaded.token.as_deref() else {
            return Err(DomainError::illegal_transition(name, None).into());
        };
        if loaded.caused_by(causation) {
            return Ok(());
        }
        let events = decide(&loaded.events)?;
        match store.append(subject, &events, vec![unchanged_since(subject, Some(token))], correlation_id, causation).await {
            Ok(()) => return Ok(()),
            Err(AppendError::PreconditionFailed(_)) => {}
            Err(error) => return Err(error.into_api(|| ApiError::concurrency_conflict(name))),
        }
    }
    Err(ApiError::concurrency_conflict(name))
}

/// Moves a value between two model types that share a JSON shape but not a Rust type.
#[allow(dead_code, reason = "only models whose field types differ between command, event and state use it")]
pub fn convert<T: serde::Serialize, U: serde::de::DeserializeOwned>(value: &T) -> Option<U> {
    serde_json::to_value(value).ok().and_then(|v| serde_json::from_value(v).ok())
}

/// Below what every store takes in a subject and an index.
pub const MAX_ID_LENGTH: usize = 200;

/// The one subject segment both stores take: ASCII letters, digits, `_` and `-`.
fn safe_id(id: &Value) -> Option<&str> {
    id.as_str().filter(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')))
}

/// M2 `assert_safe_id`: the id a caller gives a create, as the JSON value it sent.
#[allow(dead_code, reason = "a model whose creates all mint their id checks none")]
pub fn assert_safe_id(id: &Value) -> Result<&str, ApiError> {
    safe_id(id).ok_or_else(ApiError::invalid_id)
}

/// The id a mutate reads its subject by: an unsafe one is empty, and the empty subject has no events.
#[allow(dead_code, reason = "a model without mutate commands reads none")]
pub fn subject_id(id: Option<&Value>) -> &str {
    id.and_then(safe_id).unwrap_or_default()
}

/// A JSON schema of the model, parsed on its first use.
macro_rules! schema {
    ($text:expr) => {
        std::sync::LazyLock::new(|| serde_json::from_str($text).expect("a schema of the model"))
    };
}
pub(crate) use schema;

/// The places where an event's payload leaves the schema of its type; a type no aggregate here emits has none.
pub fn payload_issues(ty: &str, payload: &Value) -> Vec<Issue> {
    crate::event_schema(ty).map(|schema| shape(payload, schema)).unwrap_or_default()
}

/// M2 `check_payload`: an event its own readers could not decode is never stored.
pub fn check_payload(ty: &str, payload: &Value) -> Result<(), ApiError> {
    match payload_issues(ty, payload) {
        found if found.is_empty() => Ok(()),
        found => Err(ApiError::schema_mismatch(format!("{ty} does not fit its schema: {}", told(&found)))),
    }
}

/// Whether a stored event can be read: one that breaks its schema is a failed attempt, never a row or a command.
pub fn readable(id: &str, ty: &str, payload: &Value) -> Result<(), String> {
    match payload_issues(ty, payload) {
        found if found.is_empty() => Ok(()),
        found => Err(format!("event {id} ({ty}) breaks its schema: {}", told(&found))),
    }
}
