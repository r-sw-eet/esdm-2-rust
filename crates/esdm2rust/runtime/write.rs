//! M2 `write` (1001): command handling on top of either event store. A create binds its append to
//! an empty subject, a mutate to the version it read and re-decides after a lost race; a reaction
//! replayed after a crash finds its causation on the subject and writes nothing.

use crate::error::{ApiError, DomainError};
use crate::store::{AppendError, DomainEvent, Store, unchanged_since};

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

/// Appends a create's events to a subject without events. A reaction replayed after a crash finds
/// its own events there: it answers like its first run and writes nothing.
#[allow(dead_code, reason = "a model without create commands creates nothing")]
pub async fn create<E: DomainEvent>(
    store: &Store,
    subject: &str,
    events: &[E],
    correlation_id: &str,
    causation: Option<&str>,
) -> Result<(), ApiError> {
    match store.append(subject, events, vec![unchanged_since(subject, None)], correlation_id, causation).await {
        Ok(()) => Ok(()),
        Err(AppendError::PreconditionFailed) => match replayed::<E>(store, subject, causation).await? {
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
            Err(AppendError::PreconditionFailed) => {}
            Err(error) => return Err(error.into_api(|| ApiError::concurrency_conflict(name))),
        }
    }
    Err(ApiError::concurrency_conflict(name))
}

/// Moves a value between two model types that share a JSON shape but not a Rust type.
#[allow(dead_code, reason = "only models whose field types differ between command, event and state use it")]
pub fn convert<T: serde::Serialize, U: serde::de::DeserializeOwned + Default>(value: &T) -> U {
    serde_json::to_value(value).ok().and_then(|v| serde_json::from_value(v).ok()).unwrap_or_default()
}

/// M2 `assert_safe_id`: a caller-assigned id is one subject segment of the alphabet both stores
/// take (EventSourcingDB refuses `.`, `~` and every other sign): ASCII letters, digits, `_`, `-`.
#[allow(dead_code, reason = "a model whose creates all mint their id checks none")]
pub fn assert_safe_id(id: &str) -> Result<(), ApiError> {
    let safe = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '-');
    if id.is_empty() || !id.chars().all(safe) {
        return Err(ApiError::invalid_id());
    }
    Ok(())
}

/// Against the live store, only when its test variable names one; otherwise each test passes empty.
#[cfg(test)]
mod reactions {
    use serde::{Deserialize, Serialize};

    use super::{DomainEvent, create, minted_id, mutate};
    use crate::store::test_store;

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(tag = "type", content = "payload")]
    enum Counted {
        #[serde(rename = "io.esdm.test.counted.opened")]
        Opened { by: i64 },
        #[serde(rename = "io.esdm.test.counted.raised")]
        Raised { by: i64 },
    }

    impl DomainEvent for Counted {}

    fn raise(_: &[Counted]) -> Result<Vec<Counted>, crate::error::DomainError> {
        Ok(vec![Counted::Raised { by: 1 }])
    }

    fn fresh(name: &str) -> String {
        format!("{name}:{}:0", uuid::Uuid::new_v4())
    }

    #[test]
    fn a_reaction_mints_the_same_id_on_every_replay_and_a_request_a_new_one_each_time() {
        // A random id per run made a replayed create a second aggregate.
        assert_eq!(minted_id(Some("policy_stock_first_copy_1:41:0")), minted_id(Some("policy_stock_first_copy_1:41:0")));
        assert_ne!(minted_id(Some("policy_stock_first_copy_1:41:0")), minted_id(Some("policy_stock_first_copy_1:42:0")));
        assert_ne!(minted_id(Some("policy_stock_first_copy_1:41:0")), minted_id(Some("policy_open_loan_1:41:0")));
        assert_ne!(minted_id(None), minted_id(None));
        assert!(uuid::Uuid::parse_str(&minted_id(Some("loan-watch:l-1:7:0"))).is_ok());
        // The family mints in the URL namespace, so every generator names a reaction's subject alike.
        assert_eq!(minted_id(Some("x")), uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, b"x").to_string());
    }

    #[test]
    fn a_create_nothing_caused_mints_a_uuid_v7_and_a_later_one_sorts_later() {
        let ids: Vec<String> = (0..200).map(|_| minted_id(None)).collect();
        for id in &ids {
            let parsed = uuid::Uuid::parse_str(id).expect("a UUID");
            assert_eq!((parsed.get_version_num(), parsed.get_variant(), parsed.hyphenated().to_string()), (7, uuid::Variant::RFC4122, id.clone()));
        }
        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]), "a later minted id sorts after an earlier one: {ids:?}");
        assert_eq!(uuid::Uuid::parse_str(&minted_id(Some("x"))).unwrap().get_version_num(), 5);
    }

    #[tokio::test]
    async fn a_replayed_reaction_mutates_its_subject_once() {
        let Some(store) = test_store().await else { return };
        let subject = format!("/counted/{}", uuid::Uuid::new_v4());
        create(&store, &subject, &[Counted::Opened { by: 0 }], "c", None).await.unwrap();
        let causation = fresh("policy.raise");
        // The crash window: the command is stored, the cursor is not, so the restart sends it again.
        for _ in 0..3 {
            mutate(&store, &subject, "raise", "c", Some(&causation), raise).await.unwrap();
        }
        assert_eq!(store.load::<Counted>(&subject).await.unwrap().events.len(), 2, "the replay wrote again");
        // Another event's reaction writes, and so does every request from outside.
        mutate(&store, &subject, "raise", "c", Some(&fresh("policy.raise")), raise).await.unwrap();
        mutate(&store, &subject, "raise", "c", None, raise).await.unwrap();
        mutate(&store, &subject, "raise", "c", None, raise).await.unwrap();
        assert_eq!(store.load::<Counted>(&subject).await.unwrap().events.len(), 5);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_reaction_sent_twice_at_once_still_writes_once() {
        let Some(store) = test_store().await else { return };
        let subject = format!("/counted/{}", uuid::Uuid::new_v4());
        create(&store, &subject, &[Counted::Opened { by: 0 }], "c", None).await.unwrap();
        let causation = fresh("loan-watch:l-1");
        // A check outside the append's own condition would let two senders both pass it.
        let sends = (0..6).map(|_| {
            let (store, subject, causation) = (store.clone(), subject.clone(), causation.clone());
            tokio::spawn(async move { mutate(&store, &subject, "raise", "c", Some(&causation), raise).await })
        });
        for sent in futures::future::join_all(sends).await {
            sent.unwrap().expect("the loser of the race finds the winner's event and is done");
        }
        assert_eq!(store.load::<Counted>(&subject).await.unwrap().events.len(), 2);
    }

    #[tokio::test]
    async fn a_replayed_reaction_creates_its_subject_once_and_a_taken_id_stays_a_refusal() {
        let Some(store) = test_store().await else { return };
        let causation = fresh("policy.open");
        let subject = format!("/counted/{}", minted_id(Some(&causation)));
        for _ in 0..2 {
            create(&store, &subject, &[Counted::Opened { by: 1 }], "c", Some(&causation)).await.expect("the replay answers like the first run");
        }
        let loaded = store.load::<Counted>(&subject).await.unwrap();
        assert_eq!((loaded.events.len(), loaded.caused_by(Some(&causation))), (1, true));
        // Only its own replay is done: another cause, or a request, on the subject meets a taken identity.
        for other in [Some(fresh("policy.open")), None] {
            let refused = create(&store, &subject, &[Counted::Opened { by: 2 }], "c", other.as_deref()).await.unwrap_err();
            assert_eq!(refused.to_http().1["details"]["errorCode"], "SUBJECT_NOT_PRISTINE", "{refused:?}");
        }
        assert_eq!(store.load::<Counted>(&subject).await.unwrap().events.len(), 1);
    }
}

#[cfg(test)]
mod safe_ids {
    use super::assert_safe_id;

    #[test]
    fn a_caller_assigned_id_holds_only_letters_digits_underscore_and_hyphen() {
        for safe in ["a", "A-9_z", "_", "-", "550e8400-e29b-41d4-a716-446655440000"] {
            assert!(assert_safe_id(safe).is_ok(), "{safe:?} was refused");
        }
        for unsafe_id in ["", ".", "..", "a.b", "a~b", "a:b", "a@b", "a+b", "a=b", "a'b", "a/b", "a b", "ü", "a?b", "a%2Fb", "a\u{0}"] {
            let (status, body) = assert_safe_id(unsafe_id).expect_err(unsafe_id).to_http();
            assert_eq!(status.as_u16(), 400, "{unsafe_id:?}");
            assert_eq!(
                (&body["error"], &body["message"], &body["details"]["errorCode"]),
                (&serde_json::json!("INVALID_INPUT"), &serde_json::json!("The id may only hold letters, digits and . _ ~ -"), &serde_json::json!("INVALID_ID")),
                "{unsafe_id:?}"
            );
        }
    }
}
