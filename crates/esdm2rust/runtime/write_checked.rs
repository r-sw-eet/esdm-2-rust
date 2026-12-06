
/// M2 `mutate_checked`: a mutate whose events a consistency boundary consults (0007): decide,
/// check every instance the new events touch, append under all their conditions, and start again
/// after a lost race; after `ATTEMPTS` lost races the answer is `CONCURRENT_WRITE`.
pub async fn mutate_checked<E: DomainEvent>(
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
        let Some(token) = loaded.token.as_deref() else {
            return Err(DomainError::illegal_transition(name, None).into());
        };
        if loaded.caused_by(causation) {
            return Ok(());
        }
        let events = decide(&loaded.events)?;
        let new: Vec<(String, serde_json::Value)> = events.iter().map(DomainEvent::to_wire).collect();
        let mut conditions = vec![unchanged_since(subject, Some(token))];
        conditions.extend(crate::boundaries::check(store, name, &new).await?);
        match store.append(subject, &events, conditions, correlation_id, causation).await {
            Ok(()) => return Ok(()),
            Err(AppendError::PreconditionFailed) if attempt < ATTEMPTS => {}
            Err(AppendError::PreconditionFailed) => return Err(ApiError::concurrent_write(name, crate::boundaries::boundary_of(&new))),
            Err(error) => return Err(error.into_api(|| ApiError::concurrency_conflict(name))),
        }
    }
    unreachable!("the last attempt answers")
}

/// A create under the boundaries its events touch: like `mutate_checked`, on an empty subject. A
/// lost precondition on a subject that now exists is this reaction's own replay or a taken id.
pub async fn create_checked<E: DomainEvent>(
    store: &Store,
    subject: &str,
    name: &'static str,
    events: &[E],
    correlation_id: &str,
    causation: Option<&str>,
) -> Result<(), ApiError> {
    // A reaction replayed after a crash finds its own create: done, before any boundary is asked.
    if replayed::<E>(store, subject, causation).await? {
        return Ok(());
    }
    for attempt in 1..=ATTEMPTS {
        if attempt > 1 {
            backoff(attempt - 1).await;
        }
        let new: Vec<(String, serde_json::Value)> = events.iter().map(DomainEvent::to_wire).collect();
        let mut conditions = vec![unchanged_since(subject, None)];
        conditions.extend(crate::boundaries::check(store, name, &new).await?);
        match store.append(subject, events, conditions, correlation_id, causation).await {
            Ok(()) => return Ok(()),
            Err(AppendError::PreconditionFailed) if store.exists(subject).await? => {
                return match replayed::<E>(store, subject, causation).await? {
                    true => Ok(()),
                    false => Err(ApiError::subject_not_pristine(subject)),
                };
            }
            Err(AppendError::PreconditionFailed) if attempt < ATTEMPTS => {}
            Err(AppendError::PreconditionFailed) => return Err(ApiError::concurrent_write(name, crate::boundaries::boundary_of(&new))),
            Err(error) => return Err(error.into_api(|| ApiError::subject_not_pristine(subject))),
        }
    }
    unreachable!("the last attempt answers")
}
