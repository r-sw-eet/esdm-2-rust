
/// Tries of a write that touches a boundary, which many writers may share.
pub const BOUNDARY_ATTEMPTS: usize = 16;
/// A write that lost a race after this time is not tried again.
pub const WRITE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(20);
pub const BOUNDARY_PAUSE: std::time::Duration = std::time::Duration::from_millis(25);
pub const MAX_BOUNDARY_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);

/// What a command brings to the boundaries its write touches.
#[derive(Default)]
pub struct Rules {
    /// The instance the command is bound to (0007 section 8), judged whatever its events are.
    pub bound: Option<(&'static str, crate::dcb::Keys)>,
    /// The invariants that do not stop the command while they are broken already.
    pub allowed: &'static [&'static str],
}

/// The lost races of one write.
struct Races {
    command: &'static str,
    begun: std::time::Instant,
    lost: usize,
}

impl Races {
    fn new(command: &'static str) -> Self {
        Self { command, begun: std::time::Instant::now(), lost: 0 }
    }

    /// Waits for the next try, or says that there is none. The pause is a random part of one that doubles.
    async fn lost(&mut self, boundary: Option<&str>) -> Result<(), ApiError> {
        self.lost += 1;
        let Some(boundary) = boundary else {
            if self.lost >= ATTEMPTS {
                return Err(ApiError::concurrency_conflict(self.command));
            }
            backoff(self.lost).await;
            return Ok(());
        };
        if self.lost >= BOUNDARY_ATTEMPTS || self.begun.elapsed() > WRITE_DEADLINE {
            return Err(ApiError::concurrent_write(self.command, boundary, self.lost));
        }
        let most = (BOUNDARY_PAUSE * (1 << (self.lost - 1).min(10))).min(MAX_BOUNDARY_PAUSE);
        let part = (uuid::Uuid::new_v4().as_u128() % 1000) as f64 / 1000.0;
        crate::failure::pause(most.mul_f64(part)).await;
        Ok(())
    }
}

/// M2 `mutate_checked`: a mutate whose events a consistency boundary consults (0007): decide, check every instance
/// the new events touch, append under one condition over all of them, and start again after a lost race.
#[allow(dead_code, reason = "a model whose boundaries judge only creates mutates without them")]
pub async fn mutate_checked<E: DomainEvent>(
    store: &Store,
    subject: &str,
    name: &'static str,
    correlation_id: &str,
    causation: Option<&str>,
    rules: Rules,
    decide: impl Fn(&[E]) -> Result<Vec<E>, DomainError>,
) -> Result<(), ApiError> {
    let mut races = Races::new(name);
    loop {
        let loaded = store.load::<E>(subject).await?;
        let Some(token) = loaded.token.as_deref() else {
            return Err(DomainError::illegal_transition(name, None).into());
        };
        if loaded.caused_by(causation) {
            return Ok(());
        }
        let events = decide(&loaded.events)?;
        let (unchanged, boundary) = crate::dcb::guard(store, name, &events, &rules).await?;
        let conditions = std::iter::once(unchanged_since(subject, Some(token))).chain(unchanged).collect();
        match store.append(subject, &events, conditions, correlation_id, causation).await {
            Ok(()) => return Ok(()),
            Err(AppendError::PreconditionFailed(_)) => races.lost(boundary).await?,
            Err(error) => return Err(error.into_api(|| ApiError::concurrency_conflict(name))),
        }
    }
}

/// A create under the boundaries its events touch: like `mutate_checked`, on an empty subject. A
/// lost precondition on a subject that now exists is this reaction's own replay or a taken id.
#[allow(dead_code, reason = "a model whose boundaries judge only mutates creates without them")]
pub async fn create_checked<E: DomainEvent>(
    store: &Store,
    subject: &str,
    name: &'static str,
    correlation_id: &str,
    causation: Option<&str>,
    rules: Rules,
    decide: impl Fn() -> Result<Vec<E>, DomainError>,
) -> Result<(), ApiError> {
    if replayed::<E>(store, subject, causation).await? {
        return Ok(());
    }
    let mut races = Races::new(name);
    loop {
        let events = decide()?;
        let (unchanged, boundary) = crate::dcb::guard(store, name, &events, &rules).await?;
        let conditions = std::iter::once(unchanged_since(subject, None)).chain(unchanged).collect();
        match store.append(subject, &events, conditions, correlation_id, causation).await {
            Ok(()) => return Ok(()),
            Err(AppendError::PreconditionFailed(_)) if store.exists(subject).await? => {
                return match replayed::<E>(store, subject, causation).await? {
                    true => Ok(()),
                    false => Err(ApiError::subject_not_pristine(subject)),
                };
            }
            Err(AppendError::PreconditionFailed(_)) => races.lost(boundary).await?,
            Err(error) => return Err(error.into_api(|| ApiError::subject_not_pristine(subject))),
        }
    }
}
