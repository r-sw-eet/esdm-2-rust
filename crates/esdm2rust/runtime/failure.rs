//! M5 `failure`: the one failure rule every subscription follows on both stores (1002 sections 1
//! and 2). A transient failure is retried until it passes and never counts; any other one counts,
//! durably, and the third halts the subscription on the event with its cursor before it.

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures::FutureExt;

use crate::error::ApiError;
use crate::registry::{Registry, Slot};

/// Real failures of one event (or one read) before the subscription halts.
pub const DETERMINISTIC_ATTEMPTS: usize = 3;
pub const INITIAL_DELAY: Duration = Duration::from_millis(500);
pub const MAX_DELAY: Duration = Duration::from_secs(30);

/// Why a step did not finish; a transient one (a lost race, an unreachable store) is retried without limit.
#[derive(Debug, Clone)]
pub struct Failure {
    pub transient: bool,
    /// A store refused the app's own settings (D4): never transient, and exit 78 at boot.
    pub misconfigured: bool,
    /// A capability of an external system with no declared call: logged, never counted.
    pub not_wired: bool,
    pub message: String,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl Failure {
    pub fn transient(message: impl Into<String>) -> Self {
        Self { transient: true, misconfigured: false, not_wired: false, message: message.into() }
    }

    pub fn fatal(message: impl Into<String>) -> Self {
        Self { transient: false, misconfigured: false, not_wired: false, message: message.into() }
    }

    /// A panic is a bug in the step, so it counts like any other failure that is not transient.
    /// Reading it never panics again: a payload without text is UNREADABLE_ERROR (R6-6).
    pub fn panicked(panic: Box<dyn Any + Send>) -> Self {
        let text = panic.downcast_ref::<&str>().map(|s| (*s).to_owned()).or_else(|| panic.downcast_ref::<String>().cloned());
        discard(panic);
        Self::fatal(text.map_or_else(|| UNREADABLE_ERROR.to_owned(), |text| format!("panicked: {text}")))
    }
}

/// The text of a failure whose own value cannot be read.
pub const UNREADABLE_ERROR: &str = "unreadable error";

/// Drops a panic payload whose drop may panic in turn; a payload that does is leaked, not rethrown.
pub fn discard(payload: Box<dyn Any + Send>) {
    if let Err(again) = std::panic::catch_unwind(AssertUnwindSafe(move || drop(payload))) {
        std::mem::forget(again);
    }
}

/// The read store's own answers: a lost connection or a server going down or not yet up.
const MONGO_RETRY_LABELS: [&str; 5] = ["RetryableWriteError", "TransientTransactionError", "NetworkError", "ResetPool", "PoolRequstedRetry"];
const MONGO_TRANSIENT_CODES: [i32; 11] = [6, 7, 89, 91, 189, 9001, 10107, 11600, 11602, 13435, 13436];
/// Unauthorized and AuthenticationFailed, and an index of the same name or keys with another definition
/// (IndexAlreadyExists, IndexOptionsConflict, IndexKeySpecsConflict): settings no retry fixes.
const MONGO_MISCONFIGURED_CODES: [i32; 5] = [13, 18, 68, 85, 86];

/// The server's error code of a command or write the read store refused.
fn mongo_code(error: &mongodb::error::Error) -> Option<i32> {
    use mongodb::error::{ErrorKind, WriteFailure};
    match error.kind.as_ref() {
        ErrorKind::Command(command) => Some(command.code),
        ErrorKind::Write(WriteFailure::WriteError(write)) => Some(write.code),
        ErrorKind::Write(WriteFailure::WriteConcernError(concern)) => Some(concern.code),
        _ => None,
    }
}

impl From<mongodb::error::Error> for Failure {
    fn from(error: mongodb::error::Error) -> Self {
        use mongodb::error::ErrorKind;
        let code = mongo_code(&error);
        let misconfigured = matches!(error.kind.as_ref(), ErrorKind::Authentication { .. }) || code.is_some_and(|c| MONGO_MISCONFIGURED_CODES.contains(&c));
        let unreachable = matches!(
            error.kind.as_ref(),
            ErrorKind::Io(_) | ErrorKind::ConnectionPoolCleared { .. } | ErrorKind::ServerSelection { .. }
        ) || code.is_some_and(|c| MONGO_TRANSIENT_CODES.contains(&c))
            || MONGO_RETRY_LABELS.iter().any(|l| error.contains_label(l));
        Self { transient: unreachable && !misconfigured, misconfigured, not_wired: false, message: crate::error::chain(&error) }
    }
}

impl From<ApiError> for Failure {
    fn from(error: ApiError) -> Self {
        Self { transient: error.is_transient(), misconfigured: error.is_misconfigured(), not_wired: false, message: error.halt_text() }
    }
}

/// M5 `classify`: any error the app meets, as the rule sees it. Store errors are classified by the
/// store (M1 `classify`) and the error envelope (M4) before they get here.
pub fn classify(error: impl Into<Failure>) -> Failure {
    error.into()
}

/// The retry delay: doubling from `first`, never above `max`.
#[derive(Debug, Clone, Copy)]
pub struct Pace {
    pub first: Duration,
    pub max: Duration,
}

impl Pace {
    pub const DEFAULT: Self = Self { first: INITIAL_DELAY, max: MAX_DELAY };

    pub fn delay(&self, attempt: usize) -> Duration {
        let factor = 1u32 << attempt.saturating_sub(1).min(16);
        self.first.saturating_mul(factor).min(self.max)
    }
}

/// M5 `delay` with the family's pace: `min(30 s, 500 ms * 2^(attempt-1))`.
pub fn delay(attempt: usize) -> Duration {
    Pace::DEFAULT.delay(attempt)
}

/// A step that passed; `troubled` when the event failed before, here or before a restart, so its
/// status and counts are still to be cleared.
#[derive(Debug, PartialEq, Eq)]
pub struct Passed<T> {
    pub value: T,
    pub troubled: bool,
}

/// One step of an event under the rule; `None` once the subscription halted on it. The last step of
/// an event `settle`s it: a count stored by an earlier run goes, even when this run passed at once.
pub async fn value_or_halt<T, Fut>(registry: &Registry, id: &str, pace: Pace, slot: &Slot, settle: bool, troubled: bool, mut step: impl FnMut() -> Fut) -> Option<Passed<T>>
where
    Fut: Future<Output = Result<T, Failure>>,
{
    let stored = registry.failures_of(id, slot) > 0;
    for tries in 1.. {
        // The step starts inside the guard, so a panic while it is built is caught as well.
        let failure = match AssertUnwindSafe(async { step().await }).catch_unwind().await {
            Ok(Ok(value)) => {
                let troubled = troubled || tries > 1 || stored;
                if settle && troubled {
                    registry.passed(id, slot).await;
                }
                return Some(Passed { value, troubled });
            }
            Ok(Err(failure)) => failure,
            Err(panic) => Failure::panicked(panic),
        };
        if !registry.failed(id, slot, &failure).await {
            return None;
        }
        let delay = pace.delay(tries);
        tracing::warn!(subscription = id, event = %slot.id, r#type = %slot.ty, transient = failure.transient, error = %failure.message, ?delay, "retrying");
        tokio::time::sleep(delay).await;
    }
    unreachable!("the tries never run out")
}

/// M5 `handle_or_halt`: the last step of an event; `true` once it passed, `false` once the
/// subscription halted on it. `troubled` carries over an earlier step's failures.
pub async fn handle_or_halt<Fut>(registry: &Registry, id: &str, pace: Pace, slot: &Slot, troubled: bool, step: impl FnMut() -> Fut) -> bool
where
    Fut: Future<Output = Result<(), Failure>>,
{
    value_or_halt(registry, id, pace, slot, true, troubled, step).await.is_some()
}

/// M5 `read_or_halt` (D3): a failed read of the feed after the cursor, under the same rule. A
/// transient one waits out the backoff; any other one counts as an attempt at the cursor. False
/// once the subscription halted on the read.
pub async fn read_or_halt(registry: &Registry, id: &str, pace: Pace, slot: &Slot, failure: &Failure, tries: usize) -> bool {
    if !registry.failed(id, slot, failure).await {
        return false;
    }
    let delay = pace.delay(tries);
    tracing::warn!(subscription = id, after = %slot.id, transient = failure.transient, error = %failure.message, ?delay, "feed read failed, reconnecting");
    tokio::time::sleep(delay).await;
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A panic payload whose drop panics again.
    struct Bomb;

    impl Drop for Bomb {
        fn drop(&mut self) {
            panic!("the payload blew up");
        }
    }

    #[test]
    fn a_panic_whose_payload_cannot_be_read_is_an_unreadable_error_and_reading_it_never_panics() {
        let text = |payload: Box<dyn Any + Send>| std::panic::catch_unwind(AssertUnwindSafe(|| Failure::panicked(payload))).map(|f| (f.message, f.transient));
        assert_eq!(text(Box::new("index out of bounds")).ok(), Some(("panicked: index out of bounds".to_owned(), false)));
        assert_eq!(text(Box::new(String::from("no such field"))).ok(), Some(("panicked: no such field".to_owned(), false)));
        assert_eq!(text(Box::new(42_u8)).ok(), Some((UNREADABLE_ERROR.to_owned(), false)));
        assert_eq!(text(Box::new(Bomb)).ok(), Some((UNREADABLE_ERROR.to_owned(), false)), "reading the payload panicked");
    }

    #[tokio::test]
    async fn an_earlier_step_that_passes_keeps_the_count_of_its_event() {
        // A crash loop: the event failed twice before the restart; its lane key passes, then it fails once more.
        let registry = Registry::memory();
        registry.register("s").await;
        let slot = crate::registry::Slot::event("5", "t");
        for _ in 0..2 {
            registry.failed("s", &slot, &Failure::fatal("boom")).await;
        }
        let restarted = registry.restarted();
        restarted.register("s").await;
        let fast = Pace { first: Duration::from_millis(1), max: Duration::from_millis(1) };
        assert_eq!(value_or_halt(&restarted, "s", fast, &slot, false, false, || async { Ok::<_, Failure>(1) }).await, Some(Passed { value: 1, troubled: true }));
        assert!(!handle_or_halt(&restarted, "s", fast, &slot, true, || async { Err(Failure::fatal("boom")) }).await, "the third failure halts");
        assert!(restarted.is_halted("s"));
    }

    #[tokio::test]
    async fn a_first_try_pass_after_a_restart_clears_the_count_stored_before_it() {
        let registry = Registry::memory();
        registry.register("s").await;
        let slot = crate::registry::Slot::event("5", "t");
        for _ in 0..2 {
            registry.failed("s", &slot, &Failure::fatal("boom")).await;
        }
        let restarted = registry.restarted();
        restarted.register("s").await;
        let fast = Pace { first: Duration::from_millis(1), max: Duration::from_millis(1) };
        assert!(handle_or_halt(&restarted, "s", fast, &slot, false, || async { Ok(()) }).await);
        let again = registry.restarted();
        again.register("s").await;
        assert!(again.failed("s", &slot, &Failure::fatal("boom")).await, "the count stored before the restart outlived the pass");
    }

    #[test]
    fn the_backoff_doubles_and_stops_at_30_seconds() {
        // A fixed 1 s retry, the old projection loop, would give 1 s at every step.
        let delays: Vec<u64> = (1..=9).map(|a| delay(a).as_millis() as u64).collect();
        assert_eq!(delays, [500, 1000, 2000, 4000, 8000, 16000, 30000, 30000, 30000]);
        assert_eq!(delay(usize::MAX), MAX_DELAY);
    }

    #[test]
    fn a_lost_race_is_transient_but_a_domain_refusal_is_not() {
        assert!(classify(ApiError::concurrency_conflict("check-out")).transient);
        assert!(classify(ApiError::conflict("x", &[("errorCode", "CONCURRENT_WRITE")])).transient);
        // Treating every 409 alike would retry a refusal forever or drop a lost race.
        assert!(!classify(ApiError::conflict("not allowed", &[("errorCode", "ILLEGAL_TRANSITION")])).transient);
    }

    // An index of the same name or keys with another definition needs an operator: exit 78 at boot, never a crash loop.
    #[tokio::test]
    async fn a_conflicting_read_store_index_is_a_configuration_error_on_the_real_store() {
        let Ok(url) = std::env::var("STORE_TEST_MONGODB_URL") else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("failure_test_{}", uuid::Uuid::new_v4().simple()));
        let rows = db.collection::<mongodb::bson::Document>("rows");
        let index = |keys: mongodb::bson::Document, name: &str, unique: bool| {
            mongodb::IndexModel::builder().keys(keys).options(mongodb::options::IndexOptions::builder().name(name.to_owned()).unique(unique).build()).build()
        };
        rows.create_index(index(mongodb::bson::doc! { "email": 1 }, "by_email", false)).await.unwrap();
        let options = rows.create_index(index(mongodb::bson::doc! { "email": 1 }, "by_email", true)).await.unwrap_err();
        let keys = rows.create_index(index(mongodb::bson::doc! { "name": 1 }, "by_email", false)).await.unwrap_err();
        let name = rows.create_index(index(mongodb::bson::doc! { "email": 1 }, "email_again", false)).await.unwrap_err();
        // MongoDB 7 answers 86 for the same name with other keys or options, 85 for the same keys under another name.
        assert_eq!([&options, &keys, &name].map(mongo_code), [Some(86), Some(86), Some(85)]);
        // It never answers 68 to a createIndex any more; an older server's IndexAlreadyExists stays a setting.
        let exists: mongodb::error::CommandError =
            mongodb::bson::from_document(mongodb::bson::doc! { "code": 68, "codeName": "IndexAlreadyExists", "errmsg": "Index with name: by_a already exists" }).unwrap();
        let exists = mongodb::error::Error::from(mongodb::error::ErrorKind::Command(exists));
        for refused in [options, keys, name, exists] {
            let failure = Failure::from(refused);
            assert!(failure.misconfigured && !failure.transient, "{}", failure.message);
        }
        db.drop().await.unwrap();
    }
}
