//! M5 `failure`: the one failure rule every subscription follows on both stores (1002 sections 1
//! and 2). A transient failure is retried until it passes and never counts; any other one counts,
//! durably, and the third halts the subscription on the event with its cursor before it.

use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use futures::FutureExt;

use crate::error::ApiError;
use crate::registry::{Ended, Halt, Registry, Slot};

/// Real failures of one event (or one read) before the subscription halts.
pub const DETERMINISTIC_ATTEMPTS: usize = 3;
pub const INITIAL_DELAY: Duration = Duration::from_millis(500);
pub const MAX_DELAY: Duration = Duration::from_secs(30);

/// What a failure means for the event or the command it happened on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureKind {
    /// A lost race or an unreachable store: retried without limit, never counted.
    Transient,
    /// The domain refused the command: its answer, so the reaction is done.
    Refusal,
    /// Anything else: counted, and the third one halts.
    Fatal,
}

/// Why a step did not finish.
#[derive(Debug, Clone)]
pub struct Failure {
    pub kind: FailureKind,
    /// A store refused the app's own settings (D4): never transient, and exit 78 at boot.
    pub misconfigured: bool,
    pub message: String,
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Failure {}

impl Failure {
    pub fn transient(message: impl Into<String>) -> Self {
        Self { kind: FailureKind::Transient, misconfigured: false, message: message.into() }
    }

    pub fn fatal(message: impl Into<String>) -> Self {
        Self { kind: FailureKind::Fatal, misconfigured: false, message: message.into() }
    }

    /// A failure of a store: an outage is transient, anything else counts.
    pub fn of_store(outage: bool, misconfigured: bool, message: String) -> Self {
        Self { misconfigured, ..if outage && !misconfigured { Self::transient(message) } else { Self::fatal(message) } }
    }

    pub fn is_transient(&self) -> bool {
        self.kind == FailureKind::Transient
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
        Self::of_store(unreachable, misconfigured, crate::error::chain(&error))
    }
}

impl From<ApiError> for Failure {
    fn from(error: ApiError) -> Self {
        let kind = if error.is_transient() {
            FailureKind::Transient
        } else if error.is_refusal() {
            FailureKind::Refusal
        } else {
            FailureKind::Fatal
        };
        Self { kind, misconfigured: error.is_misconfigured(), message: error.halt_text() }
    }
}

/// M5 `classify`: any error the app meets, as the rule sees it. Store errors are classified by the
/// store (M1 `classify`) and the error envelope (M4) before they get here.
pub fn classify(error: impl Into<Failure>) -> Failure {
    error.into()
}

impl From<tokio::task::JoinError> for Failure {
    /// The app has no shutdown that cancels a handler, so a stray cancel is retried, never counted.
    fn from(error: tokio::task::JoinError) -> Self {
        if error.is_panic() { Self::panicked(error.into_panic()) } else { Self::transient(format!("the step did not finish: {error}")) }
    }
}

impl Failure {
    /// Any error by its chain of causes, the error itself first: the first link a store or a transport knows decides.
    #[allow(dead_code, reason = "only errors that wrap another one are read this way")]
    pub fn of(error: &(dyn std::error::Error + 'static)) -> Self {
        let read = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let links = std::iter::successors(Some(error), |e| e.source()).take(crate::error::MAX_CAUSES);
            let known = links.into_iter().find_map(|link| {
                link.downcast_ref::<mongodb::error::Error>().map(|e| Self::from(e.clone())).or_else(|| crate::store::known(link)).or_else(|| broken_line(link))
            });
            let message = crate::error::chain(error);
            if message == UNREADABLE_ERROR {
                return Self::fatal(message);
            }
            known.map_or_else(|| Self::fatal(message.clone()), |known| Self { message: message.clone(), ..known })
        }));
        read.unwrap_or_else(|panic| {
            discard(panic);
            Self::fatal(UNREADABLE_ERROR)
        })
    }
}

/// A connection that was refused, broke off or gave no answer in time.
fn broken_line(error: &(dyn std::error::Error + 'static)) -> Option<Failure> {
    use std::io::ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionRefused, ConnectionReset, Interrupted, NotConnected, TimedOut, UnexpectedEof};
    let io = error.downcast_ref::<std::io::Error>()?;
    let broken = matches!(io.kind(), BrokenPipe | ConnectionAborted | ConnectionRefused | ConnectionReset | Interrupted | NotConnected | TimedOut | UnexpectedEof);
    broken.then(|| Failure::transient(io.to_string()))
}

/// M5 `delay`: the pause before attempt `attempt + 1`, 500 ms doubling up to 30 s.
pub fn delay(attempt: usize) -> Duration {
    INITIAL_DELAY.saturating_mul(1 << attempt.saturating_sub(1).min(16)).min(MAX_DELAY)
}

/// Every pause of the rule.
pub async fn pause(wait: Duration) {
    tokio::time::sleep(paced(wait)).await;
}

/// The pause as it is; a test records it and makes it short.
pub fn paced(wait: Duration) -> Duration {
    #[cfg(test)]
    if let Some(short) = pauses::recorded(wait) {
        return short;
    }
    wait
}

#[cfg(test)]
#[allow(dead_code, reason = "only tests of the rule ask for the pauses")]
pub mod pauses {
    use std::sync::Mutex;
    use std::time::Duration;

    static TAKEN: Mutex<Option<(Duration, Vec<Duration>)>> = Mutex::new(None);

    /// From here on every pause is recorded and lasts 1 ms.
    pub fn record() {
        each_lasts(Duration::from_millis(1));
    }

    pub fn each_lasts(time: Duration) {
        *TAKEN.lock().expect("the pauses") = Some((time, Vec::new()));
    }

    pub fn taken() -> Vec<Duration> {
        TAKEN.lock().expect("the pauses").as_ref().map(|(_, taken)| taken.clone()).unwrap_or_default()
    }

    pub fn recorded(wait: Duration) -> Option<Duration> {
        let mut taken = TAKEN.lock().expect("the pauses");
        taken.as_mut().map(|(time, taken)| {
            taken.push(wait);
            *time
        })
    }
}

/// A step that passed; `troubled` when the event failed before, here or before a restart, so its
/// status and counts are still to be cleared.
#[derive(Debug, PartialEq, Eq)]
pub struct Passed<T> {
    pub value: T,
    pub troubled: bool,
}

/// How a step under the rule ended.
#[derive(Debug, PartialEq, Eq)]
pub enum Tried<T> {
    Passed(Passed<T>),
    /// It failed for good, and the stored cursor is past the event already.
    Past,
    /// The subscription halted, or it ended before the next try: the event comes again after the cursor.
    Open,
    /// The subscription has no document any more, so nothing could hold the halt.
    Lost,
}

/// M5 `value_or_halt`: runs a step until it passes, the subscription halts on it or the feed has `ended`. A transient
/// failure neither counts nor forgives. A step that is not the last of its event (the lane key) passes without
/// `settle`: the counts stored by an earlier run stay until the event is handled.
pub async fn value_or_halt<T, Fut>(registry: &Registry, id: &str, slot: &Slot, ended: &Ended, settle: bool, troubled: bool, mut step: impl FnMut() -> Fut) -> Tried<T>
where
    Fut: Future<Output = Result<T, Failure>>,
{
    let mut failures = registry.failures_of(id, slot);
    for tries in 1.. {
        // The step starts inside the guard, so a panic while it is built is caught as well.
        let failure = match AssertUnwindSafe(async { step().await }).catch_unwind().await {
            Ok(Ok(value)) => {
                let troubled = troubled || tries > 1 || failures > 0 || registry.is_troubled(id, slot);
                if settle && troubled {
                    registry.passed(id, slot).await;
                }
                return Tried::Passed(Passed { value, troubled });
            }
            Ok(Err(failure)) => failure,
            Err(panic) => Failure::panicked(panic),
        };
        if !failure.is_transient() {
            failures += 1;
            if failures >= DETERMINISTIC_ATTEMPTS {
                return match registry.halt(id, slot, &failure.message, failures).await {
                    Halt::Stored => Tried::Open,
                    Halt::Past => {
                        registry.passed(id, slot).await;
                        Tried::Past
                    }
                    Halt::Lost => Tried::Lost,
                };
            }
            registry.failed(id, slot, &failure.message, failures).await;
        } else if !ended.is_ended() {
            registry.retrying(id, slot, &failure.message, failures).await;
        }
        if ended.is_ended() {
            return Tried::Open;
        }
        let wait = delay(tries);
        tracing::warn!(subscription = id, event = %slot.id, r#type = %slot.ty, transient = failure.is_transient(), failures, error = %failure.message, ?wait, "retrying");
        tokio::select! {
            () = pause(wait) => {}
            () = ended.ended() => return Tried::Open,
        }
    }
    unreachable!("the tries never run out")
}

/// M5 `read_or_halt`: one read of the feed.
pub async fn read_or_halt<T, Fut>(registry: &Registry, id: &str, after: Option<i64>, ended: &Ended, step: impl FnMut() -> Fut) -> Tried<T>
where
    Fut: Future<Output = Result<T, Failure>>,
{
    value_or_halt(registry, id, &Slot::read(after), ended, true, false, step).await
}

/// M5 `handle_or_halt`: the last step of an event.
pub async fn handle_or_halt<Fut>(registry: &Registry, id: &str, slot: &Slot, ended: &Ended, troubled: bool, step: impl FnMut() -> Fut) -> Tried<()>
where
    Fut: Future<Output = Result<(), Failure>>,
{
    value_or_halt(registry, id, slot, ended, true, troubled, step).await
}
