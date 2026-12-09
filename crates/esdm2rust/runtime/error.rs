use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};

/// A command refused by a domain rule. Scenario tests assert this type, not which rule refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainError {
    IllegalTransition { command: &'static str, state: String },
    GuardViolation { command: &'static str, guard: String },
    InvariantViolation { command: &'static str, invariant: &'static str },
}

impl DomainError {
    pub fn illegal_transition(command: &'static str, state: Option<&str>) -> Self {
        Self::IllegalTransition { command, state: state.unwrap_or("undefined").to_owned() }
    }

    #[allow(dead_code, reason = "a model without guards refuses none")]
    pub fn guard_violation(command: &'static str, guard: &str) -> Self {
        Self::GuardViolation { command, guard: guard.to_owned() }
    }

    #[allow(dead_code, reason = "a model whose aggregates have no invariants breaks none")]
    pub fn invariant_violation(command: &'static str, invariant: &'static str) -> Self {
        Self::InvariantViolation { command, invariant }
    }
}

/// The family's error body: `{ error, message, details }`.
#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    error: &'static str,
    message: String,
    details: Box<Map<String, Value>>,
    /// The store or the read model was unreachable, so a later try may pass.
    unreachable: bool,
    /// A store refused the app's own settings (D4): never transient, and fatal at boot.
    misconfigured: bool,
    /// The store's own error down to its root, for the halt record; never in the answer body.
    cause: Option<String>,
}

impl ApiError {
    pub fn new(status: StatusCode, error: &'static str, message: impl Into<String>, details: &[(&str, &str)]) -> Self {
        let details = Box::new(details.iter().map(|(k, v)| ((*k).to_owned(), Value::from(*v))).collect());
        Self { status, error, message: message.into(), details, unreachable: false, misconfigured: false, cause: None }
    }

    pub fn conflict(message: impl Into<String>, details: &[(&str, &str)]) -> Self {
        Self::new(StatusCode::CONFLICT, "CONFLICT", message, details)
    }

    pub fn not_found(message: impl Into<String>, details: &[(&str, &str)]) -> Self {
        Self::new(StatusCode::NOT_FOUND, "NOT_FOUND", message, details)
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::invalid_input(message)
    }

    /// A command body that is not JSON, refused before the router.
    pub fn invalid_body(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_INPUT", message, &[("errorCode", "INVALID_BODY")])
    }

    /// A body or value that does not fit the command (1003 `INVALID_INPUT`).
    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_INPUT", message, &[("errorCode", "INVALID_INPUT")])
    }

    /// The places where the data of a command leaves its schema.
    pub fn with_issues(mut self, issues: Vec<Value>) -> Self {
        self.details.insert("issues".to_owned(), Value::Array(issues));
        self
    }

    /// An event the command would store that its own readers could not decode.
    pub fn schema_mismatch(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_INPUT", message, &[("errorCode", "SCHEMA_MISMATCH")])
    }

    /// An id that cannot name a subject (1003 `INVALID_ID`).
    #[allow(dead_code, reason = "a model whose ids are minted never refuses one")]
    pub fn invalid_id() -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_INPUT", "The id may only hold ASCII letters, digits, underscore and hyphen", &[("errorCode", "INVALID_ID")])
    }

    /// An id above the limit, from outside.
    #[allow(dead_code, reason = "a model whose ids are minted never refuses one")]
    pub fn long_id() -> Self {
        let message = format!("The id may have at most {} characters", crate::write::MAX_ID_LENGTH);
        Self::new(StatusCode::BAD_REQUEST, "INVALID_INPUT", message, &[("errorCode", "INVALID_ID")])
    }

    pub fn body_too_large() -> Self {
        let message = format!("The request body has more than {} bytes", crate::http::MAX_BODY_BYTES);
        Self::new(StatusCode::PAYLOAD_TOO_LARGE, "BODY_TOO_LARGE", message, &[("errorCode", "BODY_TOO_LARGE")])
    }

    /// An event the event store does not take, with what the store said of it.
    #[allow(dead_code, reason = "PostgreSQL takes every event of a body the app takes")]
    pub fn event_too_large(cause: impl Into<String>) -> Self {
        let message = "An event of this command is larger than the event store accepts";
        Self { cause: Some(cause.into()), ..Self::new(StatusCode::PAYLOAD_TOO_LARGE, "BODY_TOO_LARGE", message, &[("errorCode", "BODY_TOO_LARGE")]) }
    }

    pub fn illegal_transition(command: &'static str, state: Option<&str>) -> Self {
        DomainError::illegal_transition(command, state).into()
    }

    /// A webhook without the token or the signature its route asks for.
    #[allow(dead_code, reason = "only webhook routes ask for a token")]
    pub fn unauthorized() -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "UNAUTHORIZED", "bad or missing token", &[("errorCode", "UNAUTHORIZED")])
    }

    /// A broken invariant, of the boundary or else of the aggregate. The body never carries a key's value.
    #[allow(dead_code, reason = "a model without invariants refuses none")]
    pub fn invariant_violation(command: &str, boundary: Option<&str>, invariant: &str) -> Self {
        let of = boundary.map(|boundary| format!(" of {boundary}")).unwrap_or_default();
        let boundary = boundary.map(|boundary| ("boundary", boundary));
        let details: Vec<(&str, &str)> = [("errorCode", "INVARIANT_VIOLATION"), ("command", command)].into_iter().chain(boundary).chain([("invariant", invariant)]).collect();
        Self::conflict(format!("{command} breaks {invariant}{of}"), &details)
    }

    /// Every try of a boundary write lost its race: the caller may send the command again.
    #[allow(dead_code, reason = "only consistency boundaries lose a race on a boundary")]
    pub fn concurrent_write(command: &str, boundary: &str, tries: usize) -> Self {
        Self::conflict(format!("{command} lost {tries} concurrent writes on {boundary}"), &[("errorCode", "CONCURRENT_WRITE"), ("command", command), ("boundary", boundary)])
    }

    /// A request that does not fit a query's parameters (proposal 0008 section 5).
    #[allow(dead_code, reason = "only apps with parameterised queries refuse a parameter")]
    pub fn bad_parameter(query: &str, parameter: &str, message: impl Into<String>, code: &str) -> Self {
        Self::new(
            StatusCode::BAD_REQUEST,
            "INVALID_INPUT",
            message,
            &[("errorCode", code), ("query", query), ("parameter", parameter)],
        )
    }

    fn code(&self) -> &str {
        self.details.get("errorCode").and_then(Value::as_str).unwrap_or_default()
    }

    /// A failure a later try can get past: a lost race or an unreachable store.
    pub fn is_transient(&self) -> bool {
        self.unreachable || matches!(self.code(), "CONCURRENCY_CONFLICT" | "CONCURRENT_WRITE")
    }

    /// A domain refusal (lifecycle, guard, invariant, a subject that somebody else made), final after one send of a policy's or a process
    /// manager's command; a refusal of the command itself (input, id, schema) counts as a failure.
    #[allow(dead_code, reason = "only policies and process managers tell a refusal from a failure")]
    pub fn is_refusal(&self) -> bool {
        matches!(self.code(), "ILLEGAL_TRANSITION" | "GUARD_VIOLATION" | "INVARIANT_VIOLATION" | "SUBJECT_NOT_PRISTINE")
    }

    /// A store refused the app's own settings: a token, credentials, a database or table name (D4).
    pub fn is_misconfigured(&self) -> bool {
        self.misconfigured
    }

    /// What a halt records: the answer's code and message, then the root cause behind it.
    pub fn halt_text(&self) -> String {
        let code = self.code();
        let head = if code.is_empty() { format!("{}: {}", self.error, self.message) } else { format!("{code}: {}", self.message) };
        self.cause.as_ref().map_or(head.clone(), |cause| format!("{head}: {cause}"))
    }

    /// The error behind this one with every source it wraps, so a halt names the root cause.
    pub fn caused_by(mut self, error: &(dyn std::error::Error + 'static)) -> Self {
        self.cause = Some(chain(error));
        self
    }

    pub fn misconfigured(mut self, misconfigured: bool) -> Self {
        self.misconfigured = misconfigured;
        self
    }

    /// An error no route answers: the body is fixed, the message and the cause go to the log only.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_SERVER_ERROR", message, &[("errorCode", "INTERNAL_SERVER_ERROR")])
    }

    /// A store or read model that did not answer; `unreachable` marks it as worth another try.
    /// One that gave no answer answers 503 `STORE_UNAVAILABLE`, anything else 500; the message goes to the log only.
    pub fn unavailable(message: impl Into<String>, unreachable: bool) -> Self {
        if !unreachable {
            return Self::internal(message);
        }
        let answer = Self::new(StatusCode::SERVICE_UNAVAILABLE, "SERVICE_UNAVAILABLE", "A store gave no answer in time", &[("errorCode", "STORE_UNAVAILABLE")]);
        Self { unreachable, cause: Some(message.into()), ..answer }
    }

    /// The app is up, and cannot take the request yet.
    pub fn starting() -> Self {
        Self::new(StatusCode::SERVICE_UNAVAILABLE, "SERVICE_UNAVAILABLE", "The app is starting", &[("errorCode", "STARTING")])
    }

    /// A create on a subject that already has events, the same on every store of the family.
    pub fn subject_not_pristine(subject: &str) -> Self {
        Self::conflict(format!("Subject {subject} already has events"), &[("errorCode", "SUBJECT_NOT_PRISTINE")])
    }

    /// A mutate that lost every one of its attempts to concurrent writers; the caller may retry.
    pub fn concurrency_conflict(command: &str) -> Self {
        Self::conflict(
            format!("{command} lost {} concurrent writes", crate::write::ATTEMPTS),
            &[("errorCode", "CONCURRENCY_CONFLICT"), ("command", command)],
        )
    }
}

impl From<DomainError> for ApiError {
    fn from(error: DomainError) -> Self {
        match error {
            DomainError::IllegalTransition { command, state } => Self::conflict(
                format!("{command} is not allowed while \"{state}\""),
                &[("errorCode", "ILLEGAL_TRANSITION"), ("command", command)],
            ),
            DomainError::GuardViolation { command, guard } => {
                Self::conflict(format!("{command} requires: {guard}"), &[("errorCode", "GUARD_VIOLATION"), ("command", command)])
            }
            DomainError::InvariantViolation { command, invariant } => Self::invariant_violation(command, None, invariant),
        }
    }
}

/// How many links of a failure's cause chain are read, the failure itself included (R6-6).
pub const MAX_CAUSES: usize = 32;

/// An error and each source under it, outer first; a source its wrapper already quotes is not repeated.
/// Reading it never panics: an error whose text cannot be read is UNREADABLE_ERROR (R6-6).
pub fn chain(error: &(dyn std::error::Error + 'static)) -> String {
    let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut text = error.to_string();
        let mut source = error.source();
        for _ in 1..MAX_CAUSES {
            let Some(inner) = source else { break };
            let line = inner.to_string();
            if !text.contains(&line) {
                text = format!("{text}: {line}");
            }
            source = inner.source();
        }
        text
    }));
    read.unwrap_or_else(|panic| {
        crate::failure::discard(panic);
        crate::failure::UNREADABLE_ERROR.to_owned()
    })
}

impl From<crate::failure::Failure> for ApiError {
    fn from(failure: crate::failure::Failure) -> Self {
        tracing::error!(error = %failure.message, "event store request failed");
        let answer = Self::unavailable("event store unavailable", failure.is_transient()).misconfigured(failure.misconfigured);
        Self { cause: Some(failure.message), ..answer }
    }
}

impl From<mongodb::error::Error> for ApiError {
    fn from(error: mongodb::error::Error) -> Self {
        tracing::error!(%error, hosts = crate::app::read_store_hosts(), "read model request failed");
        let cause = chain(&error);
        let unreachable = crate::failure::Failure::from(error).is_transient();
        Self { cause: Some(cause), ..Self::unavailable("read model unavailable", unreachable) }
    }
}

impl ApiError {
    /// The status and the 1003 body this error answers with.
    pub fn to_http(&self) -> (StatusCode, Value) {
        if self.status == StatusCode::INTERNAL_SERVER_ERROR {
            return (self.status, internal_body());
        }
        (self.status, json!({ "error": self.error, "message": self.message, "details": self.details }))
    }
}

/// The 500 body of the family: nothing of the cause reaches the caller.
pub fn internal_body() -> Value {
    json!({ "error": "INTERNAL_SERVER_ERROR", "message": "Internal server error", "details": { "errorCode": "INTERNAL_SERVER_ERROR" } })
}

/// A handler that panicked answers like any error no route answers.
pub fn panicked(panic: Box<dyn std::any::Any + Send + 'static>) -> Response {
    let cause = panic.downcast_ref::<&str>().map(|s| (*s).to_owned()).or_else(|| panic.downcast_ref::<String>().cloned()).unwrap_or_default();
    tracing::error!(critical = true, %cause, "a handler panicked");
    (StatusCode::INTERNAL_SERVER_ERROR, Json(internal_body())).into_response()
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        if self.status == StatusCode::INTERNAL_SERVER_ERROR {
            tracing::error!(critical = true, message = %self.message, cause = self.cause.as_deref().unwrap_or_default(), "an error no route answers");
        }
        let (status, body) = self.to_http();
        let mut response = (status, Json(body)).into_response();
        if self.code() == "STARTING" {
            response.headers_mut().insert(axum::http::header::RETRY_AFTER, axum::http::HeaderValue::from_static("1"));
        }
        response
    }
}
