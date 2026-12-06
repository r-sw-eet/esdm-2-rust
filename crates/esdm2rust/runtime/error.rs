use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};

/// A command refused by a domain rule. Scenario tests assert this type, not which rule refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainError {
    IllegalTransition { command: &'static str, state: String },
    GuardViolation { command: &'static str, message: String },
}

impl DomainError {
    pub fn illegal_transition(command: &'static str, state: Option<&str>) -> Self {
        Self::IllegalTransition { command, state: state.unwrap_or("undefined").to_owned() }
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

    #[allow(dead_code, reason = "only apps with a by-id query answer 404")]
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

    /// A body or value that does not fit the command (0004 `INVALID_INPUT`).
    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_INPUT", message, &[("errorCode", "INVALID_INPUT")])
    }

    /// An event the command would store that its own readers could not decode.
    pub fn schema_mismatch(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_INPUT", message, &[("errorCode", "SCHEMA_MISMATCH")])
    }

    /// An id that cannot name a subject (0004 `INVALID_ID`).
    #[allow(dead_code, reason = "a model whose ids are minted never refuses one")]
    pub fn invalid_id() -> Self {
        Self::new(StatusCode::BAD_REQUEST, "INVALID_INPUT", "The id may only hold letters, digits and . _ ~ -", &[("errorCode", "INVALID_ID")])
    }

    pub fn illegal_transition(command: &'static str, state: Option<&str>) -> Self {
        DomainError::illegal_transition(command, state).into()
    }

    #[allow(dead_code, reason = "a model without guards refuses none")]
    pub fn guard_violation(command: &'static str, message: impl Into<String>) -> Self {
        DomainError::GuardViolation { command, message: message.into() }.into()
    }

    /// The refusal of 0007 section 6. The body never carries a key's value.
    #[allow(dead_code, reason = "only consistency boundaries refuse a write")]
    pub fn invariant_violation(command: &str, boundary: &str, invariant: &str) -> Self {
        Self::conflict(
            format!("{command} breaks {invariant} of {boundary}"),
            &[("errorCode", "INVARIANT_VIOLATION"), ("command", command), ("boundary", boundary), ("invariant", invariant)],
        )
    }

    /// Three lost races of a boundary write in a row: the caller may send the command again.
    #[allow(dead_code, reason = "only consistency boundaries lose a race on a boundary")]
    pub fn concurrent_write(command: &str, boundary: &str) -> Self {
        Self::conflict(
            format!("{command} lost {} concurrent writes on {boundary}", crate::write::ATTEMPTS),
            &[("errorCode", "CONCURRENT_WRITE"), ("command", command), ("boundary", boundary)],
        )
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

    /// A domain refusal (lifecycle, guard, invariant), final after one send of a policy's or a process
    /// manager's command; a refusal of the command itself (input, id, schema) counts as a failure.
    #[allow(dead_code, reason = "only policies and process managers tell a refusal from a failure")]
    pub fn is_refusal(&self) -> bool {
        matches!(self.code(), "ILLEGAL_TRANSITION" | "GUARD_VIOLATION" | "INVARIANT_VIOLATION")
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
    /// One that gave no answer answers 503 `STORE_UNAVAILABLE`, anything else 500.
    pub fn unavailable(message: impl Into<String>, unreachable: bool) -> Self {
        if !unreachable {
            return Self::internal(message);
        }
        Self { unreachable, ..Self::new(StatusCode::SERVICE_UNAVAILABLE, "SERVICE_UNAVAILABLE", message, &[("errorCode", "STORE_UNAVAILABLE")]) }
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
            DomainError::GuardViolation { command, message } => {
                Self::conflict(message, &[("errorCode", "GUARD_VIOLATION"), ("command", command)])
            }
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

impl From<mongodb::error::Error> for ApiError {
    fn from(error: mongodb::error::Error) -> Self {
        tracing::error!(%error, "read model request failed");
        let cause = chain(&error);
        let unreachable = crate::failure::Failure::from(error).transient;
        Self { cause: Some(cause), ..Self::unavailable("read model unavailable", unreachable) }
    }
}

impl ApiError {
    /// The status and the 0004 body this error answers with.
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
        (status, Json(body)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use axum::response::IntoResponse;
    use serde_json::{Value, json};

    use super::{ApiError, MAX_CAUSES, chain};

    /// An error that is its own cause, so its chain never ends.
    #[derive(Debug)]
    struct Looped;

    impl std::fmt::Display for Looped {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("looped")
        }
    }

    impl std::error::Error for Looped {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(self)
        }
    }

    /// An error whose text cannot be read.
    #[derive(Debug)]
    struct Unprintable;

    impl std::fmt::Display for Unprintable {
        fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            panic!("no text");
        }
    }

    impl std::error::Error for Unprintable {}

    /// A named link over another error.
    #[derive(Debug)]
    struct Over(String, Box<dyn std::error::Error + Send + Sync>);

    impl std::fmt::Display for Over {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(&self.0)
        }
    }

    impl std::error::Error for Over {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            Some(&*self.1)
        }
    }

    #[test]
    fn reading_a_failure_stops_after_its_cause_limit_and_an_unreadable_one_is_an_unreadable_error() {
        let (sent, read) = std::sync::mpsc::channel();
        std::thread::spawn(move || sent.send(chain(&Looped)).ok());
        let text = read.recv_timeout(std::time::Duration::from_secs(5)).expect("a looping cause chain was read for ever");
        assert_eq!(text, "looped");
        let deep = (0..40).rev().fold(Box::new(Looped) as Box<dyn std::error::Error + Send + Sync>, |inner, n| Box::new(Over(format!("link {n:02}"), inner)));
        let text = chain(&*deep);
        assert!(text.ends_with(&format!("link {:02}", MAX_CAUSES - 1)), "{MAX_CAUSES} links at most: {text}");
        let read = std::panic::catch_unwind(|| chain(&Over("store call failed".into(), Box::new(Unprintable))));
        assert_eq!(read.ok().as_deref(), Some(crate::failure::UNREADABLE_ERROR), "reading the cause panicked");
    }

    async fn body(error: ApiError) -> (u16, Value) {
        let response = error.into_response();
        let status = response.status().as_u16();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn a_create_on_a_used_subject_answers_the_family_body() {
        // The old answer was SUBJECT_EXISTS "subject already exists", which no sibling sends.
        let (status, body) = body(ApiError::subject_not_pristine("/todo/7")).await;
        assert_eq!(status, 409);
        assert_eq!(
            body,
            json!({ "error": "CONFLICT", "message": "Subject /todo/7 already has events", "details": { "errorCode": "SUBJECT_NOT_PRISTINE" } })
        );
    }

    #[tokio::test]
    async fn three_lost_races_answer_concurrency_conflict_with_the_command() {
        // The old mutate answered "concurrent modification" after its first lost race.
        let (status, body) = body(ApiError::concurrency_conflict("check-out-copy")).await;
        assert_eq!(status, 409);
        assert_eq!(body["message"], "check-out-copy lost 3 concurrent writes");
        assert_eq!(body["details"]["errorCode"], "CONCURRENCY_CONFLICT");
    }

    #[test]
    fn a_halt_names_the_root_cause_under_the_stores_wrapper() {
        #[derive(Debug)]
        struct Wrapper(std::io::Error);
        impl std::fmt::Display for Wrapper {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("event store request failed")
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let wrapped = Wrapper(std::io::Error::other("schema conflict: payload.key must be an integer"));
        let answer = ApiError::unavailable("event store unavailable", false).caused_by(&wrapped);
        let halt = crate::failure::Failure::from(answer).message;
        assert_eq!(halt, "INTERNAL_SERVER_ERROR: event store unavailable: event store request failed: schema conflict: payload.key must be an integer");
    }

    #[test]
    fn a_lost_race_is_no_refusal_but_a_domain_refusal_is() {
        // Any 4xx counted as a rejection once, so a process manager dropped a lost race from its outbox.
        assert!(!ApiError::concurrency_conflict("c").is_refusal());
        assert!(!ApiError::conflict("x", &[("errorCode", "CONCURRENT_WRITE")]).is_refusal());
        assert!(ApiError::conflict("x", &[("errorCode", "ILLEGAL_TRANSITION")]).is_refusal());
        assert!(ApiError::conflict("x", &[("errorCode", "GUARD_VIOLATION")]).is_refusal());
        assert!(ApiError::conflict("x", &[("errorCode", "INVARIANT_VIOLATION")]).is_refusal());
        // A command that is wrong in itself is tried three times, then halts naming it.
        for wrong in [ApiError::conflict("x", &[("errorCode", "SUBJECT_NOT_PRISTINE")]), ApiError::invalid_id(), ApiError::invalid_input("x")] {
            assert!(!wrong.is_refusal() && !wrong.is_transient(), "{wrong:?}");
        }
        assert!(!ApiError::internal("x").is_refusal());
        assert!(ApiError::unavailable("event store unavailable", true).is_transient());
        assert!(!ApiError::internal("x").is_transient());
    }

    #[test]
    fn a_store_that_gives_no_answer_answers_503_store_unavailable() {
        use axum::http::StatusCode;
        let (status, body) = ApiError::unavailable("event store unavailable", true).to_http();
        assert_eq!((status, &body["error"], &body["details"]["errorCode"]), (StatusCode::SERVICE_UNAVAILABLE, &json!("SERVICE_UNAVAILABLE"), &json!("STORE_UNAVAILABLE")));
        let (status, _) = ApiError::unavailable("event store unavailable", false).to_http();
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "a store error a retry cannot get past stays 500");
        assert_eq!(ApiError::concurrency_conflict("c").to_http().0, StatusCode::CONFLICT, "a lost race stays 409");
    }

    // An error no route answers keeps the 0004 envelope: a store out of reach is 503, anything else 500 with its errorCode.
    #[tokio::test]
    async fn an_error_no_route_answers_is_the_json_envelope_503_store_unavailable_or_500_error_code() {
        use axum::Router;
        use axum::routing::get;
        use tower::ServiceExt;

        async fn bug() -> Result<String, ApiError> {
            Err(ApiError::internal("row.status is undefined"))
        }
        async fn away() -> Result<String, ApiError> {
            let reset = std::io::Error::new(std::io::ErrorKind::ConnectionReset, "connection reset");
            Err(mongodb::error::Error::from(reset).into())
        }
        async fn panics() -> String {
            panic!("index out of bounds")
        }
        let app = Router::new()
            .route("/it/bug", get(bug))
            .route("/it/away", get(away))
            .route("/it/panic", get(panics))
            .layer(tower_http::catch_panic::CatchPanicLayer::custom(super::panicked));
        let answer = |path: &'static str| {
            let app = app.clone();
            async move {
                let request = axum::http::Request::builder().uri(path).body(axum::body::Body::empty()).unwrap();
                let response = app.oneshot(request).await.unwrap();
                let json = response.headers().get("content-type").is_some_and(|t| t.as_bytes().starts_with(b"application/json"));
                let status = response.status().as_u16();
                let bytes = axum::body::to_bytes(response.into_body(), usize::MAX).await.unwrap();
                (status, json, serde_json::from_slice::<Value>(&bytes).unwrap())
            }
        };
        let internal = json!({ "error": "INTERNAL_SERVER_ERROR", "message": "Internal server error", "details": { "errorCode": "INTERNAL_SERVER_ERROR" } });
        assert_eq!(answer("/it/bug").await, (500, true, internal.clone()));
        assert_eq!(answer("/it/panic").await, (500, true, internal));
        let (status, json, body) = answer("/it/away").await;
        assert_eq!((status, json, &body["error"], &body["details"]), (503, true, &json!("SERVICE_UNAVAILABLE"), &json!({ "errorCode": "STORE_UNAVAILABLE" })));
        // A refused input is named INVALID_INPUT like the family's InvalidInputException, whatever its errorCode.
        for refused in [ApiError::invalid_input("x"), ApiError::schema_mismatch("x"), ApiError::invalid_id()] {
            assert_eq!(refused.to_http().1["error"], json!("INVALID_INPUT"));
        }
    }
}
