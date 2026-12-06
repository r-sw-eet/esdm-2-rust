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
    details: Map<String, Value>,
}

impl ApiError {
    pub fn new(status: StatusCode, error: &'static str, message: impl Into<String>, details: &[(&str, &str)]) -> Self {
        let details = details.iter().map(|(k, v)| ((*k).to_owned(), Value::from(*v))).collect();
        Self { status, error, message: message.into(), details }
    }

    pub fn conflict(message: impl Into<String>, details: &[(&str, &str)]) -> Self {
        Self::new(StatusCode::CONFLICT, "CONFLICT", message, details)
    }

    pub fn not_found(message: impl Into<String>, details: &[(&str, &str)]) -> Self {
        Self::new(StatusCode::NOT_FOUND, "NOT_FOUND", message, details)
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "BAD_REQUEST", message, &[("errorCode", "INVALID_INPUT")])
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, "INTERNAL_ERROR", message, &[("errorCode", "INTERNAL_ERROR")])
    }

    pub fn subject_exists() -> Self {
        Self::conflict("subject already exists", &[("errorCode", "SUBJECT_EXISTS")])
    }

    pub fn concurrency() -> Self {
        Self::conflict("concurrent modification", &[("errorCode", "CONCURRENCY_CONFLICT")])
    }

    pub fn subject_not_found() -> Self {
        Self::not_found("subject not found", &[("errorCode", "SUBJECT_NOT_FOUND")])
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

impl From<mongodb::error::Error> for ApiError {
    fn from(error: mongodb::error::Error) -> Self {
        tracing::error!(%error, "read model request failed");
        Self::internal("read model unavailable")
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = json!({ "error": self.error, "message": self.message, "details": self.details });
        (self.status, Json(body)).into_response()
    }
}
