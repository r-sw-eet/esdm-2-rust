use axum::body::Bytes;
use axum::extract::{FromRequest, FromRequestParts, Request};
use axum::http::request::Parts;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::error::ApiError;

/// A command body: any JSON value. A body that is not JSON is refused here (INVALID_BODY); the
/// routed command decodes the rest, so a field it refuses is a router error.
pub struct CommandBody(pub Value);

impl<S: Send + Sync> FromRequest<S> for CommandBody {
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let bytes = Bytes::from_request(req, state).await.map_err(|rejection| ApiError::invalid_body(rejection.body_text()))?;
        serde_json::from_slice(&bytes).map(Self).map_err(|_| ApiError::invalid_body("The request body is not valid JSON"))
    }
}

/// M3 the command schema check: a body that does not fit the command is INVALID_INPUT.
pub fn decode<T: DeserializeOwned>(body: Value) -> Result<T, ApiError> {
    serde_json::from_value(body).map_err(|error| ApiError::invalid_input(error.to_string()))
}

/// `X-Correlation-ID`, or a fresh one; it lands in every event's `nimbusMeta`.
pub struct CorrelationId(pub String);

impl<S: Send + Sync> FromRequestParts<S> for CorrelationId {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let header = parts.headers.get("x-correlation-id").and_then(|v| v.to_str().ok());
        Ok(Self(header.map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned)))
    }
}
