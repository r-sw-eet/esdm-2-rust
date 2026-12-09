use axum::extract::{FromRequest, FromRequestParts, Request};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, Method};
use axum::middleware::Next;
use axum::response::Response;
use futures::TryStreamExt;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tower_http::cors::{AllowHeaders, Any, CorsLayer};

use crate::error::ApiError;
use crate::values::{Issue, judge_command, shape, told};

/// Objects and lists of a body inside each other: below what every JSON parser and store takes.
pub const MAX_BODY_DEPTH: usize = 100;
/// The largest body of a request: an event made of it fits into a feed and a row.
pub const MAX_BODY_BYTES: usize = 1_048_576;

/// The body as it came, counted while it arrives: what `Content-Length` says changes nothing.
pub struct RawBody {
    pub bytes: Vec<u8>,
    /// The sender packed it. Nothing is unpacked here.
    encoded: bool,
}

impl<S: Send + Sync> FromRequest<S> for RawBody {
    type Rejection = ApiError;

    async fn from_request(req: Request, _state: &S) -> Result<Self, Self::Rejection> {
        let encoded = req.headers().get_all("content-encoding").iter().any(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"));
        let (mut parts, mut bytes) = (req.into_body().into_data_stream(), Vec::new());
        while let Some(part) = parts.try_next().await.map_err(|_| not_json())? {
            if bytes.len() + part.len() > MAX_BODY_BYTES {
                return Err(ApiError::body_too_large());
            }
            bytes.extend_from_slice(&part);
        }
        Ok(Self { bytes, encoded })
    }
}

impl RawBody {
    pub fn parsed(&self) -> Result<Value, ApiError> {
        if self.encoded { Err(not_json()) } else { parse_body(&self.bytes) }
    }
}

fn not_json() -> ApiError {
    ApiError::invalid_body("The request body is not valid JSON")
}

/// A command body: any JSON value. One that is not JSON is refused here, before the router; what the
/// command's schema says about the rest is a matter of the router.
pub struct CommandBody(pub Value);

impl<S: Send + Sync> FromRequest<S> for CommandBody {
    type Rejection = ApiError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        RawBody::from_request(req, state).await?.parsed().map(Self)
    }
}

/// How deep the objects and lists of a JSON text stand inside each other, and whether all of them are closed.
fn nesting(text: &[u8]) -> (usize, bool) {
    let (mut open, mut deepest, mut quoted, mut escaped) = (Vec::new(), 0, false, false);
    for byte in text {
        match byte {
            _ if escaped => escaped = false,
            b'\\' if quoted => escaped = true,
            b'"' => quoted = !quoted,
            b'[' | b'{' if !quoted => {
                open.push(byte + 2);
                deepest = deepest.max(open.len());
            }
            b']' | b'}' if !quoted && open.pop() != Some(*byte) => return (deepest, false),
            _ => {}
        }
    }
    (deepest, open.is_empty() && !quoted)
}

/// The text with a whole character in place of each `\\u` escape that is half of one, or nothing when there is none.
fn without_halves(bytes: &[u8]) -> Option<Vec<u8>> {
    let half = |at: usize| {
        let hex = bytes.get(at..at + 6)?.strip_prefix(b"\\u")?;
        u32::from_str_radix(std::str::from_utf8(hex).ok()?, 16).ok().filter(|code| (0xd800..0xe000).contains(code))
    };
    let (mut out, mut at, mut changed) = (bytes.to_vec(), 0, false);
    while at < bytes.len() {
        at += match (bytes[at], half(at)) {
            (b'\\', Some(0xd800..0xdc00)) if half(at + 6).is_some_and(|code| code >= 0xdc00) => 12,
            (b'\\', Some(_)) => {
                out[at + 2..at + 6].copy_from_slice(b"fffd");
                changed = true;
                6
            }
            (b'\\', None) => 2,
            _ => 1,
        };
    }
    changed.then_some(out)
}

/// A body that is no JSON is refused, and so is one no store keeps: a NUL or half a character in a text, or too many levels.
pub fn parse_body(bytes: &[u8]) -> Result<Value, ApiError> {
    let (depth, closed) = nesting(bytes);
    if depth > MAX_BODY_DEPTH {
        return Err(if closed { ApiError::invalid_input(format!("The request body is nested deeper than {MAX_BODY_DEPTH} levels")) } else { not_json() });
    }
    let mut body: Value = serde_json::from_slice(bytes).map_err(|_| match without_halves(bytes) {
        Some(whole) if serde_json::from_slice::<Value>(&whole).is_ok() => ApiError::invalid_input("A text of the request body holds half a character (a lone surrogate)"),
        _ => not_json(),
    })?;
    if holds_nul(&body) {
        return Err(ApiError::invalid_input("A text of the request body holds a NUL character"));
    }
    crate::store::whole(&mut body);
    Ok(body)
}

fn holds_nul(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains('\0'),
        Value::Array(items) => items.iter().any(holds_nul),
        Value::Object(fields) => fields.iter().any(|(name, inner)| name.contains('\0') || holds_nul(inner)),
        _ => false,
    }
}

/// M3 the command schema check of a reaction: the types alone, since it sends on what is already stored.
#[allow(dead_code, reason = "only policies and process managers send a command")]
pub fn decode<T: DeserializeOwned>(data: Value, schema: &Value) -> Result<T, ApiError> {
    let mut found = shape(&data, schema);
    for issue in &mut found {
        issue.path.insert(0, Value::from("data"));
    }
    fitting(data, &found)
}

/// The same at the door, for a command of a caller or a webhook: every value word of the schema counts as well, and
/// its date-times are in UTC afterwards. The id of a new aggregate has a limit.
#[allow(dead_code, reason = "a model without commands takes none")]
pub fn accept<T: DeserializeOwned>(mut data: Value, schema: &Value, identity: Option<&str>, creates: bool) -> Result<T, ApiError> {
    if let (Some(given), Some(fields)) = (data.as_object_mut(), schema["properties"].as_object()) {
        for (name, default) in fields.iter().filter_map(|(name, field)| Some((name, field.get("default")?))) {
            given.entry(name).or_insert_with(|| default.clone());
        }
    }
    let found = judge_command(&mut data, schema, identity);
    if found.is_empty()
        && creates
        && let Some(id) = identity.and_then(|name| data.get(name))
        && crate::write::assert_safe_id(id)?.len() > crate::write::MAX_ID_LENGTH
    {
        return Err(ApiError::long_id());
    }
    fitting(data, &found)
}

/// Data that does not fit the command is INVALID_INPUT, with every place it does not fit.
fn fitting<T: DeserializeOwned>(data: Value, found: &[Issue]) -> Result<T, ApiError> {
    if found.is_empty() {
        return serde_json::from_value(data).map_err(|error| ApiError::invalid_input(error.to_string()));
    }
    let issues = found.iter().map(|issue| json!({ "path": issue.path, "message": issue.message }));
    Err(ApiError::invalid_input(told(found)).with_issues(issues.collect()))
}

/// A path or a method the app does not have. The answer does not repeat the path.
pub async fn nothing_here() -> ApiError {
    ApiError::not_found("There is nothing at this path", &[("errorCode", "NOT_FOUND")])
}

const CORRELATION_HEADERS: [&str; 3] = ["x-correlation-id", "x-request-id", "request-id"];

/// The longest correlation id a caller may give.
pub const MAX_CORRELATION_LENGTH: usize = 200;

/// The correlation id of the request: the first header with a plain text, or a fresh ULID. Every event a command appends carries it.
#[derive(Clone)]
pub struct CorrelationId(pub String);

impl CorrelationId {
    fn of(headers: &HeaderMap) -> Self {
        let plain = |v: &&str| (1..=MAX_CORRELATION_LENGTH).contains(&v.len()) && v.bytes().all(|b| b.is_ascii_graphic());
        let named = CORRELATION_HEADERS.iter().find_map(|name| headers.get(*name).and_then(|v| v.to_str().ok()).filter(plain));
        Self(named.map_or_else(ulid, str::to_owned))
    }
}

impl<S: Send + Sync> FromRequestParts<S> for CorrelationId {
    type Rejection = std::convert::Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(parts.extensions.get::<Self>().cloned().unwrap_or_else(|| Self::of(&parts.headers)))
    }
}

/// Gives every request its correlation id and answers it.
pub async fn correlated(mut request: Request, next: Next) -> Response {
    let id = CorrelationId::of(request.headers());
    request.extensions_mut().insert(id.clone());
    let mut response = next.run(request).await;
    if let Ok(value) = HeaderValue::from_str(&id.0) {
        response.headers_mut().insert(CORRELATION_HEADERS[0], value);
    }
    response
}

/// A console on another origin may call every route.
pub fn cors() -> CorsLayer {
    CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
        .allow_headers(AllowHeaders::mirror_request())
        .expose_headers(Any)
}

/// 48 bits of milliseconds and 80 random bits in Crockford's base 32.
fn ulid() -> String {
    const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    let millis = u128::from(chrono::Utc::now().timestamp_millis().unsigned_abs());
    let bits = (millis << 80) | (uuid::Uuid::new_v4().as_u128() >> 48 << 16 | uuid::Uuid::new_v4().as_u128() & 0xffff) & ((1 << 80) - 1);
    (0..26).rev().map(|i| char::from(ALPHABET[(bits >> (i * 5) & 31) as usize])).collect()
}
