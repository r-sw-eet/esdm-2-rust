//! External systems (proposal 0010): outbound calls with their retry, the token check of inbound
//! routes, and the store of answered inbound calls that makes a route idempotent.
#![allow(dead_code, reason = "an app uses only the auth kinds and helpers its wiring names")]

use std::future::Future;
use std::sync::LazyLock;
use std::time::Duration;

use hmac::{Hmac, KeyInit, Mac};
use mongodb::bson::{Document, doc};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::AppState;
use crate::app::Answered;
use crate::error::ApiError;
use crate::failure::Failure;
use crate::projection::bson;

/// A failed side effect is tried this many times by its handler (section 2).
pub const HANDLER_ROUNDS: usize = 2;
pub const HANDLER_ROUND_PAUSE: Duration = Duration::from_secs(1);
/// The whole call, its answer read to the end.
pub const OUTBOUND_TIMEOUT: Duration = Duration::from_secs(10);
/// The system is overloaded or being deployed: a later attempt gets past it, like one without an answer.
pub const TRANSIENT_STATUSES: [u16; 4] = [429, 502, 503, 504];
/// How much of an answer a log line holds when the wiring asks for it.
pub const LOGGED_ANSWER_CHARS: usize = 2000;
const SEEN: &str = "inbound_calls";

pub enum Auth {
    None,
    Bearer { env: &'static str },
    Basic { env: &'static str },
    Header { env: &'static str, header: &'static str },
}

impl Auth {
    fn env(&self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::Bearer { env } | Self::Basic { env } | Self::Header { env, .. } => Some(env),
        }
    }
}

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_default()
}

/// One call of the wiring files. Errors and logs name the path as it stands there, never a filled one.
pub struct Call {
    pub system: &'static str,
    pub capability: &'static str,
    pub method: &'static str,
    pub path: &'static str,
    /// The variable of the base URL wins over the URL of the wiring, which may be missing.
    pub base: (&'static str, &'static str),
    pub auth: Auth,
    pub times: u32,
    pub backoff: Duration,
    pub log_response: bool,
}

impl Call {
    fn name(&self) -> String {
        format!("{}.{} {} {}", self.system, self.capability, self.method, self.path)
    }

    /// The URL with its path values, or why the call cannot leave the app.
    fn url(&self, values: &[(&str, Value)]) -> Result<String, String> {
        if let Some(name) = self.auth.env().filter(|name| env(name).is_empty()) {
            return Err(format!("{name} is not set"));
        }
        let (name, literal) = self.base;
        let set = env(name);
        let base = if set.is_empty() { literal } else { &set };
        if base.is_empty() {
            return Err(format!("{name} is not set"));
        }
        let mut path = String::new();
        let mut rest = self.path;
        while let Some((before, (hole, after))) = rest.split_once('{').and_then(|(before, rest)| rest.split_once('}').map(|parts| (before, parts))) {
            path += before;
            path += &segment(hole, values.iter().find(|(name, _)| *name == hole).map_or(&Value::Null, |(_, value)| value))?;
            rest = after;
        }
        Ok(format!("{}{path}{rest}", base.trim_end_matches('/')))
    }
}

/// A value as one segment of a path. One that would lead to another path is refused.
fn segment(name: &str, value: &Value) -> Result<String, String> {
    let text = match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    if matches!(text.as_str(), "" | "." | "..") {
        return Err(format!("the path value {name} is {text:?}"));
    }
    let kept = |b: u8| b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b);
    Ok(text.bytes().map(|b| if kept(b) { char::from(b).to_string() } else { format!("%{b:02X}") }).collect())
}

/// A body value as the declared type; a value that does not fit is null.
pub fn cast(value: Value, ty: &str) -> Value {
    match (ty, &value) {
        (_, Value::Null) => Value::Null,
        ("string", Value::String(_)) => value,
        ("string", other) => Value::from(other.to_string()),
        ("integer", Value::Number(n)) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)).map_or(Value::Null, Value::from),
        ("integer", Value::String(s)) => s.parse::<i64>().map_or(Value::Null, Value::from),
        ("number", Value::Number(_)) => value,
        ("number", Value::String(s)) => s.parse::<f64>().map_or(Value::Null, Value::from),
        ("boolean", Value::Bool(_)) => value,
        _ => value,
    }
}

static CLIENT: LazyLock<Result<reqwest::Client, String>> =
    LazyLock::new(|| reqwest::Client::builder().timeout(OUTBOUND_TIMEOUT).redirect(reqwest::redirect::Policy::none()).build().map_err(|e| crate::error::chain(&e)));

/// One word for an attempt without an answer. The text of the client holds the filled URL, so it is never told.
fn reason(error: &reqwest::Error) -> &'static str {
    let mut causes: Vec<&(dyn std::error::Error + 'static)> = vec![error];
    while let Some(next) = causes.last().and_then(|e| e.source()).filter(|_| causes.len() < crate::error::MAX_CAUSES) {
        causes.push(next);
    }
    let io = |kind: std::io::ErrorKind| causes.iter().any(|e| e.downcast_ref::<std::io::Error>().is_some_and(|e| e.kind() == kind));
    let resolved = !causes.iter().skip(1).any(|e| e.to_string().starts_with("dns error"));
    let secure = error.url().is_some_and(|url| url.scheme() == "https");
    match () {
        () if error.is_timeout() => "timeout",
        () if !resolved => "dns",
        () if io(std::io::ErrorKind::ConnectionRefused) || io(std::io::ErrorKind::HostUnreachable) || io(std::io::ErrorKind::NetworkUnreachable) => "refused",
        () if secure && (error.is_connect() || io(std::io::ErrorKind::InvalidData)) => "tls",
        () => "reset",
    }
}

/// M16 `send`: one outbound call with its retry; every attempt is one structured log line with nothing of the event, the
/// credential or the answer. Only a 2xx that arrived whole is a delivery. The call is transient while no attempt got an
/// answer that counts; the status says so, however much of the body arrives.
pub async fn send(call: &Call, values: &[(&str, Value)], body: Value, key: Option<&str>) -> Result<u16, Failure> {
    let name = call.name();
    let url = call.url(values).map_err(|why| Failure::fatal(format!("{name}: {why}")))?;
    let client = CLIENT.as_ref().map_err(Failure::fatal)?;
    let method = reqwest::Method::from_bytes(call.method.as_bytes()).map_err(|e| Failure::fatal(e.to_string()))?;
    let times = call.times.max(1);
    let (mut last, mut counts) = (String::new(), false);
    for attempt in 1..=times {
        let mut request = client.request(method.clone(), &url).json(&body);
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        request = match &call.auth {
            Auth::None => request,
            Auth::Bearer { env: name } => request.bearer_auth(env(name)),
            Auth::Basic { env: name } => {
                let secret = env(name);
                let (user, password) = secret.split_once(':').unwrap_or((&secret, ""));
                request.basic_auth(user, Some(password))
            }
            Auth::Header { env: name, header } => request.header(*header, env(name)),
        };
        let (mut status, mut answer) = (0, String::new());
        last = match request.send().await {
            Err(error) => reason(&error).to_owned(),
            Ok(given) => {
                status = given.status().as_u16();
                counts |= !TRANSIENT_STATUSES.contains(&status);
                match given.text().await {
                    Ok(text) => {
                        answer = text;
                        if (200..300).contains(&status) { String::new() } else { format!("HTTP {status}") }
                    }
                    Err(_) => "broken-answer".to_owned(),
                }
            }
        };
        let shown: Option<String> = call.log_response.then(|| answer.chars().take(LOGGED_ANSWER_CHARS).collect());
        tracing::info!(external_call = %format!("{}.{}", call.system, call.capability), attempt, status, error = %last, answer = shown.as_deref(), "external call");
        if last.is_empty() {
            return Ok(status);
        }
        if attempt < times {
            crate::failure::pause(call.backoff * attempt).await;
        }
    }
    let message = format!("{name}: {last}");
    Err(if counts { Failure::fatal(message) } else { Failure::transient(message) })
}

/// M16 `run_effects`: one side effect of an event handler, its second round after a failure
/// (0010 section 2). A run that ends without a `2xx` is one failed attempt of the handler's
/// subscription, which counts and halts like any other (1002 section 16).
pub async fn run_effects<F, Fut>(handler: &str, call: F) -> Result<(), Failure>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<u16, Failure>>,
{
    for round in 1..=HANDLER_ROUNDS {
        match call().await {
            Ok(_) => return Ok(()),
            Err(failure) if round == HANDLER_ROUNDS => return Err(failure),
            Err(failure) => {
                tracing::warn!(handler, round, error = %failure.message, "side effect failed");
                crate::failure::pause(HANDLER_ROUND_PAUSE).await;
            }
        }
    }
    unreachable!("the last round answers")
}

/// hmac: lower-case hex HMAC-SHA256 of the raw body (a `sha256=` prefix is accepted); bearer: the
/// Authorization header carries the secret. A missing secret refuses every call.
pub fn signature_ok(kind: &str, env_name: &str, header: Option<&str>, raw: &[u8]) -> bool {
    let secret = env(env_name);
    let Some(given) = header.filter(|h| !secret.is_empty() && !h.is_empty()) else { return false };
    if kind == "bearer" {
        let token = given.strip_prefix("Bearer ").unwrap_or_default();
        return Sha256::digest(token.as_bytes()) == Sha256::digest(secret.as_bytes());
    }
    let given = given.strip_prefix("sha256=").unwrap_or(given).trim().to_lowercase();
    let Ok(given) = hex::decode(given) else { return false };
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) else { return false };
    mac.update(raw);
    mac.verify_slice(&given).is_ok()
}

/// Names the command of a webhook call like one of a reaction, so the event store knows a repeat of it.
pub fn inbound_causation(fingerprint: &str) -> String {
    format!("inbound:{fingerprint}")
}

/// M16 `fingerprint`.
pub fn fingerprint(path: &str, raw: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(path.as_bytes());
    hash.update(b"\n");
    hash.update(raw);
    hex::encode(hash.finalize())
}

/// M16 `seen`: the answer an identical earlier call got, if any.
pub async fn seen(app: &AppState, fingerprint: &str) -> Result<Option<Value>, ApiError> {
    let found = app.db.collection::<Document>(SEEN).find_one(doc! { "_id": fingerprint }).answered().await?;
    Ok(found.and_then(|d| d.get("answer").cloned()).map(|a| a.into_relaxed_extjson()))
}

/// M16 `remember`.
pub async fn remember(app: &AppState, fingerprint: &str, answer: &Value) -> Result<(), ApiError> {
    let row = doc! { "_id": fingerprint, "answer": bson(answer) };
    app.db.collection::<Document>(SEEN).replace_one(doc! { "_id": fingerprint }, row).with_options(mongodb::options::ReplaceOptions::builder().upsert(true).build()).answered().await?;
    Ok(())
}

/// A capability with no declared call: the event halts until someone wires it, and nothing is lost.
pub async fn not_wired(system: &str, capability: &str) -> Result<u16, Failure> {
    Err(Failure::fatal(format!("{system}.{capability} is not wired")))
}
