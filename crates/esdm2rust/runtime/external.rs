//! External systems (proposal 0010): outbound calls with their retry, the token check of inbound
//! routes, and the store of answered inbound calls that makes a route idempotent.
#![allow(dead_code, reason = "an app uses only the auth kinds and helpers its wiring names")]

use std::future::Future;
use std::time::Duration;

use hmac::{Hmac, KeyInit, Mac};
use mongodb::bson::{Document, doc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::AppState;
use crate::error::ApiError;
use crate::failure::Failure;
use crate::projection::bson;

/// A failed side effect is tried this many times by its handler (section 2).
const HANDLER_ROUNDS: usize = 2;
const SEEN: &str = "inbound_calls";

pub enum Auth {
    None,
    Bearer { env: &'static str },
    Basic { env: &'static str },
    Header { env: &'static str, header: &'static str },
}

fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_default()
}

/// The base URL: `${ENV}` reads that variable; a literal can be redirected by `<SYSTEM>_BASE_URL`.
pub fn base(override_env: &str, literal: &str) -> String {
    let set = env(override_env);
    if set.is_empty() { literal.to_owned() } else { set }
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

/// `{param}` holes of a path filled from the command, then the event.
pub fn fill(path: &str, event: &Value, command: &Value) -> String {
    let mut out = path.to_owned();
    for source in [command, event] {
        for (key, value) in source.as_object().into_iter().flatten() {
            let text = value.as_str().map_or_else(|| value.to_string(), str::to_owned);
            out = out.replace(&format!("{{{key}}}"), &url::form_urlencoded::byte_serialize(text.as_bytes()).collect::<String>());
        }
    }
    out
}

/// M16 `send`: one outbound call with its retry; every attempt is one structured log line. The
/// key goes out as `Idempotency-Key`, so a repeated delivery has no second effect at the receiver.
/// A provider no attempt reached (refused, timed out, unresolved) is transient, any answer but a
/// `2xx` a real failure (1002 section 16).
#[allow(clippy::too_many_arguments, reason = "one argument per field of the wiring file")]
pub async fn send(system: &str, capability: &str, method: &str, url: String, body: Value, auth: &Auth, times: u32, backoff: Duration, key: Option<&str>) -> Result<u16, Failure> {
    let client = reqwest::Client::builder().timeout(Duration::from_secs(10)).build().map_err(|e| Failure::fatal(e.to_string()))?;
    let method = reqwest::Method::from_bytes(method.as_bytes()).map_err(|e| Failure::fatal(e.to_string()))?;
    let times = times.max(1);
    let mut last = String::new();
    let mut reached = false;
    for attempt in 1..=times {
        let mut request = client.request(method.clone(), &url).json(&body);
        if let Some(key) = key {
            request = request.header("Idempotency-Key", key);
        }
        request = match auth {
            Auth::None => request,
            Auth::Bearer { env: name } => request.bearer_auth(env(name)),
            Auth::Basic { env: name } => {
                let secret = env(name);
                let (user, password) = secret.split_once(':').unwrap_or((&secret, ""));
                request.basic_auth(user, Some(password))
            }
            Auth::Header { env: name, header } => request.header(*header, env(name)),
        };
        let status = match request.send().await {
            Ok(response) => response.status().as_u16(),
            Err(error) => {
                last = crate::error::chain(&error);
                0
            }
        };
        reached |= status != 0;
        tracing::info!(external_call = %format!("{system}.{capability}"), attempt, status, "external call");
        if (200..300).contains(&status) {
            return Ok(status);
        }
        if last.is_empty() {
            last = format!("HTTP {status}");
        }
        if attempt < times {
            tokio::time::sleep(backoff * attempt).await;
        }
    }
    let message = format!("{system}.{capability} failed after {times} attempt(s): {last}");
    Err(if reached { Failure::fatal(message) } else { Failure::transient(message) })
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
            Err(failure) if failure.not_wired => {
                tracing::warn!(handler, error = %failure.message, "side effect left out");
                return Ok(());
            }
            Err(failure) if round == HANDLER_ROUNDS => return Err(failure),
            Err(failure) => {
                tracing::warn!(handler, round, error = %failure.message, "side effect failed");
                tokio::time::sleep(Duration::from_secs(1)).await;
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
    let found = app.db.collection::<Document>(SEEN).find_one(doc! { "_id": fingerprint }).await?;
    Ok(found.and_then(|d| d.get("answer").cloned()).map(|a| a.into_relaxed_extjson()))
}

/// M16 `remember`.
pub async fn remember(app: &AppState, fingerprint: &str, answer: &Value) -> Result<(), ApiError> {
    let row = doc! { "_id": fingerprint, "answer": bson(answer) };
    app.db.collection::<Document>(SEEN).replace_one(doc! { "_id": fingerprint }, row).with_options(mongodb::options::ReplaceOptions::builder().upsert(true).build()).await?;
    Ok(())
}

/// A capability with no declared call (W1): it never does nothing silently, it is logged.
pub async fn not_wired(system: &str, capability: &str) -> Result<u16, Failure> {
    Err(Failure { not_wired: true, ..Failure::fatal(format!("{system}.{capability} is not wired")) })
}

/// The 401 of an inbound route in the family's error envelope (1001 M4).
pub fn unauthorized() -> Value {
    json!({ "error": "UNAUTHORIZED", "message": "bad or missing token", "details": { "errorCode": "UNAUTHORIZED" } })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::{Auth, run_effects, send};

    /// A provider that answers every request with `status` and counts the requests and their keys.
    async fn provider(status: u16) -> (String, Arc<AtomicUsize>, Arc<std::sync::Mutex<Vec<String>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/notify", listener.local_addr().unwrap());
        let (calls, keys) = (Arc::new(AtomicUsize::new(0)), Arc::new(std::sync::Mutex::new(Vec::new())));
        let (seen, sent) = (calls.clone(), keys.clone());
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = vec![0; 8192];
                let read = socket.read(&mut buffer).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&buffer[..read]).to_lowercase();
                if let Some(line) = request.lines().find(|l| l.starts_with("idempotency-key:")) {
                    sent.lock().unwrap().push(line["idempotency-key:".len()..].trim().to_owned());
                }
                seen.fetch_add(1, Ordering::SeqCst);
                let answer = format!("HTTP/1.1 {status} X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
                let _ = socket.write_all(answer.as_bytes()).await;
            }
        });
        (url, calls, keys)
    }

    #[tokio::test]
    async fn an_answer_other_than_2xx_counts_and_only_an_unreachable_provider_is_transient() {
        for status in [500, 503, 429, 400] {
            let (url, calls, keys) = provider(status).await;
            let failed = send("mail", "notify", "POST", url, serde_json::json!({}), &Auth::None, 2, Duration::from_millis(1), Some("policy_x_1:7:0")).await.unwrap_err();
            // A provider that always fails must halt its handler, never retry it for ever.
            assert!(!failed.transient, "{status} read as an outage: {}", failed.message);
            assert_eq!(calls.load(Ordering::SeqCst), 2, "{status}: retry.times requests");
            assert_eq!(*keys.lock().unwrap(), ["policy_x_1:7:0", "policy_x_1:7:0"], "{status}: one key per call");
        }
        let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
        let unreached = send("mail", "notify", "POST", format!("http://{closed}/x"), serde_json::json!({}), &Auth::None, 1, Duration::ZERO, None).await.unwrap_err();
        assert!(unreached.transient, "a refused connection counted: {}", unreached.message);
        assert!(unreached.message.contains("mail.notify"), "{}", unreached.message);
        let (url, _, _) = provider(204).await;
        assert_eq!(send("mail", "notify", "POST", url, serde_json::json!({}), &Auth::None, 1, Duration::ZERO, None).await.unwrap(), 204);
    }

    #[tokio::test]
    async fn a_failed_side_effect_gets_a_second_round_one_second_later() {
        let (url, calls, _) = provider(500).await;
        let started = Instant::now();
        let call = || send("mail", "notify", "POST", url.clone(), serde_json::json!({}), &Auth::None, 1, Duration::ZERO, None);
        assert!(!run_effects("handler_mail_1", call).await.unwrap_err().transient);
        assert_eq!(calls.load(Ordering::SeqCst), 2, "two rounds of one request each");
        assert!(started.elapsed() >= Duration::from_secs(1), "the rounds were {:?} apart", started.elapsed());
    }

    #[tokio::test]
    async fn a_system_that_is_not_wired_is_logged_and_no_failure() {
        let started = Instant::now();
        assert!(run_effects("handler_crm_1", || super::not_wired("crm", "notify")).await.is_ok(), "a capability with no call halts its handler");
        assert!(started.elapsed() < Duration::from_millis(500), "a capability with no call got a second round");
    }

    #[test]
    fn a_refused_inbound_call_names_its_error_code() {
        assert_eq!(super::unauthorized()["details"]["errorCode"], "UNAUTHORIZED");
    }
}
