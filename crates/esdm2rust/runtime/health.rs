//! M16 `app`, its health side: `GET /health` and `GET /health/subscriptions` (1002 section 3, D10).
//! The api runs no subscription, so every status is read from the read store, never from memory.

use std::future::Future;
use std::time::Duration;

use axum::extract::State;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::AppState;
use crate::error::ApiError;
use crate::registry::{self, HALTED_LIST_CAP};

/// A store that takes the connection but never answers must not hold a health route past this.
pub const DEADLINE: Duration = Duration::from_secs(2);

pub fn router() -> Router<AppState> {
    Router::new().route("/health", get(health)).route("/health/subscriptions", get(health_subscriptions)).route("/health/ready", get(ready))
}

/// One read of a health route, `Err` when it fails or gives no answer within the deadline.
async fn within<T, E: std::fmt::Display>(read: impl Future<Output = Result<T, E>>) -> Result<T, String> {
    match tokio::time::timeout(DEADLINE, read).await {
        Ok(answer) => answer.map_err(|e| e.to_string()),
        Err(_) => Err(format!("no answer within {} s", DEADLINE.as_secs())),
    }
}

/// The stores and every subscription and process instance that needs an operator. Every read runs
/// at once under the deadline, so a hung store answers ERROR instead of holding the route.
pub async fn report(app: &AppState) -> Value {
    let ok = |up: Result<(), String>| if up.is_ok() { "OK" } else { "ERROR" };
    let registry = &app.subscriptions;
    // Listing the app's collections needs its credentials, where a ping does not.
    let read_store = within(async { app.db.list_collection_names().await.map(|_| ()) });
    // A real call with the app's token: a store that answers a ping may still refuse every request.
    let event_store = within(app.store.check());
    let (read_store, event_store, all, processes, worker) =
        tokio::join!(read_store, event_store, within(registry.all()), within(registry.halted_processes(Some(HALTED_LIST_CAP))), within(registry.silent_worker()));
    let rows = all.as_deref().unwrap_or_default();
    let (halted, degraded) = (registry::halted(rows), registry::degraded(rows, chrono::Utc::now()));
    let subscriptions = match &all {
        Err(_) => "ERROR",
        Ok(_) if !halted.is_empty() => "HALTED",
        Ok(_) if !degraded.is_empty() => "DEGRADED",
        Ok(_) => "OK",
    };
    let worker_state = match &worker {
        Ok(None) => "OK",
        Ok(Some(_)) => "DEGRADED",
        Err(_) => "ERROR",
    };
    let degraded: Vec<Value> = worker.ok().flatten().into_iter().chain(degraded).collect();
    let process_state = match &processes {
        Ok(p) if !p.is_empty() => "HALTED",
        Ok(_) => "OK",
        Err(_) => "ERROR",
    };
    json!({
        "timestamp": chrono::Utc::now().to_rfc3339(),
        "status": {
            "httpApi": "OK",
            "eventStore": ok(event_store),
            "readStore": ok(read_store),
            "subscriptions": subscriptions,
            "processes": process_state,
            "worker": worker_state,
        },
        "subscriptions": registry::statuses(rows),
        "haltedSubscriptions": halted,
        "haltedProcesses": processes.unwrap_or_default(),
        "degraded": degraded,
    })
}

/// M16 `health`.
pub async fn health(State(app): State<AppState>) -> Json<Value> {
    Json(report(&app).await)
}

/// 200 once the app takes commands and queries.
pub async fn ready(State(app): State<AppState>) -> Result<Json<Value>, ApiError> {
    if app.gate.is_open(&app).await? { Ok(Json(json!({ "ready": true }))) } else { Err(ApiError::starting()) }
}

/// M16 `health_subscriptions`: every subscription with its state; 503 when the read store gave none.
pub async fn health_subscriptions(State(app): State<AppState>) -> Response {
    match within(app.subscriptions.all()).await {
        Ok(rows) => Json(json!({ "subscriptions": registry::statuses(&rows) })).into_response(),
        Err(error) => {
            tracing::error!(%error, hosts = crate::app::read_store_hosts(), "the read store gave no subscription states");
            crate::error::ApiError::unavailable(error, true).into_response()
        }
    }
}
