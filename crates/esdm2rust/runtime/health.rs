//! M16 `app`, its health side: `GET /health` and `GET /health/subscriptions` (1002 section 3, D10).
//! The api runs no subscription, so every status is read from the read store, never from memory.

use std::future::Future;
use std::time::Duration;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};

use crate::AppState;
use crate::registry::HALTED_LIST_CAP;

/// A store that takes the connection but never answers must not hold a health route past this.
const DEADLINE: Duration = Duration::from_secs(2);

pub fn router() -> Router<AppState> {
    Router::new().route("/health", get(health)).route("/health/subscriptions", get(health_subscriptions))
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
    let (read_store, event_store, all, halted, processes, degraded) = tokio::join!(
        read_store,
        event_store,
        within(registry.statuses()),
        within(registry.halted()),
        within(registry.halted_processes(Some(HALTED_LIST_CAP))),
        within(registry.degraded())
    );
    let subscriptions = match (&halted, &degraded) {
        (Ok(h), _) if !h.is_empty() => "HALTED",
        (Ok(_), Ok(d)) if !d.is_empty() => "DEGRADED",
        (Ok(_), Ok(_)) => "OK",
        _ => "ERROR",
    };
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
        },
        "subscriptions": all.unwrap_or_default(),
        "haltedSubscriptions": halted.unwrap_or_default(),
        "haltedProcesses": processes.unwrap_or_default(),
        "degraded": degraded.unwrap_or_default(),
    })
}

/// M16 `health`.
pub async fn health(State(app): State<AppState>) -> Json<Value> {
    Json(report(&app).await)
}

/// M16 `health_subscriptions`: every subscription with its state; 503 when the read store gave none.
pub async fn health_subscriptions(State(app): State<AppState>) -> Response {
    match within(app.subscriptions.statuses()).await {
        Ok(statuses) => Json(json!({ "subscriptions": statuses })).into_response(),
        Err(error) => {
            let body = json!({
                "error": "SERVICE_UNAVAILABLE",
                "message": format!("the read store gave no subscription states: {error}"),
                "details": { "errorCode": "STORE_UNAVAILABLE" },
            });
            (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use axum::extract::State;
    use axum::http::StatusCode;

    use super::{health_subscriptions, report};

    /// A read store that takes every connection and never answers.
    async fn silent_store() -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("mongodb://{}/?directConnection=true", listener.local_addr().unwrap());
        let held = tokio::spawn(async move {
            let mut open = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                open.push(socket);
            }
        });
        (url, held)
    }

    #[tokio::test]
    async fn health_lists_every_subscription_beside_the_halted_ones() {
        let Some(store) = crate::store::test_store().await else { return };
        let Ok(url) = std::env::var("STORE_TEST_MONGODB_URL") else { return };
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database(&format!("health_test_{}", uuid::Uuid::new_v4().simple()));
        let subscriptions = crate::registry::Registry::mongo(db.clone(), vec!["projection_x_1".to_owned()], vec![]);
        subscriptions.register("projection_x_1").await;
        let app = crate::AppState { store, db: db.clone(), subscriptions };
        let body = report(&app).await;
        let ids: Vec<&str> = body["subscriptions"].as_array().map(|all| all.iter().filter_map(|s| s["id"].as_str()).collect()).unwrap_or_default();
        assert_eq!(ids, ["projection_x_1"], "{body}");
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn both_health_routes_answer_within_their_deadline_while_the_read_store_hangs() {
        let Some(store) = crate::store::test_store().await else { return };
        let (url, held) = silent_store().await;
        let db = mongodb::Client::with_uri_str(&url).await.unwrap().database("app");
        let subscriptions = crate::registry::Registry::mongo(db.clone(), vec!["projection_x_1".to_owned()], vec![]);
        let app = crate::AppState { store, db, subscriptions };
        let started = Instant::now();
        let body = report(&app).await;
        assert!(started.elapsed() < Duration::from_secs(3), "/health took {:?}", started.elapsed());
        assert_eq!((body["status"]["readStore"].as_str(), body["status"]["subscriptions"].as_str()), (Some("ERROR"), Some("ERROR")), "{body}");
        assert_eq!(body["status"]["eventStore"], "OK", "{body}");
        let started = Instant::now();
        let answer = health_subscriptions(State(app)).await;
        assert!(started.elapsed() < Duration::from_secs(3), "/health/subscriptions took {:?}", started.elapsed());
        // An empty list with 200 would read as "no subscription runs".
        assert_eq!(answer.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = axum::body::to_bytes(answer.into_body(), 1 << 16).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["details"]["errorCode"], "STORE_UNAVAILABLE", "{body}");
        held.abort();
    }
}
