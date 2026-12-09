use axum::Router;
use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use serde_json::{Value, json};

use crate::AppState;
use crate::error::ApiError;

const WINDOW: usize = 50;
const CATALOG: &str = include_str!("../catalog.json");
const BPMN: &str = include_str!("../bpmn.xml");

/// The console surface is on with exactly `DEV_CONSOLE=true`; it shows every event, so a deployment leaves it out.
pub fn is_on() -> bool {
    std::env::var("DEV_CONSOLE").is_ok_and(|value| value == "true")
}

/// The 1003 contract for an external domain console.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/_dev/catalog", get(dev_catalog))
        .route("/_dev/bpmn", get(dev_bpmn))
        .route("/_dev/events", get(dev_events))
}

async fn dev_catalog() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "application/json")], CATALOG)
}

async fn dev_bpmn() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "application/xml")], BPMN)
}

/// The newest events in the uniform 1003 row shape, newest first.
async fn dev_events(State(app): State<AppState>) -> Result<impl IntoResponse, ApiError> {
    let rows: Vec<Value> = app
        .store
        .recent(WINDOW)
        .await?
        .into_iter()
        .map(|(event, playhead)| {
            let segments: Vec<&str> = event.subject().split('/').collect();
            json!({
                "id": event.id(),
                "aggregate": segments.get(1).copied().unwrap_or_default(),
                "aggregate_id": segments.last().copied().unwrap_or_default(),
                "playhead": playhead,
                "event": event.ty(),
                "payload": event.data().get("payload").cloned().unwrap_or(Value::Null),
                "recorded_on": event.time().to_rfc3339(),
            })
        })
        .collect();
    Ok(axum::Json(rows))
}
