use std::collections::{HashMap, VecDeque};

use axum::Router;
use axum::extract::State;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use eventsourcingdb::request_options::ReadEventsOptions;
use futures::StreamExt;
use serde_json::{Value, json};

use crate::AppState;
use crate::error::ApiError;

const WINDOW: usize = 50;
const CATALOG: &str = include_str!("../catalog.json");
const BPMN: &str = include_str!("../bpmn.xml");

/// The 0004 dev contract for an external domain console. Never expose it in production.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/_dev/catalog", get(|| async { ([(header::CONTENT_TYPE, "application/json")], CATALOG) }))
        .route("/_dev/bpmn", get(|| async { ([(header::CONTENT_TYPE, "application/xml")], BPMN) }))
        .route("/_dev/events", get(events))
}

/// The newest events in the uniform 0004 row shape, newest first.
async fn events(State(app): State<AppState>) -> Result<impl IntoResponse, ApiError> {
    let options = ReadEventsOptions { recursive: true, ..Default::default() };
    let mut stream = app.store.client().read_events("/", Some(options)).await.map_err(Box::new)?;
    // Reading from the start lets the per-subject count stand in for the playhead ESDB lacks.
    let mut playheads: HashMap<String, u64> = HashMap::new();
    let mut window = VecDeque::with_capacity(WINDOW + 1);
    while let Some(event) = stream.next().await {
        let event = event.map_err(Box::new)?;
        let playhead = playheads.entry(event.subject().to_owned()).or_default();
        *playhead += 1;
        let segments: Vec<&str> = event.subject().split('/').collect();
        window.push_back(json!({
            "id": event.id(),
            "aggregate": segments.get(1).copied().unwrap_or_default(),
            "aggregate_id": segments.last().copied().unwrap_or_default(),
            "playhead": *playhead,
            "event": event.ty(),
            "payload": event.data().get("payload").cloned().unwrap_or(Value::Null),
            "recorded_on": event.time().to_rfc3339(),
        }));
        if window.len() > WINDOW {
            window.pop_front();
        }
    }
    Ok(axum::Json(window.into_iter().rev().collect::<Vec<_>>()))
}
