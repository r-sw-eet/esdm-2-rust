//! What the tests know of an app on EventSourcingDB.

use crate::Settings;
use crate::kit::{Container, env};

pub async fn event_store(_: &str) -> (String, String, Option<Container>) {
    let (container, url) = Container::eventsourcingdb().await;
    (url, env("ESDM_IT_ESDB_TOKEN"), Some(container))
}

pub fn settings(url: String, token: String, mongo_url: String, mongo_db: String) -> Settings {
    Settings { esdb_url: url, esdb_token: token, source: "https://it".to_owned(), mongo_url, mongo_db }
}

/// Where the event store of the settings listens.
pub fn event_store_url(settings: &mut Settings) -> &mut String {
    &mut settings.esdb_url
}

/// The variables the app reads the settings from.
pub fn env_of(settings: &Settings) -> Vec<(&'static str, String)> {
    vec![
        ("ESDB_URL", settings.esdb_url.clone()),
        ("ESDB_API_TOKEN", settings.esdb_token.clone()),
        ("EVENT_SOURCE", settings.source.clone()),
        ("MONGO_URL", settings.mongo_url.clone()),
        ("MONGO_DB", settings.mongo_db.clone()),
    ]
}

/// What the app makes of the driver's error for a failure of the vectors; nothing for one that only the other store has.
pub async fn store_failure(input: &serde_json::Value) -> Option<crate::failure::Failure> {
    use crate::standin::{End, Reply, StandIn, refused};
    let reply = match (input["source"].as_str()?, input["failure"].as_str()) {
        ("eventsourcingdb", _) => match input["code"].as_str() {
            // Every code comes in an answer 200.
            Some(code) => refused(code, "refused"),
            None => Reply::new(input["status"].as_u64()? as u16, input["body"].as_str()?),
        },
        ("transport", Some("malformed-http")) => Reply::raw("NOT HTTP AT ALL\r\n\r\n"),
        ("transport", Some("body-ends-early")) => Reply::new(200, "").ends(End::Broken),
        // The alert with which a server refuses the version of TLS.
        ("transport", Some("tls-version")) => Reply::raw("\x15\x03\x03\x00\x02\x02\x46"),
        ("transport", Some("tls-handshake")) => Reply::new(400, ""),
        ("transport", Some("timeout")) => Reply::none(End::Open),
        ("transport", _) => Reply::none(End::Broken),
        _ => return None,
    };
    let answer = move |_: &crate::standin::Asked| reply.clone();
    let server = match input["failure"].as_str() {
        Some("tls-closed-by-peer") => StandIn::with_tls("", answer).await,
        Some("tls-certificate") => StandIn::with_tls("other-", answer).await,
        _ => StandIn::new(answer).await,
    };
    let url = match input["failure"].as_str() {
        Some("connection-refused") => "http://127.0.0.1:1".to_owned(),
        Some("tls-handshake" | "tls-version") => server.url.replace("http:", "https:"),
        _ => server.url.clone(),
    };
    if let Some(broken @ ("connection-reset" | "broken-pipe")) = input["failure"].as_str() {
        let kind = if broken == "broken-pipe" { std::io::ErrorKind::BrokenPipe } else { std::io::ErrorKind::ConnectionReset };
        return Some(crate::failure::Failure::of(&eventsourcingdb::error::ClientError::IoError(std::sync::Arc::new(kind.into()))));
    }
    let store = crate::store::Store::at(url.parse().expect("a URL"), "token", "https://it");
    let lost = || crate::error::ApiError::concurrency_conflict("probe");
    let refused = crate::kit::store_fact(&store, "/row/1", crate::kit::fact("test.row.a", serde_json::json!({})), Vec::new()).await.expect_err("a failure");
    Some(refused.into_api(lost).into())
}

/// The driver's error for this SQLSTATE, on the store that has one.
pub fn server_error(_: &str) -> Option<Box<dyn std::error::Error + Send + Sync>> {
    None
}

/// The app on a store whose feed the server refuses until `reads_again`.
pub async fn refusing_reads(app: &crate::kit::App) -> crate::AppState {
    use crate::standin::{Reply, StandIn};
    let server = StandIn::new(|_| Reply::new(400, "invalid request")).await;
    let store = crate::store::Store::at(server.url.parse().expect("a URL"), "token", "https://it");
    crate::AppState { store, ..app.state.clone() }
}

pub async fn reads_again(app: &crate::kit::App) -> crate::AppState {
    app.state.clone()
}

/// The app with one connection in each pool; the client of EventSourcingDB opens one per request.
pub async fn small(settings: &Settings) -> crate::AppState {
    let state = crate::stores(settings).await.expect("the stores");
    crate::kit::one_connection(state.store, settings).await
}

/// An event as the feed gives it, without a log behind it.
pub fn event_at(position: i64, ty: &str, subject: &str, payload: serde_json::Value) -> crate::store::Event {
    let hash = "0".repeat(64);
    let event = serde_json::json!({
        "specversion": "1.0", "id": position.to_string(), "time": "2026-01-01T00:00:00Z", "source": "https://it", "subject": subject, "type": ty,
        "datacontenttype": "application/json", "data": { "payload": payload, "nimbusMeta": {} }, "hash": hash, "predecessorhash": hash,
    });
    serde_json::from_value(event).expect("an event")
}

/// The constants that apply to this store.
pub fn constants() {
    assert_eq!(crate::store::STALL.as_millis(), 10_000);
}

pub async fn sources(app: &crate::kit::App) -> Vec<String> {
    app.state.store.recent(10).await.expect("the events").iter().map(|(event, _)| event.source().to_owned()).collect()
}

pub async fn hash_of(app: &crate::kit::App, position: i64) -> String {
    let events = app.state.store.recent(100).await.expect("the events");
    events.iter().find(|(event, _)| event.id() == &position.to_string()).expect("the event").0.hash().to_owned()
}

/// Behind the proxy is another, empty event store.
pub async fn restored(_: &crate::kit::App, proxy: &crate::kit::Proxy) -> Option<Container> {
    let (container, url) = Container::eventsourcingdb().await;
    proxy.leads_to(&url);
    Some(container)
}

/// A server in place of the store, which takes no event above 64 KiB: it sends events of these types, each with a text of so many characters.
pub async fn with_large(_: &crate::kit::App, types: &[(&str, Vec<usize>)]) -> crate::store::Store {
    use crate::standin::{End, Reply, StandIn};
    let hash = "0".repeat(64);
    let all = types.iter().flat_map(|(ty, sizes)| sizes.iter().enumerate().map(move |(n, size)| (ty, n, size)));
    let lines: Vec<String> = all.enumerate().map(|(position, (ty, n, size))| {
        let event = serde_json::json!({
            "specversion": "1.0", "id": position.to_string(), "time": "2026-01-01T00:00:00Z", "source": "https://it", "subject": format!("/{ty}/{n}"), "type": ty,
            "datacontenttype": "application/json", "data": { "payload": { "text": "x".repeat(*size) }, "nimbusMeta": {} }, "hash": hash, "predecessorhash": hash,
        });
        crate::standin::item("event", &event)
    }).collect();
    let body = lines.concat();
    let server = StandIn::new(move |_| Reply::new(200, &body).ends(End::Beating)).await;
    crate::store::Store::at(server.url.parse().expect("a URL"), "token", "https://it")
}
