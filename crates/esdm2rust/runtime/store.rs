use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use eventsourcingdb::error::{ClientError, code};
use eventsourcingdb::request_options::{Bound, BoundType, ObserveEventsOptions, Ordering, ReadEventsOptions};
use eventsourcingdb::{Client, EventCandidate, TraceInfo};
use futures::{Stream, StreamExt};

use serde_json::{Value, json};

use crate::error::ApiError;
use crate::failure::Failure;

pub use eventsourcingdb::{Event, Precondition};

/// The ordered feed of every event after a cursor, as projections, policies and managers follow it.
pub type Feed = Pin<Box<dyn Stream<Item = Result<Event, Failure>> + Send>>;

/// The events of one subject, oldest first, plus the concurrency token: the newest event's id.
pub struct Loaded<E> {
    pub events: Vec<E>,
    pub token: Option<String>,
    /// The reactions that caused events of the subject, see `caused_by`.
    pub causations: Vec<String>,
}

#[derive(Debug)]
pub enum AppendError {
    PreconditionFailed,
    /// The store refused the subject itself, so no event was written and none ever can be.
    MalformedSubject,
    /// The app refused the write itself: an event its own readers could not decode.
    Refused(ApiError),
    Store(Box<ClientError>),
}

/// Whether the store refused a subject as malformed: a request error about the subject, not an outage.
fn is_malformed_subject(error: &ClientError) -> bool {
    match error {
        ClientError::DbApiError(error) => refuses_subject(&error.code, error.status.as_u16(), &error.description),
        _ => false,
    }
}

/// 1.3.0 answers `400` with "subject is malformed" and no code; newer servers send the code.
fn refuses_subject(code: &str, status: u16, description: &str) -> bool {
    code == code::SUBJECT_MALFORMED || (code.is_empty() && status == 400 && description.to_lowercase().contains("subject is malformed"))
}

impl From<Box<ClientError>> for ApiError {
    fn from(error: Box<ClientError>) -> Self {
        tracing::error!(?error, "event store request failed");
        let failure = classify(&error);
        Self::unavailable("event store unavailable", failure.transient).misconfigured(misconfigured(&error)).caused_by(&*error)
    }
}

/// M1 `classify`: an outage, a store that is going down or asks to slow down, or a stream it closed
/// is transient and reconnects for as long as it takes; anything else counts towards the halt.
pub fn classify(error: &ClientError) -> Failure {
    Failure { transient: transient(error), misconfigured: misconfigured(error), not_wired: false, message: crate::error::chain(error) }
}

fn transient(error: &ClientError) -> bool {
    match error {
        ClientError::IoError(error) => transport_broke(&**error),
        ClientError::ReqwestError(error) => !error.is_decode() && transport_broke(&**error),
        // The last line of a body that ended early is cut off.
        ClientError::SerdeJsonError(error) => error.is_eof(),
        ClientError::ConnectionStalled | ClientError::PingFailed => true,
        // The boot probe knew the store by its token answer, so an answer without its header now comes from a
        // proxy or gateway in between: an outage, never a setting.
        ClientError::InvalidServerHeader => true,
        ClientError::OutcomeUnknown(inner) => transient(inner),
        ClientError::DbApiError(error) => briefly_down(error.status.as_u16()) || going_down(&error.code, &error.description),
        _ => false,
    }
}

/// R6-7, by what failed: a connection refused, reset, closed or broken (an established TLS one too), or a
/// body cut short, is an outage; an answer that is not HTTP, a failed TLS handshake or certificate (bytes
/// the TLS layer refuses), or a cause chain that cannot be read, count.
fn transport_broke(error: &(dyn std::error::Error + 'static)) -> bool {
    let walk = std::panic::AssertUnwindSafe(|| {
        let mut cause = Some(error);
        for _ in 0..crate::error::MAX_CAUSES {
            let Some(current) = cause else { break };
            let io = current.downcast_ref::<std::io::Error>();
            if io.is_some_and(|io| io.kind() == std::io::ErrorKind::InvalidData) {
                return false;
            }
            if current.downcast_ref::<hyper::Error>().is_some_and(|http| http.is_parse() || http.is_parse_status()) {
                return false;
            }
            // An I/O error's source skips the error it wraps, where a TLS layer puts its own.
            let wrapped = io.and_then(std::io::Error::get_ref).map(|inner| inner as &(dyn std::error::Error + 'static));
            cause = wrapped.or_else(|| current.source());
        }
        true
    });
    std::panic::catch_unwind(walk).unwrap_or_else(|panic| {
        crate::failure::discard(panic);
        false
    })
}

/// An answer a later try gets past: the store asks to slow down, or it or a gateway in front of it failed.
fn briefly_down(status: u16) -> bool {
    status == 429 || status >= 500
}

/// The store says it shuts down, on a stream it then closes: the v2 API by code, the v1 API (no
/// codes on stream items) by the parsed error text, never by a substring of the whole answer.
fn going_down(code: &str, description: &str) -> bool {
    code == code::SERVER_SHUTTING_DOWN || (code.is_empty() && description.trim().eq_ignore_ascii_case("server is shutting down"))
}

/// A refusal of the app's own settings: the token (401, 403); no later try gets past it.
fn misconfigured(error: &ClientError) -> bool {
    match error {
        ClientError::APITokenInvalid => true,
        ClientError::OutcomeUnknown(inner) => misconfigured(inner),
        ClientError::DbApiError(error) => matches!(error.status.as_u16(), 401 | 403),
        _ => false,
    }
}

#[derive(Clone)]
pub struct Store {
    client: Arc<Client>,
    source: String,
    http: reqwest::Client,
}

/// The answer EventSourcingDB gives a valid token (every SDK's verifyApiToken reads it).
const TOKEN_VERIFIED: &str = "io.eventsourcingdb.api.api-token-verified";

/// Silence on an open request or stream for this long is a lost connection: the server sends a
/// heartbeat every second while a feed waits (1002 section 10).
const STALL: std::time::Duration = std::time::Duration::from_secs(10);

impl Store {
    pub fn new(client: Client, source: impl Into<String>) -> Self {
        Self { client: Arc::new(client), source: source.into(), http: reqwest::Client::new() }
    }

    /// The store at `url`; a request or feed that hears nothing for `STALL` ends as an outage.
    pub fn at(url: url::Url, token: impl Into<String>, source: impl Into<String>) -> Self {
        Self::new(Client::builder(url, token).stall_timeout(STALL).build(), source)
    }

    #[allow(dead_code, reason = "only consistency boundaries query the store directly")]
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// A subject the store refuses as malformed holds no event, so it loads as an unknown one.
    pub async fn load<E: DomainEvent>(&self, subject: &str) -> Result<Loaded<E>, Box<ClientError>> {
        let options = ReadEventsOptions { recursive: false, ..Default::default() };
        let mut loaded = Loaded { events: Vec::new(), token: None, causations: Vec::new() };
        let mut stream = match self.client.read_events(subject, Some(options)).await {
            Ok(stream) => stream,
            Err(error) if is_malformed_subject(&error) => return Ok(loaded),
            Err(error) => return Err(Box::new(error)),
        };
        while let Some(event) = stream.next().await {
            let event = match event {
                Ok(event) => event,
                Err(error) if loaded.token.is_none() && is_malformed_subject(&error) => return Ok(loaded),
                Err(error) => return Err(Box::new(error)),
            };
            if let Some(domain_event) = E::from_wire(event.ty(), &event.data()["payload"]) {
                loaded.events.push(domain_event);
            }
            if let Some(causation) = event.data()["nimbusMeta"]["causationid"].as_str() {
                loaded.causations.push(causation.to_owned());
            }
            loaded.token = Some(event.id().to_owned());
        }
        Ok(loaded)
    }

    /// Whether the subject holds any event yet.
    #[allow(dead_code, reason = "only creates a consistency boundary checks ask")]
    pub async fn exists(&self, subject: &str) -> Result<bool, Box<ClientError>> {
        let options = ReadEventsOptions { recursive: false, ..Default::default() };
        let mut stream = match self.client.read_events(subject, Some(options)).await {
            Ok(stream) => stream,
            Err(error) if is_malformed_subject(&error) => return Ok(false),
            Err(error) => return Err(Box::new(error)),
        };
        match stream.next().await {
            Some(Err(error)) if is_malformed_subject(&error) => Ok(false),
            Some(event) => event.map(|_| true).map_err(Box::new),
            None => Ok(false),
        }
    }

    /// `causation` names the reaction that sent the command; it is stored with every event, so a
    /// replay of the reaction can tell that its effect is already there.
    pub async fn append<E: DomainEvent>(
        &self,
        subject: &str,
        events: &[E],
        preconditions: Vec<Precondition>,
        correlation_id: &str,
        causation: Option<&str>,
    ) -> Result<(), AppendError> {
        let mut meta = json!({ "correlationid": correlation_id });
        if let Some(causation) = causation {
            meta["causationid"] = json!(causation);
        }
        let trace = crate::otel::traceparent().map(|(traceparent, state)| match state {
            Some(tracestate) => TraceInfo::WithState { traceparent, tracestate },
            None => TraceInfo::Traceparent { traceparent },
        });
        let candidates = events
            .iter()
            .map(|event| {
                let (ty, payload) = event.written().map_err(AppendError::Refused)?;
                let candidate = EventCandidate::builder()
                    .source(self.source.clone())
                    .subject(subject.to_owned())
                    .ty(ty)
                    .data(json!({ "payload": payload, "nimbusMeta": meta }));
                let candidate = match trace.clone() {
                    Some(trace) => candidate.traceinfo(trace).build(),
                    None => candidate.build(),
                };
                crate::otel::event_size(serde_json::to_vec(&candidate).map_or(0, |bytes| bytes.len()));
                Ok(candidate)
            })
            .collect::<Result<_, AppendError>>()?;
        match crate::otel::store_call("writeEvents", self.client.write_events(candidates, preconditions)).await {
            Ok(_) => Ok(()),
            Err(ClientError::DbApiError(error)) if error.code == code::PRECONDITION_VIOLATED => {
                Err(AppendError::PreconditionFailed)
            }
            Err(error) if is_malformed_subject(&error) => Err(AppendError::MalformedSubject),
            Err(error) => Err(AppendError::Store(Box::new(error))),
        }
    }

    /// One authenticated call: the store answers and takes the app's token. EventSourcingDB is known by
    /// its token answer, never by a header; the whole answer is read within STALL.
    pub async fn check(&self) -> Result<(), Failure> {
        let url = format!("{}/api/v1/verify-api-token", self.client.get_base_url().as_str().trim_end_matches('/'));
        let unreachable = |error: reqwest::Error| Failure { transient: !error.is_decode() && transport_broke(&error), ..Failure::fatal(crate::error::chain(&error)) };
        let call = async {
            let answer = self.http.post(&url).bearer_auth(self.client.get_api_token()).send().await.map_err(unreachable)?;
            let status = answer.status().as_u16();
            Ok::<_, Failure>((status, answer.bytes().await.map_err(unreachable)?))
        };
        let (status, body) = tokio::time::timeout(STALL, call).await.map_err(|_| Failure::transient(format!("the event store gave no answer within {} s", STALL.as_secs())))??;
        let misconfigured = |message: String| Failure { misconfigured: true, ..Failure::fatal(message) };
        match status {
            401 | 403 => Err(misconfigured(format!("the event store refused the API token ({status})"))),
            _ if briefly_down(status) => Err(Failure::transient(format!("the event store answered {status}"))),
            200 => {
                let ty = serde_json::from_slice::<Value>(&body).ok().and_then(|answer| answer["type"].as_str().map(str::to_owned));
                match ty.as_deref() {
                    Some(TOKEN_VERIFIED) => Ok(()),
                    _ => Err(misconfigured(format!("{url} is not an EventSourcingDB: its answer is not {TOKEN_VERIFIED}"))),
                }
            }
            _ => Err(Failure::fatal(format!("the event store refused the token check ({status})"))),
        }
    }

    /// The boot check (D4): the host resolves and the store takes the app's token. A store that is
    /// not up yet is waited for; a setting no later try gets past is `Err`, and the role exits.
    pub async fn probe(&self) -> Result<(), String> {
        let url = self.client.get_base_url();
        crate::app::resolves(url.host_str().unwrap_or_default(), url.port_or_known_default().unwrap_or(80)).await?;
        crate::app::until_up("event store", || self.check()).await
    }

    /// Every event after `after` (all of them for `None`), then each new one as it is written.
    pub async fn observe(&self, after: Option<String>) -> Result<Feed, Failure> {
        let options = ObserveEventsOptions {
            recursive: true,
            lower_bound: after.as_deref().map(|id| Bound { bound_type: BoundType::Exclusive, id }),
            from_latest_event: None,
        };
        let stream = self.client.observe_events("/", Some(options)).await.map_err(|e| classify(&e))?;
        Ok(Box::pin(stream.map(|event| event.map_err(|e| classify(&e)))))
    }

    /// M1 `head`: the id of the newest event in the store, where a subscription that starts at the end begins.
    pub async fn head(&self) -> Result<Option<String>, String> {
        let options = ReadEventsOptions { recursive: true, order: Some(Ordering::Antichronological), ..Default::default() };
        let mut stream = self.client.read_events("/", Some(options)).await.map_err(|e| e.to_string())?;
        match stream.next().await {
            Some(event) => Ok(Some(event.map_err(|e| e.to_string())?.id().to_owned())),
            None => Ok(None),
        }
    }

    /// M1 `query`: the events an EventQL `selector` finds, oldest first, as `(type, payload)`.
    #[allow(dead_code, reason = "only a consistency boundary reads by a selector")]
    pub async fn query(&self, selector: &str) -> Result<Vec<(String, Value)>, Box<ClientError>> {
        let query = format!("FROM e IN events WHERE {selector} PROJECT INTO e");
        let mut stream = self.client.run_eventql_query(&query).await.map_err(Box::new)?;
        let mut rows = Vec::new();
        while let Some(row) = stream.next().await {
            let row = row.map_err(Box::new)?;
            let id = row["id"].as_str().and_then(|i| i.parse::<i64>().ok()).unwrap_or_default();
            let ty = row["type"].as_str().unwrap_or_default().to_owned();
            rows.push((id, ty, row["data"]["payload"].clone()));
        }
        rows.sort_by_key(|(id, _, _)| *id);
        Ok(rows.into_iter().map(|(_, ty, data)| (ty, data)).collect())
    }

    /// The newest `count` events, newest first, each with its per-subject playhead. ESDB keeps
    /// none, so the store is read from the start and the count per subject stands in for it.
    pub async fn recent(&self, count: usize) -> Result<Vec<(Event, u64)>, Box<ClientError>> {
        let options = ReadEventsOptions { recursive: true, order: Some(Ordering::Antichronological), ..Default::default() };
        let mut stream = self.client.read_events("/", Some(options)).await.map_err(Box::new)?;
        let mut newest = Vec::with_capacity(count);
        while newest.len() < count {
            match stream.next().await {
                Some(event) => newest.push(event.map_err(Box::new)?),
                None => break,
            }
        }
        drop(stream);
        // A playhead counts the subject's own events up to the newest one shown, never the whole log.
        let mut playheads: HashMap<String, u64> = HashMap::new();
        for event in &newest {
            if playheads.contains_key(event.subject()) {
                continue;
            }
            let upper_bound = Some(Bound { bound_type: BoundType::Inclusive, id: event.id() });
            let options = ReadEventsOptions { recursive: false, upper_bound, ..Default::default() };
            let mut own = self.client.read_events(event.subject(), Some(options)).await.map_err(Box::new)?;
            let mut playhead = 0;
            while let Some(read) = own.next().await {
                read.map_err(Box::new)?;
                playhead += 1;
            }
            playheads.insert(event.subject().to_owned(), playhead);
        }
        Ok(newest
            .into_iter()
            .map(|event| {
                let playhead = playheads.get_mut(event.subject()).expect("counted above");
                let at = *playhead;
                *playhead = playhead.saturating_sub(1);
                (event, at)
            })
            .collect())
    }
}

/// The precondition that guards a write after `load`: the subject must still be where it was read.
pub fn unchanged_since(subject: &str, token: Option<&str>) -> Precondition {
    match token {
        Some(id) => Precondition::is_subject_on_event_id(subject, id, None),
        None => Precondition::is_subject_pristine(subject, None),
    }
}

impl AppendError {
    /// A lost precondition on a create means the subject exists; on a mutate it means a race.
    pub fn into_api(self, on_precondition: impl FnOnce() -> ApiError) -> ApiError {
        match self {
            Self::PreconditionFailed => on_precondition(),
            Self::MalformedSubject => ApiError::bad_request("the id cannot name an event-store subject"),
            Self::Refused(error) => error,
            Self::Store(error) => error.into(),
        }
    }
}

/// The store the live tests run against, when `STORE_TEST_ESDB_URL` names one.
#[cfg(test)]
pub async fn test_store() -> Option<Store> {
    let url = std::env::var("STORE_TEST_ESDB_URL").ok()?;
    let token = std::env::var("STORE_TEST_ESDB_TOKEN").unwrap_or_else(|_| "secret".into());
    Some(Store::at(url.parse().expect("a valid URL"), token, "https://esdm.io/test"))
}

/// An event as the feed hands it out, built without a server.
#[cfg(test)]
#[allow(dead_code, reason = "only an app with policies tests its lanes")]
pub fn test_event(position: i64, subject: &str, ty: &str, payload: serde_json::Value) -> Event {
    test_event_from(position, subject, ty, payload, "")
}

/// A test event that carries the correlation id of the request it came from.
#[cfg(test)]
#[allow(dead_code, reason = "only an app with policies replays an event")]
pub fn test_event_from(position: i64, subject: &str, ty: &str, payload: serde_json::Value, correlation_id: &str) -> Event {
    let event = json!({
        "data": { "payload": payload, "nimbusMeta": { "correlationid": correlation_id } },
        "datacontenttype": "application/json",
        "hash": "",
        "id": position.to_string(),
        "predecessorhash": "",
        "source": "https://esdm.io/test",
        "specversion": "1.0",
        "subject": subject,
        "time": "2026-01-01T00:00:00Z",
        "type": ty,
    });
    serde_json::from_str(&event.to_string()).expect("a test event reads like a stored one")
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::StreamExt;
    use serde::{Deserialize, Serialize};

    use super::{AppendError, DomainEvent, STALL, Store, briefly_down, classify, going_down, misconfigured, refuses_subject, transient, transport_broke, unchanged_since};
    use crate::error::ApiError;

    #[tokio::test]
    async fn a_failure_names_the_root_cause_under_the_client_error() {
        let client = eventsourcingdb::Client::new("http://127.0.0.1:9".parse().unwrap(), "secret");
        let failure = classify(&client.ping().await.expect_err("nothing listens on port 9"));
        assert!(failure.transient);
        assert!(failure.message.to_lowercase().contains("refused"), "{}", failure.message);
    }

    // The store answers a ping without a token, so only a call that needs one shows a wrong token.
    #[tokio::test]
    async fn health_shows_an_event_store_that_refuses_the_token_as_error() {
        let (Some(store), Ok(mongo)) = (super::test_store().await, std::env::var("STORE_TEST_MONGODB_URL")) else { return };
        let url = store.client.get_base_url().clone();
        let refused = Store::at(url, "not-the-token-of-this-store-0123456789abcdef".to_owned(), "https://esdm.io/test");
        let db = mongodb::Client::with_uri_str(&mongo).await.unwrap().database(&format!("health_test_{}", uuid::Uuid::new_v4().simple()));
        let subscriptions = crate::registry::Registry::mongo(db.clone(), Vec::new(), Vec::new());
        let ok = crate::health::report(&crate::AppState { store, db: db.clone(), subscriptions: subscriptions.clone() }).await;
        assert_eq!(ok["status"]["eventStore"], "OK", "{ok}");
        let body = crate::health::report(&crate::AppState { store: refused, db: db.clone(), subscriptions }).await;
        assert_eq!(body["status"]["eventStore"], "ERROR", "{body}");
        db.drop().await.unwrap();
    }

    /// A stand-in server that answers every request with `status` and `body`, and no `Server` header.
    async fn answering(status: u16, body: &'static str) -> String {
        let answer = move || async move { (axum::http::StatusCode::from_u16(status).unwrap(), body) };
        let app = axum::Router::new().fallback(answer);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        url
    }

    // EventSourcingDB is known by the answer to its token, never by a header: a proxy's 503 is an outage,
    // a stranger's 200 a configuration error, the real token answer passes even without the header.
    #[tokio::test]
    async fn the_event_store_is_known_by_its_token_answer_never_by_a_header() {
        let proxy = connect(&answering(503, "Service Unavailable").await);
        let probed = proxy.check().await.expect_err("a proxy without its store is no store");
        assert!(probed.transient && !probed.misconfigured, "{probed:?}");
        let call = proxy.load::<Probe>("/probe/a").await.err().expect("a proxy without its store fails the call");
        let failure = classify(&call);
        assert!(failure.transient && !failure.misconfigured, "a proxy's 503 is an outage: {failure:?}");
        let stranger = connect(&answering(200, "ok").await).check().await.expect_err("a stranger is not an EventSourcingDB");
        assert!(stranger.misconfigured, "{stranger:?}");
        let verified = r#"{"specversion":"1.0","id":"0","time":"2026-12-02T00:00:00Z","source":"https://www.eventsourcingdb.io","subject":"/api/verify-api-token","type":"io.eventsourcingdb.api.api-token-verified","datacontenttype":"application/json","data":{}}"#;
        connect(&answering(200, verified).await).check().await.expect("the token answer of the store passes without its header");
        assert!(connect(&answering(401, "").await).check().await.expect_err("a refused token").misconfigured);
        let Some(store) = super::test_store().await else { return };
        store.check().await.expect("the real EventSourcingDB takes its token");
        let wrong = Store::at(store.client.get_base_url().clone(), "not-the-token-of-this-store-0123456789abcdef".to_owned(), "https://esdm.io/test");
        assert!(wrong.check().await.expect_err("a wrong token").misconfigured);
    }

    #[test]
    fn only_the_malformed_subject_refusal_counts_as_an_unknown_id() {
        assert!(refuses_subject("", 400, "subject is malformed"));
        assert!(refuses_subject(eventsourcingdb::error::code::SUBJECT_MALFORMED, 400, "whatever"));
        // Mapping every 400 would hide a malformed event type or source as an unknown id.
        assert!(!refuses_subject("", 400, "event type is malformed"));
        assert!(!refuses_subject(eventsourcingdb::error::code::SOURCE_MALFORMED, 400, "source is malformed"));
        // An outage must stay an error, never an empty stream.
        assert!(!refuses_subject("", 500, "subject is malformed"));
        assert!(!refuses_subject("", 503, "service unavailable"));
    }

    #[test]
    fn an_unreachable_store_is_transient_but_a_refused_request_is_not() {
        use eventsourcingdb::error::ClientError;
        let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
        assert!(transient(&ClientError::IoError(std::sync::Arc::new(refused))));
        assert!(transient(&ClientError::ConnectionStalled));
        // Retrying a malformed event type without limit would stall the subscription for good.
        assert!(!transient(&ClientError::InvalidEventType));
        assert!(!transient(&ClientError::APITokenInvalid) && misconfigured(&ClientError::APITokenInvalid));
    }

    #[test]
    fn a_feed_breaks_for_good_only_when_no_later_try_can_get_past_it() {
        use eventsourcingdb::error::ClientError;
        assert!(classify(&ClientError::ConnectionStalled).transient);
        // Every broken feed once counted as a lost connection, so a refused token reconnected without end.
        assert!(!classify(&ClientError::APITokenInvalid).transient);
        assert!(!classify(&ClientError::InvalidResponseType("text/html".into())).transient);
        // A store that asks to slow down or answers a server error (nimbus: unreachable) must not count towards a halt.
        assert_eq!([429, 500, 501, 502, 503, 504, 401, 400].map(briefly_down), [true, true, true, true, true, true, false, false]);
    }

    #[test]
    fn a_store_that_shuts_down_is_an_outage_by_its_parsed_error_never_by_a_substring() {
        // The v2 stream item carries the code, the v1 item only its text; both are a restart, not a failure.
        assert!(going_down(eventsourcingdb::error::code::SERVER_SHUTTING_DOWN, "whatever"));
        assert!(going_down("", "server is shutting down"));
        // A real refusal that mentions shutting down in passing is still a refusal.
        assert!(!going_down(eventsourcingdb::error::code::EVENT_SCHEMA_VIOLATED, "server is shutting down"));
        assert!(!going_down("", "subject is malformed: server is shutting down"));
    }

    #[tokio::test]
    async fn a_store_that_is_not_there_counts_as_unreachable() {
        let client = eventsourcingdb::Client::new("http://127.0.0.1:9".parse().unwrap(), "secret");
        let error = client.ping().await.unwrap_err();
        assert!(transient(&error), "{error:?}");
        assert!(crate::error::ApiError::from(Box::new(error)).is_transient());
    }

    /// A proxy in front of the live store that stops passing bytes once `paused` is set, like a paused container.
    async fn pausable(upstream: &str) -> (String, Arc<std::sync::atomic::AtomicBool>) {
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local = format!("http://{}", listener.local_addr().unwrap());
        let target = url::Url::parse(upstream).unwrap();
        let target = format!("{}:{}", target.host_str().unwrap(), target.port_or_known_default().unwrap());
        let paused = Arc::new(AtomicBool::new(false));
        let flag = paused.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(server) = tokio::net::TcpStream::connect(&target).await else { continue };
                let (mut client_in, mut client_out) = client.into_split();
                let (mut server_in, mut server_out) = server.into_split();
                let up = flag.clone();
                tokio::spawn(async move {
                    let mut buffer = vec![0; 16384];
                    while let Ok(n) = client_in.read(&mut buffer).await {
                        if n == 0 || up.load(Ordering::SeqCst) || server_out.write_all(&buffer[..n]).await.is_err() {
                            break;
                        }
                    }
                    std::future::pending::<()>().await;
                });
                let down = flag.clone();
                tokio::spawn(async move {
                    let mut buffer = vec![0; 16384];
                    while let Ok(n) = server_in.read(&mut buffer).await {
                        if n == 0 || down.load(Ordering::SeqCst) || client_out.write_all(&buffer[..n]).await.is_err() {
                            break;
                        }
                    }
                    // Held open and silent, as a paused server keeps its connections.
                    std::future::pending::<()>().await;
                });
            }
        });
        (local, paused)
    }

    // R6-7: classified by what failed, the transport, never by the client's error variant alone.
    #[tokio::test]
    async fn a_transport_failure_is_an_outage_but_a_protocol_violation_counts() {
        use eventsourcingdb::error::ClientError;
        use std::io::{Error, ErrorKind};
        for kind in [ErrorKind::ConnectionRefused, ErrorKind::ConnectionReset, ErrorKind::ConnectionAborted, ErrorKind::BrokenPipe, ErrorKind::UnexpectedEof, ErrorKind::Other] {
            assert!(transient(&ClientError::IoError(Arc::new(Error::from(kind)))), "{kind:?}");
        }
        assert!(!transient(&ClientError::IoError(Arc::new(Error::new(ErrorKind::InvalidData, "stream did not contain valid UTF-8")))));
        let cut = serde_json::from_str::<serde_json::Value>(r#"{"type":"event","payl"#).unwrap_err();
        assert!(transient(&ClientError::SerdeJsonError(Arc::new(cut))), "a line cut off by a body that ended early");
        let garbled = serde_json::from_str::<serde_json::Value>(r#"{"type": event}"#).unwrap_err();
        assert!(!transient(&ClientError::SerdeJsonError(Arc::new(garbled))));
        // A server that answers something other than HTTP.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = [0; 4096];
                let _ = socket.read(&mut buffer).await;
                let _ = socket.write_all(b"SSH-2.0-OpenSSH_9.6\r\n\r\n").await;
            }
        });
        let error = eventsourcingdb::Client::new(url.parse().unwrap(), "secret").ping().await.unwrap_err();
        assert!(!transient(&error), "a protocol violation was retried for ever: {error:?}");
        // A TLS handshake with a server that does not speak TLS fails for good.
        let error = eventsourcingdb::Client::new(url.replace("http://", "https://").parse().unwrap(), "secret").ping().await.unwrap_err();
        assert!(!transient(&error), "a failed TLS handshake was retried for ever: {error:?}");
    }

    /// One link of a cause chain, over the next one.
    #[derive(Debug)]
    struct Link(&'static str, Option<Box<dyn std::error::Error + Send + Sync>>);

    impl std::fmt::Display for Link {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for Link {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            assert_ne!(self.0, "unreadable", "no cause");
            self.1.as_deref().map(|e| e as _)
        }
    }

    // R6-7: a peer that closes or resets an established TLS connection is a transport close; only a failed
    // handshake or certificate counts, and so does a chain that cannot be read.
    #[test]
    fn a_tls_connection_closed_by_its_peer_is_an_outage_but_a_failed_handshake_or_an_unreadable_chain_counts() {
        use std::io::{Error, ErrorKind};
        let over = |io: Error| Link("error sending request", Some(Box::new(Link("client error (SendRequest)", Some(Box::new(io))))));
        let closed = Error::new(ErrorKind::UnexpectedEof, "peer closed connection without sending TLS close_notify");
        assert!(transport_broke(&over(closed)));
        assert!(transport_broke(&over(Error::new(ErrorKind::ConnectionReset, "connection reset by peer"))));
        assert!(!transport_broke(&over(Error::new(ErrorKind::InvalidData, "invalid peer certificate: UnknownIssuer"))));
        assert!(!transport_broke(&over(Error::new(ErrorKind::InvalidData, "peer is incompatible: SupportedVersionsExtensionRequired"))));
        let unreadable = Link("error sending request", Some(Box::new(Link("unreadable", Some(Box::new(Error::from(ErrorKind::ConnectionReset)))))));
        assert_eq!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| transport_broke(&unreadable))).ok(), Some(false), "an unreadable chain is judged fatal, never retried");
    }

    /// A proxy in front of the live store that breaks its first three feed requests: the connection closes
    /// before the answer, then breaks mid-body, then the body ends cleanly in the middle of a line.
    async fn breaking_feeds(upstream: &str) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let local = format!("http://{}", listener.local_addr().unwrap());
        let target = url::Url::parse(upstream).unwrap();
        let target = format!("{}:{}", target.host_str().unwrap(), target.port_or_known_default().unwrap());
        let opened = Arc::new(AtomicUsize::new(0));
        let count = opened.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (target, count) = (target.clone(), count.clone());
                tokio::spawn(async move {
                    let Ok(server) = tokio::net::TcpStream::connect(&target).await else { return };
                    let (mut client_in, client_out) = client.into_split();
                    let (mut server_in, mut server_out) = server.into_split();
                    let client_out = Arc::new(tokio::sync::Mutex::new(client_out));
                    let detached = Arc::new(AtomicBool::new(false));
                    let back = {
                        let (out, detached) = (client_out.clone(), detached.clone());
                        tokio::spawn(async move {
                            let mut buffer = vec![0; 65536];
                            while let Ok(n) = server_in.read(&mut buffer).await {
                                let mut out = out.lock().await;
                                if n == 0 || detached.load(Ordering::SeqCst) || out.write_all(&buffer[..n]).await.is_err() {
                                    break;
                                }
                            }
                        })
                    };
                    let mut buffer = vec![0; 65536];
                    loop {
                        let Ok(n) = client_in.read(&mut buffer).await else { return };
                        if n == 0 {
                            return;
                        }
                        let mut request = buffer[..n].to_vec();
                        let fault = String::from_utf8_lossy(&request).contains("observe-events").then(|| count.fetch_add(1, Ordering::SeqCst)).filter(|f| *f < 3);
                        let Some(fault) = fault else {
                            if server_out.write_all(&request).await.is_err() {
                                return;
                            }
                            continue;
                        };
                        detached.store(true, Ordering::SeqCst);
                        back.abort();
                        let mut client = client_out.lock().await;
                        if fault == 0 {
                            return;
                        }
                        while !whole(&request) {
                            let Ok(n) = client_in.read(&mut buffer).await else { return };
                            if n == 0 {
                                return;
                            }
                            request.extend_from_slice(&buffer[..n]);
                        }
                        let Ok(mut fresh) = tokio::net::TcpStream::connect(&target).await else { return };
                        let _ = fresh.write_all(&request).await;
                        let (head, chunk) = first_chunk(&mut fresh).await;
                        let half = &chunk[..chunk.len() / 2];
                        let answer = if fault == 1 {
                            [head.as_bytes(), format!("{:x}\r\n", chunk.len()).as_bytes(), half].concat()
                        } else {
                            let head = head.replace("Transfer-Encoding: chunked\r\n", &format!("Content-Length: {}\r\n", half.len()));
                            [head.as_bytes(), half].concat()
                        };
                        let _ = client.write_all(&answer).await;
                        let _ = client.flush().await;
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        return;
                    }
                });
            }
        });
        (local, opened)
    }

    /// Whether a request's head and its `Content-Length` body have all arrived.
    fn whole(request: &[u8]) -> bool {
        let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") else { return false };
        let head = String::from_utf8_lossy(&request[..end]).to_lowercase();
        let length = head.lines().find_map(|l| l.strip_prefix("content-length:")).and_then(|v| v.trim().parse::<usize>().ok()).unwrap_or(0);
        request.len() >= end + 4 + length
    }

    /// Reads an answer's head and its first chunk of body.
    async fn first_chunk(server: &mut tokio::net::TcpStream) -> (String, Vec<u8>) {
        use tokio::io::AsyncReadExt;
        let mut seen = Vec::new();
        let mut buffer = [0; 4096];
        loop {
            let n = server.read(&mut buffer).await.unwrap();
            assert!(n > 0, "the store closed the feed");
            seen.extend_from_slice(&buffer[..n]);
            let Some(end) = seen.windows(4).position(|w| w == b"\r\n\r\n") else { continue };
            let (head, body) = seen.split_at(end + 4);
            let Some(line) = body.windows(2).position(|w| w == b"\r\n") else { continue };
            let size = usize::from_str_radix(std::str::from_utf8(&body[..line]).unwrap().trim(), 16).unwrap();
            if body.len() >= line + 2 + size {
                return (String::from_utf8_lossy(head).into_owned(), body[line + 2..line + 2 + size].to_vec());
            }
        }
    }

    /// A subscription that only records the events of the feed it follows.
    struct Follower {
        store: Store,
        seen: std::sync::Mutex<Vec<String>>,
        cursor: std::sync::Mutex<Option<String>>,
    }

    impl crate::subscription::Subscription for Follower {
        type Event = super::Event;

        fn position(event: &super::Event) -> (String, String) {
            (event.id().to_owned(), event.ty().to_owned())
        }
        async fn cursor(&self) -> Result<Option<String>, crate::failure::Failure> {
            Ok(self.cursor.lock().unwrap().clone())
        }
        async fn feed(&self, after: Option<String>) -> Result<futures::stream::BoxStream<'static, Result<super::Event, crate::failure::Failure>>, crate::failure::Failure> {
            Ok(self.store.observe(after).await?.boxed())
        }
        fn key(&self, event: &super::Event) -> Option<String> {
            Some(event.subject().to_owned())
        }
        async fn handle(&self, event: &super::Event) -> Result<(), crate::failure::Failure> {
            self.seen.lock().unwrap().push(event.subject().to_owned());
            Ok(())
        }
        async fn save(&self, position: &str) -> Result<(), crate::failure::Failure> {
            *self.cursor.lock().unwrap() = Some(position.to_owned());
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_feed_broken_before_its_answer_and_twice_mid_body_is_retried_and_counts_nothing() {
        let (Some(store), Ok(url)) = (super::test_store().await, std::env::var("STORE_TEST_ESDB_URL")) else { return };
        let token = std::env::var("STORE_TEST_ESDB_TOKEN").unwrap_or_else(|_| "secret".into());
        let subject = format!("/probe/feed-{}", uuid::Uuid::new_v4().simple());
        store.append(&subject, &[Probe::Hit { key: "before".into() }], vec![], "c", None).await.unwrap();
        let head = store.head().await.unwrap();
        let (proxy, broken) = breaking_feeds(&url).await;
        let follower = Arc::new(Follower { store: Store::at(proxy.parse().unwrap(), token, "https://esdm.io/test"), seen: Default::default(), cursor: std::sync::Mutex::new(head.clone()) });
        let registry = crate::registry::Registry::memory();
        let pace = crate::failure::Pace { first: std::time::Duration::from_millis(5), max: std::time::Duration::from_millis(20) };
        let run = tokio::spawn(crate::subscription::run(registry.clone(), "feed-faults".to_owned(), pace, Arc::default(), follower.clone()));
        let started = std::time::Instant::now();
        while broken.load(std::sync::atomic::Ordering::SeqCst) < 4 && started.elapsed() < std::time::Duration::from_secs(20) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(broken.load(std::sync::atomic::Ordering::SeqCst) >= 4, "the feed was not opened again after its three breaks");
        // Before any event arrives: a counted read failure would keep the subscription retrying until one does.
        let status = loop {
            let statuses = registry.statuses().await.unwrap();
            let status = statuses.into_iter().find(|s| s["id"] == "feed-faults").expect("the subscription is registered");
            if status["state"] == "running" || started.elapsed() > std::time::Duration::from_secs(25) {
                break status;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        let slot = crate::registry::Slot::read(head.as_deref());
        let counted = registry.failures_of("feed-faults", &slot);
        store.append(&subject, &[Probe::Hit { key: "after".into() }], vec![], "c", None).await.unwrap();
        while !follower.seen.lock().unwrap().contains(&subject) && started.elapsed() < std::time::Duration::from_secs(30) {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        run.abort();
        assert_eq!((&status["state"], &status["attempts"], counted), (&serde_json::json!("running"), &serde_json::json!(0), 0), "a transport failure was counted: {status}");
        assert!(follower.seen.lock().unwrap().contains(&subject), "the feed never came back");
    }

    #[tokio::test]
    async fn a_feed_on_a_silent_stream_ends_as_an_outage_within_the_stall_bound() {
        let Ok(url) = std::env::var("STORE_TEST_ESDB_URL") else { return };
        let token = std::env::var("STORE_TEST_ESDB_TOKEN").unwrap_or_else(|_| "secret".into());
        let (proxy, paused) = pausable(&url).await;
        let store = Store::at(proxy.parse().unwrap(), token, "https://esdm.io/test");
        let head = store.head().await.unwrap();
        let mut feed = store.observe(head).await.expect("the feed opens");
        // Heartbeats keep a feed without events open past the bound; events other tests write may pass.
        let quiet_until = tokio::time::Instant::now() + STALL + std::time::Duration::from_secs(2);
        while let Ok(item) = tokio::time::timeout_at(quiet_until, feed.next()).await {
            assert!(matches!(item, Some(Ok(_))), "a quiet feed ended: {:?}", item.map(|r| r.map(|e| e.id().to_owned())));
        }
        paused.store(true, std::sync::atomic::Ordering::SeqCst);
        let started = std::time::Instant::now();
        let failure = loop {
            match tokio::time::timeout(STALL + std::time::Duration::from_secs(5), feed.next()).await.expect("the feed waited past the stall bound") {
                Some(Ok(_)) => continue,
                Some(Err(failure)) => break failure,
                None => panic!("a stalled feed must not end quietly"),
            }
        };
        assert!(failure.transient, "a stalled stream counted: {}", failure.message);
        assert!(started.elapsed() <= STALL + std::time::Duration::from_secs(3), "ended after {:?}", started.elapsed());
    }

    #[derive(Serialize, Deserialize)]
    #[serde(tag = "type", content = "payload")]
    enum Probe {
        #[serde(rename = "io.esdm.test.probe.hit")]
        Hit { key: String },
    }

    impl DomainEvent for Probe {}

    fn connect(url: &str) -> Store {
        Store::new(eventsourcingdb::Client::new(url.parse().expect("a valid URL"), "secret"), "https://esdm.io/test")
    }

    #[derive(Serialize, Deserialize)]
    #[serde(tag = "type", content = "payload")]
    enum Schemed {
        #[serde(rename = "io.esdm.test.probe.schemed")]
        Hit { key: String },
    }

    impl DomainEvent for Schemed {}

    /// Both 409 answers of the store: a lost race is retried, a schema refusal counts and never is.
    #[tokio::test]
    async fn a_409_is_told_by_its_parsed_error_a_lost_race_from_a_schema_refusal() {
        let Some(store) = super::test_store().await else { return };
        let subject = format!("/probe/conflict-{}", uuid::Uuid::new_v4().simple());
        let hit = [Probe::Hit { key: "k".into() }];
        store.append(&subject, &hit, vec![unchanged_since(&subject, None)], "c", None).await.unwrap();
        let lost = store.append(&subject, &hit, vec![unchanged_since(&subject, None)], "c", None).await.unwrap_err();
        assert!(matches!(lost, AppendError::PreconditionFailed), "{lost:?}");
        let schema = serde_json::json!({ "type": "object", "properties": { "payload": { "type": "object", "properties": { "key": { "type": "integer" } } } } });
        // Registered once per store; a second run finds it there.
        let _ = store.client().register_event_schema("io.esdm.test.probe.schemed", &schema).await;
        let refused = store.append(&subject, &[Schemed::Hit { key: "not a number".into() }], Vec::new(), "c", None).await.unwrap_err();
        let AppendError::Store(error) = refused else { panic!("a schema refusal is no lost race: {refused:?}") };
        assert!(!classify(&error).transient, "a schema refusal is retried for ever: {error:?}");
        let answer = ApiError::from(error);
        assert!(!answer.is_transient() && !answer.is_misconfigured(), "{answer:?}");
        // The halt record names the refusal under the store's wrapper, not only "event store unavailable".
        let halt = crate::failure::Failure::from(answer).message;
        assert!(halt.to_lowercase().contains("schema"), "{halt}");
    }

    #[tokio::test]
    async fn the_newest_events_carry_their_subjects_playheads_without_reading_the_whole_log() {
        let Some(store) = super::test_store().await else { return };
        let tag = uuid::Uuid::new_v4().simple().to_string();
        let (a, b) = (format!("/probe/recent-{tag}/a"), format!("/probe/recent-{tag}/b"));
        for subject in [&a, &b, &a] {
            store.append(subject, &[Probe::Hit { key: "k".into() }], Vec::new(), "c", None).await.unwrap();
        }
        let newest = store.recent(50).await.unwrap();
        let seen: Vec<(&str, u64)> = newest.iter().filter(|(e, _)| e.subject().contains(&tag)).map(|(e, p)| (e.subject(), *p)).collect();
        assert_eq!(seen, [(a.as_str(), 2), (b.as_str(), 1), (a.as_str(), 1)]);
    }

    // Runs with `STORE_TEST_ESDB_URL=http://localhost:<port> cargo test`, against EventSourcingDB 1.3.0 or newer.
    #[tokio::test]
    async fn a_malformed_subject_loads_empty_and_refuses_a_create_but_an_outage_stays_an_error() {
        let Some(store) = super::test_store().await else { return };
        for subject in ["/probe/bad$.~:@ü", "/probe/a/b/../c"] {
            let loaded = store.load::<Probe>(subject).await.unwrap_or_else(|e| panic!("{subject}: {e:?}"));
            assert!(loaded.events.is_empty() && loaded.token.is_none(), "{subject}");
            assert!(!store.exists(subject).await.unwrap(), "{subject}");
            let events = [Probe::Hit { key: "k".into() }];
            let refused = store.append(subject, &events, vec![unchanged_since(subject, None)], "c", None).await;
            assert!(matches!(refused, Err(AppendError::MalformedSubject)), "{subject}: {refused:?}");
        }
        // A store that is not there must not look like an unknown id.
        assert!(connect("http://127.0.0.1:9").load::<Probe>("/probe/bad$.~:@ü").await.is_err());
    }
}
