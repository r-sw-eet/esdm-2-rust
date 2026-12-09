use std::pin::Pin;
use std::sync::{Arc, PoisonError, RwLock};

use eventsourcingdb::error::{ClientError, code};
use eventsourcingdb::request_options::{Bound, BoundType, ObserveEventsOptions, Ordering, ReadEventsOptions};
use eventsourcingdb::{Client, EventCandidate, TraceInfo};
use futures::{Stream, StreamExt, TryStreamExt};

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
    /// A lost race; the text names the precondition that did not hold.
    PreconditionFailed(String),
    /// The store refused the subject itself, so no event was written and none ever can be.
    MalformedSubject,
    /// The app refused the write itself: an event its own readers could not decode.
    Refused(ApiError),
    Store(Box<ClientError>),
}

/// Whether the store answered with one of these codes: the last part of the code counts, never the text (R14-1).
fn told(answered: &str, codes: &[&str]) -> bool {
    codes.iter().any(|code| last_part(code) == last_part(answered))
}

fn last_part(code: &str) -> &str {
    code.rsplit('/').next().unwrap_or(code)
}

/// Whether the store refused a subject as malformed: a request error about the subject, not an outage.
fn is_malformed_subject(error: &ClientError) -> bool {
    matches!(error, ClientError::DbApiError(error) if told(&error.code, &[code::SUBJECT_MALFORMED]))
}

/// What the store says of an event above its limit, or of a query with such a text in it.
fn too_large(error: &ClientError) -> Option<String> {
    let ClientError::DbApiError(error) = error else { return None };
    let large = error.status.as_u16() == 413 || told(&error.code, &[code::EVENT_TOO_LARGE, code::QUERY_TOO_LONG]);
    large.then(|| format!("event is too large: {}", error.description))
}

impl From<Box<ClientError>> for ApiError {
    fn from(error: Box<ClientError>) -> Self {
        if let Some(told) = too_large(&error) {
            return Self::event_too_large(told);
        }
        tracing::error!(?error, "event store request failed");
        let failure = classify(&error);
        Self::unavailable("event store unavailable", failure.is_transient()).misconfigured(misconfigured(&error)).caused_by(&*error)
    }
}

/// M1 `classify`: an outage, a store that is going down or asks to slow down, or a stream it closed
/// is transient and reconnects for as long as it takes; anything else counts towards the halt.
pub fn classify(error: &ClientError) -> Failure {
    Failure::of_store(transient(error), misconfigured(error), crate::error::chain(error))
}

/// What the store says of one link of a cause chain, when it is an error of the store.
pub fn known(link: &(dyn std::error::Error + 'static)) -> Option<Failure> {
    link.downcast_ref::<ClientError>().map(classify)
}

fn transient(error: &ClientError) -> bool {
    match error {
        ClientError::IoError(error) => transport_broke(&**error),
        ClientError::ReqwestError(error) => transport_broke(&**error),
        // The last line of a body that ended early is cut off.
        ClientError::SerdeJsonError(error) => error.is_eof(),
        ClientError::ConnectionStalled | ClientError::PingFailed => true,
        // The boot probe knew the store by its token answer, so an answer without its header now comes from a
        // proxy or gateway in between: an outage, never a setting.
        ClientError::InvalidServerHeader => true,
        // The boot probe found the v2 API, so a server without it now is a gateway or a store that is not up yet.
        ClientError::IncompatibleServer => true,
        ClientError::OutcomeUnknown(inner) => transient(inner),
        ClientError::DbApiError(error) => {
            briefly_down(error.status.as_u16()) || takes_nothing_now(&error.code) || told(&error.code, &[code::PRECONDITION_VIOLATED])
        }
        _ => false,
    }
}

/// R6-7, by what failed: a connection refused, reset, closed or broken (an established TLS one too), or a
/// body cut short, is an outage; an answer that is not HTTP or not JSON, a failed TLS handshake or certificate (bytes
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
            if current.downcast_ref::<serde_json::Error>().is_some_and(|json| !json.is_eof()) {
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

/// R11-35: a store that takes no request or no write for now says so by a code in an answer 200.
fn takes_nothing_now(answered: &str) -> bool {
    const CODES: [&str; 6] =
        [code::SERVER_SHUTTING_DOWN, code::STORE_READ_ONLY, code::DISK_FULL, code::RESTORE_IN_PROGRESS, code::STORE_FAILED, code::INDEXES_REBUILDING];
    told(answered, &CODES)
}

/// A refusal of the settings: the token (401, 403) or the license of the store; no later try gets past it.
fn misconfigured(error: &ClientError) -> bool {
    match error {
        ClientError::APITokenInvalid => true,
        ClientError::OutcomeUnknown(inner) => misconfigured(inner),
        ClientError::DbApiError(error) => {
            matches!(error.status.as_u16(), 401 | 403) || told(&error.code, &[code::LICENSE_INVALID, code::CAPACITY_EXCEEDED])
        }
        _ => false,
    }
}

#[derive(Clone)]
pub struct Store {
    url: url::Url,
    token: String,
    client: Arc<RwLock<Arc<Client>>>,
    source: String,
    http: reqwest::Client,
}

/// The type of the event with which EventSourcingDB answers a valid token.
const TOKEN_VERIFIED: &str = "io.eventsourcingdb.api.token-verified";

/// Silence on an open request or stream for this long is a lost connection: the server sends a
/// heartbeat every second while a feed waits (1002 section 10).
pub const STALL: std::time::Duration = std::time::Duration::from_secs(10);

/// An open stream that breaks off before that is still the failure before it; a silent one ends as `STALL` first.
pub const SETTLES: std::time::Duration = std::time::Duration::from_millis(10_500);

fn connect(url: &url::Url, token: &str) -> Client {
    Client::builder(url.clone(), token).stall_timeout(STALL).build()
}

/// The API version a client found is only in its debug text; its last field, so no URL or token looks like it.
fn remembers(client: &Client, version: &str) -> bool {
    format!("{client:?}").rsplit_once("api_version").is_some_and(|(_, state)| state.contains(&format!("Known({version})")))
}

impl Store {
    /// The store at `url`; a request or feed that hears nothing for `STALL` ends as an outage.
    pub fn at(url: url::Url, token: impl Into<String>, source: impl Into<String>) -> Self {
        let token = token.into();
        let client = Arc::new(RwLock::new(Arc::new(connect(&url, &token))));
        Self { url, token, client, source: source.into(), http: reqwest::Client::new() }
    }

    /// The client, once it knows that the store has the v2 API. One that got a 404 for its ping would speak v1 until
    /// the process ends, where a lost race has no code, so a fresh one takes its place.
    async fn client(&self) -> Result<Arc<Client>, Box<ClientError>> {
        for _ in 0..2 {
            let client = self.client.read().unwrap_or_else(PoisonError::into_inner).clone();
            if remembers(&client, "V2") {
                return Ok(client);
            }
            let found = if remembers(&client, "V1") { Ok(()) } else { client.ping().await };
            if !remembers(&client, "V1") {
                return found.map(|()| client).map_err(Box::new);
            }
            let mut current = self.client.write().unwrap_or_else(PoisonError::into_inner);
            if Arc::ptr_eq(&current, &client) {
                *current = Arc::new(connect(&self.url, &self.token));
            }
        }
        Err(Box::new(ClientError::IncompatibleServer))
    }

    /// A subject the store refuses as malformed holds no event, so it loads as an unknown one.
    pub async fn load<E: DomainEvent>(&self, subject: &str) -> Result<Loaded<E>, Box<ClientError>> {
        let options = ReadEventsOptions { recursive: false, ..Default::default() };
        let mut loaded = Loaded { events: Vec::new(), token: None, causations: Vec::new() };
        let mut stream = match self.client().await?.read_events(subject, Some(options)).await {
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
        let mut stream = match self.client().await?.read_events(subject, Some(options)).await {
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
        #[cfg(test)]
        hook::append_begins(subject).await;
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
        // Heartbeats keep a slow write open, so the whole of it has an end of its own; it may be stored nonetheless.
        let write = async {
            let whole = async { self.client().await?.write_events(candidates, preconditions).await.map_err(Box::new) };
            let stalled = || Box::new(ClientError::OutcomeUnknown(Box::new(ClientError::ConnectionStalled)));
            tokio::time::timeout(STALL, whole).await.unwrap_or_else(|_| Err(stalled()))
        };
        let Err(error) = crate::otel::store_call("writeEvents", write).await else { return Ok(()) };
        match *error {
            ClientError::DbApiError(error) if told(&error.code, &[code::PRECONDITION_VIOLATED]) => Err(AppendError::PreconditionFailed(error.description)),
            error if is_malformed_subject(&error) => Err(AppendError::MalformedSubject),
            error => Err(AppendError::Store(Box::new(error))),
        }
    }

    /// One authenticated call: the store answers and takes the app's token. EventSourcingDB is known by
    /// its token answer, never by a header; the whole answer is read within STALL.
    pub async fn check(&self) -> Result<(), Failure> {
        let url = format!("{}/api/v2/system/verify-token", self.url.as_str().trim_end_matches('/'));
        let unreachable = |error: reqwest::Error| Failure::of_store(transport_broke(&error), false, crate::error::chain(&error));
        let call = async {
            let answer = self.http.post(&url).bearer_auth(&self.token).json(&json!({})).send().await.map_err(unreachable)?;
            let status = answer.status().as_u16();
            Ok::<_, Failure>((status, answer.bytes().await.map_err(unreachable)?))
        };
        let (status, body) = tokio::time::timeout(STALL, call).await.map_err(|_| Failure::transient(format!("the event store gave no answer within {} s", STALL.as_secs())))??;
        let misconfigured = |message: String| Failure { misconfigured: true, ..Failure::fatal(message) };
        match status {
            401 | 403 => Err(misconfigured(format!("the event store refused the API token ({status})"))),
            _ if briefly_down(status) => Err(Failure::transient(format!("the event store answered {status}"))),
            200..=299 => {
                let item = serde_json::from_slice::<Value>(&body).unwrap_or_default();
                match (item["data"]["type"].as_str(), item["data"]["code"].as_str()) {
                    (Some(TOKEN_VERIFIED), _) => Ok(()),
                    (_, Some(code)) if item["type"] == "error" && takes_nothing_now(code) => Err(Failure::transient(format!("the event store answered {code}"))),
                    (_, Some(code)) if item["type"] == "error" => Err(misconfigured(format!("the event store refused the token check ({code})"))),
                    _ => Err(misconfigured(format!("{url} is not an EventSourcingDB: its answer is not {TOKEN_VERIFIED}"))),
                }
            }
            _ => Err(Failure::fatal(format!("the event store refused the token check ({status})"))),
        }
    }

    /// The boot check (D4): the host resolves and the store takes the app's token. A store that is
    /// not up yet is waited for; a setting no later try gets past is `Err`, and the role exits.
    pub async fn probe(&self) -> Result<(), crate::app::Refused> {
        let url = &self.url;
        crate::app::until_up("eventStore", || async {
            crate::app::resolves(url.host_str().unwrap_or_default(), url.port_or_known_default().unwrap_or(80)).await?;
            self.check().await
        })
        .await
    }

    /// Every event after `after` (all of them for `None`), then each new one as it is written.
    pub async fn observe(&self, after: Option<i64>) -> Result<Feed, Failure> {
        let after = after.map(|position| position.to_string());
        let options = ObserveEventsOptions {
            recursive: true,
            lower_bound: after.as_deref().map(|id| Bound { bound_type: BoundType::Exclusive, id }),
            from_latest_event: None,
        };
        let stream = self.client().await.map_err(|e| classify(&e))?.observe_events("/", Some(options)).await.map_err(|e| classify(&e))?;
        Ok(Box::pin(stream.map(|event| event.map_err(|e| classify(&e)))))
    }

    /// M1 `head`: the position of the newest event in the store.
    pub async fn head(&self) -> Result<Option<i64>, Failure> {
        let options = ReadEventsOptions { recursive: true, order: Some(Ordering::Antichronological), ..Default::default() };
        let mut stream = self.client().await.map_err(|e| classify(&e))?.read_events("/", Some(options)).await.map_err(|e| classify(&e))?;
        match stream.next().await {
            Some(event) => position(event.map_err(|e| classify(&e))?.id()).map(Some),
            None => Ok(None),
        }
    }

    /// M1 `hash_at`: the hash of the event at a position, when there is one.
    pub async fn hash_at(&self, id: &str) -> Result<Option<String>, Failure> {
        let only = || Some(Bound { bound_type: BoundType::Inclusive, id });
        let options = ReadEventsOptions { recursive: true, lower_bound: only(), upper_bound: only(), ..Default::default() };
        let mut stream = self.client().await.map_err(|e| classify(&e))?.read_events("/", Some(options)).await.map_err(|e| classify(&e))?;
        match stream.next().await {
            Some(event) => event.map(|event| Some(event.hash().to_owned())).map_err(|e| classify(&e)),
            None => Ok(None),
        }
    }

    /// M1 `query`: the events an EventQL `selector` finds, oldest first, as `(type, payload)`.
    #[allow(dead_code, reason = "only a consistency boundary reads by a selector")]
    pub async fn query(&self, selector: &str) -> Result<Vec<(String, Value)>, Box<ClientError>> {
        let query = format!("FROM e IN events WHERE {selector} PROJECT INTO e");
        let mut stream = self.client().await?.run_eventql_query(&query).await.map_err(Box::new)?;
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

    /// The newest `count` events, newest first; EventSourcingDB keeps no playhead.
    pub async fn recent(&self, count: usize) -> Result<Vec<(Event, Option<u64>)>, Box<ClientError>> {
        let options = ReadEventsOptions { recursive: true, order: Some(Ordering::Antichronological), ..Default::default() };
        let stream = self.client().await?.read_events("/", Some(options)).await.map_err(Box::new)?;
        stream.take(count).map(|event| event.map(|event| (event, None)).map_err(Box::new)).try_collect().await
    }
}

/// The bytes of an event's payload as text.
pub fn payload_bytes(event: &Event) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, &event.data()["payload"]).map_or(0, |()| count.0)
}

fn position(id: &str) -> Result<i64, Failure> {
    id.parse().map_err(|_| Failure::fatal(format!("the event store names an event {id}, which is no position")))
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
            Self::PreconditionFailed(_) => on_precondition(),
            Self::MalformedSubject => ApiError::bad_request("the id cannot name an event-store subject"),
            Self::Refused(error) => error,
            Self::Store(error) => error.into(),
        }
    }
}
