use eventsourcingdb::error::{ClientError, code};
use eventsourcingdb::request_options::ReadEventsOptions;
use eventsourcingdb::{Client, EventCandidate, Precondition};
use futures::StreamExt;
use std::sync::Arc;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use crate::error::ApiError;

/// Wire type plus camelCase payload. The enum is `#[serde(tag = "type", content = "payload")]`
/// with each variant renamed to its full wire type, so one JSON round trip splits and joins both.
pub trait DomainEvent: Serialize + DeserializeOwned {
    fn to_wire(&self) -> (String, Value) {
        let mut tagged = serde_json::to_value(self).expect("an event always serializes");
        let payload = tagged["payload"].take();
        let ty = tagged["type"].as_str().expect("an event always carries its type").to_owned();
        (ty, payload)
    }

    fn from_wire(ty: &str, payload: &Value) -> Option<Self> {
        serde_json::from_value(json!({ "type": ty, "payload": payload })).ok()
    }
}

/// The events of one subject, oldest first, plus the id of the newest (the concurrency token).
pub struct Loaded<E> {
    pub events: Vec<E>,
    pub last_event_id: Option<String>,
}

#[derive(Debug)]
pub enum AppendError {
    PreconditionFailed,
    Store(Box<ClientError>),
}

impl From<Box<ClientError>> for ApiError {
    fn from(error: Box<ClientError>) -> Self {
        tracing::error!(?error, "event store request failed");
        Self::internal("event store unavailable")
    }
}

#[derive(Clone)]
pub struct Store {
    client: Arc<Client>,
    source: String,
}

impl Store {
    pub fn new(client: Client, source: impl Into<String>) -> Self {
        Self { client: Arc::new(client), source: source.into() }
    }

    pub fn client(&self) -> &Client {
        &self.client
    }

    pub async fn load<E: DomainEvent>(&self, subject: &str) -> Result<Loaded<E>, Box<ClientError>> {
        let options = ReadEventsOptions { recursive: false, ..Default::default() };
        let mut stream = self.client.read_events(subject, Some(options)).await.map_err(Box::new)?;
        let mut loaded = Loaded { events: Vec::new(), last_event_id: None };
        while let Some(event) = stream.next().await {
            let event = event.map_err(Box::new)?;
            if let Some(domain_event) = E::from_wire(event.ty(), &event.data()["payload"]) {
                loaded.events.push(domain_event);
            }
            loaded.last_event_id = Some(event.id().to_owned());
        }
        Ok(loaded)
    }

    pub async fn append<E: DomainEvent>(
        &self,
        subject: &str,
        events: &[E],
        preconditions: Vec<Precondition>,
        correlation_id: &str,
    ) -> Result<(), AppendError> {
        let candidates = events
            .iter()
            .map(|event| {
                let (ty, payload) = event.to_wire();
                EventCandidate::builder()
                    .source(self.source.clone())
                    .subject(subject.to_owned())
                    .ty(ty)
                    .data(json!({ "payload": payload, "nimbusMeta": { "correlationid": correlation_id } }))
                    .build()
            })
            .collect();
        match self.client.write_events(candidates, preconditions).await {
            Ok(_) => Ok(()),
            Err(ClientError::DbApiError(error)) if error.code == code::PRECONDITION_VIOLATED => {
                Err(AppendError::PreconditionFailed)
            }
            Err(error) => Err(AppendError::Store(Box::new(error))),
        }
    }
}

/// The precondition that guards a write after `load`: the subject must still be where it was read.
pub fn unchanged_since(subject: &str, last_event_id: Option<&str>) -> Precondition {
    match last_event_id {
        Some(id) => Precondition::is_subject_on_event_id(subject, id, None),
        None => Precondition::is_subject_pristine(subject, None),
    }
}

impl AppendError {
    /// A lost precondition on a create means the subject exists; on a mutate it means a race.
    pub fn into_api(self, on_precondition: fn() -> ApiError) -> ApiError {
        match self {
            Self::PreconditionFailed => on_precondition(),
            Self::Store(error) => error.into(),
        }
    }
}
