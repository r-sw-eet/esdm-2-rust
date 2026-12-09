//! M9 `reaction` (1002 section 9): the ids that make a policy's, a handler's or a process
//! manager's reaction happen once however often its event is handled.

use crate::error::ApiError;
use crate::failure::Failure;
use crate::store::Event;

/// M9 `causation_id`: what a reaction to the `index`th effect of an event records as its cause,
/// `<subscription>:<event id>:<index>`; the write side finds it on a replay and writes nothing.
#[allow(dead_code, reason = "1001 puts M9 in every app; only policies and outbound handlers name a cause")]
pub fn causation_id(subscription: &str, event_id: &str, index: usize) -> String {
    format!("{subscription}:{event_id}:{index}")
}

/// M9 `minted_id`: the id a reaction's create gives its subject, the same on every replay.
#[allow(dead_code, reason = "only a create without a caller-assigned identity mints one")]
pub fn minted_id(causation: Option<&str>) -> String {
    crate::write::minted_id(causation)
}

/// `data` with the fields of the event the command takes over as they are; one that is absent stays absent.
#[allow(dead_code, reason = "only policies without a mapping copy a field")]
pub fn copied(event: &serde_json::Value, mut data: serde_json::Value, fields: &[&str]) -> serde_json::Value {
    for name in fields {
        if let Some(value) = event.get(name) {
            data[name] = value.clone();
        }
    }
    data
}

/// A mapped null states nothing where the command's field is optional and has a type, so the field is left out.
#[allow(dead_code, reason = "only policies, process managers and webhooks map a command")]
pub fn stated(mut data: serde_json::Value, optional: &[&str]) -> serde_json::Value {
    if let Some(fields) = data.as_object_mut() {
        fields.retain(|name, value| !(value.is_null() && optional.contains(&name.as_str())));
    }
    data
}

/// What one command of a policy came to: a refusal is final and the next command goes on, anything else retries the event.
#[allow(dead_code, reason = "only policies send a command for an event")]
pub fn settled(command: &str, causation: &str, sent: Result<serde_json::Value, ApiError>) -> Result<(), Failure> {
    match sent {
        Err(error) if error.is_refusal() => {
            tracing::warn!(?error, "{command} {causation} refused, the reaction is done");
            Ok(())
        }
        other => other.map(|_| ()).map_err(Failure::from),
    }
}

/// Whether the constraints of a reaction hold for the event; the first that does not ends the reaction.
#[allow(dead_code, reason = "only a policy or a handler with constraints asks")]
pub fn holds(event: &Event, constraints: &[(&str, bool)]) -> bool {
    let broken = constraints.iter().find(|(_, holds)| !holds);
    if let Some((name, _)) = broken {
        tracing::info!("event {} skipped, {name} does not hold, the reaction is done", event.id());
    }
    broken.is_none()
}
