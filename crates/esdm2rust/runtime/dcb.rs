//! Dynamic consistency boundaries (proposal 0007) on EventSourcingDB: the read position, the read
//! of one instance's consulted events, and the append condition bounded by that position.

use eventsourcingdb::request_options::{Ordering, ReadEventsOptions};
use futures::StreamExt;
use serde_json::{Map, Value, json};

use crate::error::ApiError;
use crate::store::{Precondition, Store};

/// What a criteria asks of a consulted event's payload (section 1): equality, joined by and/or.
#[allow(dead_code, reason = "a model whose criteria are single equalities joins none")]
pub enum Filter {
    All(Vec<Filter>),
    Any(Vec<Filter>),
    Eq(&'static str, Value),
}

/// One consulted event type and its criteria; an instance's selector is these, joined by or.
pub struct Clause {
    pub ty: &'static str,
    pub filter: Filter,
}

/// An instance's invariants over its stored events (the new ones are already inside).
pub type Judge = Box<dyn Fn(&[(String, Value)]) -> Result<(), ApiError> + Send + Sync>;

/// M15 `guard`: checks one instance and returns its append condition: read at a position, judge, and refuse
/// the append if an event of the instance lands after that position (section 5).
pub async fn guard(store: &Store, selector: Vec<Clause>, judge: Judge) -> Result<Precondition, ApiError> {
    let selector = eventql(&selector)?;
    let position = position(store).await?;
    judge(&store.query(&selector).await?)?;
    Ok(unchanged_after(position, &selector))
}

/// The selector as EventQL; key values only ever enter through `quote`.
fn eventql(selector: &[Clause]) -> Result<String, ApiError> {
    let clauses: Result<Vec<String>, ApiError> = selector
        .iter()
        .map(|c| Ok(format!("(e.type == '{}' AND {})", c.ty.replace(['\'', '\\', '{', '}'], ""), condition(&c.filter)?)))
        .collect();
    Ok(clauses?.join(" OR "))
}

fn condition(filter: &Filter) -> Result<String, ApiError> {
    let joined = |parts: &[Filter], word: &str| -> Result<String, ApiError> {
        let parts: Result<Vec<String>, ApiError> = parts.iter().map(condition).collect();
        Ok(format!("({})", parts?.join(&format!(" {word} "))))
    };
    match filter {
        Filter::All(parts) => joined(parts, "AND"),
        Filter::Any(parts) => joined(parts, "OR"),
        Filter::Eq(field, value) => Ok(format!("e.data.payload.{field} == {}", quote(value)?)),
    }
}

/// The id of the newest event in the store, `-1` for an empty store (section 5).
async fn position(store: &Store) -> Result<i64, ApiError> {
    let options = ReadEventsOptions { recursive: true, order: Some(Ordering::Antichronological), ..Default::default() };
    let mut stream = store.client().read_events("/", Some(options)).await.map_err(Box::new)?;
    let newest = match stream.next().await {
        Some(event) => event.map_err(Box::new)?.id().parse::<i64>().unwrap_or(-1),
        None => -1,
    };
    Ok(newest)
}

/// An EventQL literal for a key value. A text the store could misread is refused, never spliced.
fn quote(value: &Value) -> Result<String, ApiError> {
    match value {
        Value::String(text) if !text.chars().any(|c| c == '\'' || c == '\\' || c.is_control()) => Ok(format!("'{text}'")),
        Value::Number(n) => Ok(n.to_string()),
        Value::Bool(b) => Ok(b.to_string()),
        _ => Err(ApiError::bad_request("a boundary key holds a value that cannot be quoted for the event store")),
    }
}

/// No event of the instance was appended after the read position (section 5). The cast stands
/// without parentheses: in parentheses the store reads every event.
fn unchanged_after(position: i64, selector: &str) -> Precondition {
    Precondition::is_eventql_query_true(format!(
        "FROM e IN events WHERE e.id AS INT > {position} AND ({selector}) PROJECT INTO COUNT() == 0"
    ))
}

/// M15 `refuse`: the refusal of 0007 section 6; the body never carries a key's value.
pub fn refuse(command: &str, boundary: &str, invariant: &str) -> ApiError {
    ApiError::invariant_violation(command, boundary, invariant)
}

/// M15 `plan`: the instances the new events touch, each once, in the order they touch them.
pub fn plan(new: &[(String, Value)], touched: impl Fn(&str, &Value) -> Vec<Map<String, Value>>) -> Vec<Map<String, Value>> {
    let mut instances: Vec<Map<String, Value>> = Vec::new();
    for (ty, data) in new {
        for keys in touched(ty, data) {
            if !instances.contains(&keys) {
                instances.push(keys);
            }
        }
    }
    instances
}

/// One item of `events` in an invariant: the model event name and its payload.
pub fn item(name: &str, data: &Value) -> Value {
    json!({ "type": name, "data": data })
}
