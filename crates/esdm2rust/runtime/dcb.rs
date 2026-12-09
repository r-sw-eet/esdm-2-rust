//! Dynamic consistency boundaries (proposal 0007) on EventSourcingDB: the read position, the read
//! of one instance's consulted events, and the append condition bounded by that position.

use serde_json::{Map, Value, json};

use crate::error::ApiError;
use crate::store::{DomainEvent, Precondition, Store};
use crate::write::Rules;

/// The stored events the selector finds, and the condition that none was appended after they were read.
async fn read(store: &Store, selector: &[Clause]) -> Result<(Vec<(String, Value)>, Precondition), ApiError> {
    let selector = eventql(selector);
    let position = store.head().await?.unwrap_or(-1);
    Ok((store.query(&selector).await?, unchanged_after(position, &selector)))
}

/// The selector as EventQL; a value only ever enters through `quote`.
fn eventql(selector: &[Clause]) -> String {
    let clauses: Vec<String> = selector.iter().map(|c| format!("(e.type == {} AND {})", quote(&Value::from(c.ty)), condition(&c.filter))).collect();
    clauses.join(" OR ")
}

fn condition(filter: &Filter) -> String {
    let joined = |parts: &[Filter], word: &str| format!("({})", parts.iter().map(condition).collect::<Vec<_>>().join(&format!(" {word} ")));
    match filter {
        Filter::All(parts) => joined(parts, "AND"),
        Filter::Any(parts) => joined(parts, "OR"),
        Filter::Eq(field, value) => format!("e.data.payload.{field} == {}", quote(value)),
    }
}

/// An EventQL literal. In double quotes the store reads these four escapes and no other; every other character stands
/// for itself, a tab as well. The other kinds of values look like their JSON.
fn quote(value: &Value) -> String {
    match value {
        Value::String(text) => format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n").replace('\r', "\\r")),
        other => other.to_string(),
    }
}

/// No event of the instance was appended after the read position (section 5). The cast stands
/// without parentheses: in parentheses the store reads every event.
fn unchanged_after(position: i64, selector: &str) -> Precondition {
    Precondition::is_eventql_query_true(format!(
        "FROM e IN events WHERE e.id AS INT > {position} AND ({selector}) PROJECT INTO COUNT() == 0"
    ))
}

