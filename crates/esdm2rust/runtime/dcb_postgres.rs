//! Dynamic consistency boundaries (proposal 0007) on PostgreSQL: the read position, the read of one
//! instance's consulted events, and the append condition bounded by that position.

use serde_json::{Map, Value, json};

use crate::error::ApiError;
use crate::store::{self, DomainEvent, Precondition, Store};
use crate::write::Rules;

/// The stored events the selector finds, and the condition that none was appended after they were read.
async fn read(store: &Store, selector: &[Clause]) -> Result<(Vec<(String, Value)>, Precondition), ApiError> {
    let clauses: Vec<store::Clause> = selector.iter().flat_map(|c| alternatives(&c.filter).into_iter().map(|data| store::Clause { ty: c.ty, data })).collect();
    let after = store.head().await?.unwrap_or_default();
    Ok((store.query(&clauses).await?, Precondition::Unchanged { clauses, after }))
}

/// The fields an event can hold to pass the filter, one map for each way; ways that contradict themselves are left out.
fn alternatives(filter: &Filter) -> Vec<Map<String, Value>> {
    match filter {
        Filter::Any(parts) => parts.iter().flat_map(alternatives).collect(),
        Filter::All(parts) => parts.iter().fold(vec![Map::new()], |ways, part| {
            let next = alternatives(part);
            ways.iter().flat_map(|way| next.iter().filter_map(|more| merged(way, more))).collect()
        }),
        Filter::Eq(field, value) => vec![Map::from_iter([((*field).to_owned(), value.clone())])],
    }
}

fn merged(way: &Map<String, Value>, more: &Map<String, Value>) -> Option<Map<String, Value>> {
    let agree = more.iter().all(|(field, value)| way.get(field).is_none_or(|known| known == value));
    agree.then(|| way.iter().chain(more).map(|(field, value)| (field.clone(), value.clone())).collect())
}

