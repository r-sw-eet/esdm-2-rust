//! Dynamic consistency boundaries (proposal 0007) on PostgreSQL: each instance's check travels
//! with the append and runs inside its transaction, under the append lock, so no write of the
//! instance can land between the read and the append (section 5).

use serde_json::{Map, Value, json};
use sqlx::types::Json;
use sqlx::{Postgres, QueryBuilder};

use crate::error::ApiError;
use crate::store::{Guard, Precondition, Store};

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

struct Instance {
    selector: Vec<Clause>,
    judge: Judge,
}

/// M15 `guard`: the append condition of one instance: the store reads its events and judges them in the
/// append's own transaction, so the check needs no read position here.
pub async fn guard(_store: &Store, selector: Vec<Clause>, judge: Judge) -> Result<Precondition, ApiError> {
    Ok(Precondition::Guarded(Box::new(Instance { selector, judge })))
}

impl Guard for Instance {
    /// Key values and field names travel as bind parameters, never as query text.
    fn select(&self, query: &mut QueryBuilder<'static, Postgres>) {
        for (index, clause) in self.selector.iter().enumerate() {
            if index > 0 {
                query.push(" OR ");
            }
            query.push("(type = ").push_bind(clause.ty).push(" AND ");
            condition(&clause.filter, query);
            query.push(")");
        }
    }

    fn judge(&self, stored: &[(String, Value)]) -> Result<(), ApiError> {
        (self.judge)(stored)
    }
}

fn condition(filter: &Filter, query: &mut QueryBuilder<'static, Postgres>) {
    let joined = |parts: &[Filter], word: &str, query: &mut QueryBuilder<'static, Postgres>| {
        query.push("(");
        for (index, part) in parts.iter().enumerate() {
            if index > 0 {
                query.push(word);
            }
            condition(part, query);
        }
        query.push(")");
    };
    match filter {
        Filter::All(parts) => joined(parts, " AND ", query),
        Filter::Any(parts) => joined(parts, " OR ", query),
        Filter::Eq(field, value) => {
            query.push("payload -> ").push_bind(*field).push(" = ").push_bind(Json(value.clone()));
        }
    }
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
