// The store-neutral half of `dcb.rs`, appended to either event store.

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

/// The values that name one instance of a boundary.
pub type Keys = Map<String, Value>;

/// An invariant of a boundary, over its keys and the events of one instance.
pub type Invariant = (&'static str, fn(&Keys, &Value) -> bool);

/// A boundary as the model states it.
pub struct Boundary {
    pub name: &'static str,
    /// The instances an event belongs to.
    pub touched: fn(&str, &Value) -> Vec<Keys>,
    pub selector: fn(&Keys) -> Vec<Clause>,
    /// The model name of an event of this instance.
    pub member: fn(&Keys, &str, &Value) -> Option<&'static str>,
    pub invariants: &'static [Invariant],
}

pub struct Instance {
    pub boundary: &'static Boundary,
    pub keys: Keys,
}

/// The keys an event gives by one way of a criteria: `asked` are the fields that must have a value of the model,
/// `given` the fields that fill a key, `fixed` the keys with a value of the model. A key without a value finds nothing.
pub fn found(data: &Value, asked: &[(&str, Value)], given: &[(&str, &str)], fixed: &[(&str, Value)]) -> Option<Keys> {
    if asked.iter().any(|(field, value)| data.get(field) != Some(value)) {
        return None;
    }
    let mut keys: Keys = fixed.iter().map(|(key, value)| ((*key).to_owned(), value.clone())).collect();
    for (key, field) in given {
        keys.insert((*key).to_owned(), data.get(field).filter(|value| !value.is_null())?.clone());
    }
    Some(keys)
}

/// M15 `plan`: the instance the command is bound to, then those the new events touch, each once, in the order they touch them.
pub fn plan(boundaries: &'static [Boundary], new: &[(String, Value)], bound: Option<(&str, Keys)>) -> Vec<Instance> {
    let own = bound.and_then(|(name, keys)| boundaries.iter().find(|b| b.name == name).map(|boundary| Instance { boundary, keys }));
    let mut instances: Vec<Instance> = own.into_iter().collect();
    for boundary in boundaries {
        for keys in new.iter().flat_map(|(ty, data)| (boundary.touched)(ty, data)) {
            if !instances.iter().any(|i| i.boundary.name == boundary.name && i.keys == keys) {
                instances.push(Instance { boundary, keys });
            }
        }
    }
    instances
}

/// M15 `check`: the first invariant that does not hold after the new events; an allowed one only if it held before them.
pub fn check(instance: &Instance, stored: &[(String, Value)], new: &[(String, Value)], allowed: &[&str]) -> Option<&'static str> {
    let Instance { boundary, keys } = instance;
    let member = |(ty, data): &(String, Value)| (boundary.member)(keys, ty, data).map(|name| json!({ "type": name, "data": data }));
    let before: Value = stored.iter().filter_map(member).collect();
    let after: Value = stored.iter().chain(new).filter_map(member).collect();
    let broken = |(name, holds): &&Invariant| !holds(keys, &after) && !(allowed.contains(name) && !holds(keys, &before));
    boundary.invariants.iter().find(broken).map(|(name, _)| *name)
}

/// M15 `guard`: one read and one append condition over every instance the new events touch (section 4, steps 2 to 4),
/// and the boundary a lost race is reported on. The append fails if an event of an instance lands after the read.
pub async fn guard<E: DomainEvent>(store: &Store, command: &str, events: &[E], rules: &Rules) -> Result<(Option<Precondition>, Option<&'static str>), ApiError> {
    let new: Vec<(String, Value)> = events.iter().map(DomainEvent::to_wire).collect();
    let instances = plan(crate::boundaries::BOUNDARIES, &new, rules.bound.clone());
    let Some(last) = instances.last() else { return Ok((None, None)) };
    let selector: Vec<Clause> = instances.iter().flat_map(|i| (i.boundary.selector)(&i.keys)).collect();
    let (stored, unchanged) = read(store, &selector).await?;
    for instance in &instances {
        if let Some(invariant) = check(instance, &stored, &new, rules.allowed) {
            return Err(refuse(command, instance.boundary.name, invariant));
        }
    }
    Ok((Some(unchanged), Some(last.boundary.name)))
}

/// M15 `refuse`: the refusal of 0007 section 6; the body never carries a key's value.
pub fn refuse(command: &str, boundary: &str, invariant: &str) -> ApiError {
    ApiError::invariant_violation(command, Some(boundary), invariant)
}
