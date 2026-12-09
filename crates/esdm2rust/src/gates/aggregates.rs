//! The guards and invariants of an aggregate (0002), and what gives its events and its state their values.

use esdm_feel::{Names, Node, Wanted, mismatch, read, reads_clock, schema_type};
use esdm_model::{Aggregate, Field, Findings, Lifecycle};

use super::{feel_code, names_of, one_of, rules};

/// What a guard and an invariant of an aggregate can name: its state, and the state of its machine as `status`.
pub fn state_names(aggregate: &Aggregate) -> Names {
    let names = names_of(&aggregate.state);
    match &aggregate.state_machine {
        Some(machine) => names.and("status", one_of(machine.state_names())),
        None => names,
    }
}

/// The state fields a rule reads that nothing ever sets: such a rule would judge null for ever.
fn never_set<'a>(aggregate: &'a Aggregate, rule: &str) -> Vec<&'a str> {
    let names = state_names(aggregate);
    if !read(rule, &names, Wanted::Predicate).1.is_empty() {
        return Vec::new();
    }
    let set = |name: &str| aggregate.events.iter().any(|e| e.lifecycle != Lifecycle::Delete && e.data.has(name));
    let unset = |f: &&Field| !f.has_default && !set(&f.name) && !(f.name == "status" && aggregate.state_machine.is_some());
    let is_read = |name: &&str| !read(rule, &names.clone().without(name), Wanted::Predicate).1.is_empty();
    aggregate.non_identity_state().into_iter().filter(unset).map(|f| f.name.as_str()).filter(is_read).collect()
}

/// The invariants of an aggregate that are FEEL, in the order of the model, with what is wrong about them.
pub fn invariants(aggregate: &Aggregate) -> (Findings, Vec<(String, Node)>) {
    let at = format!("aggregate \"{}\"", aggregate.name);
    let (mut found, compiled) = rules(&at, "invariant", &aggregate.invariants, &[state_names(aggregate)]);
    for invariant in aggregate.invariants.iter().filter(|i| i.feel) {
        for field in never_set(aggregate, &invariant.rule) {
            found.errors.push(format!("0002 E7: {at}: invariant \"{}\": no event sets \"{field}\" and it has no default", invariant.name));
        }
    }
    for (name, _) in compiled.iter().filter(|(_, node)| reads_clock(node)) {
        found.warnings.push(format!("0002 W4: {at}: invariant \"{name}\" reads the clock, so time alone can break it"));
    }
    (found, compiled)
}

/// The guards of the state machine: `admits[].when` is always FEEL.
pub fn guards(aggregate: &Aggregate) -> Findings {
    let mut found = Findings::default();
    let Some(machine) = &aggregate.state_machine else { return found };
    for (admit, when) in machine.admits.iter().filter_map(|a| a.when.as_deref().map(|when| (a, when))) {
        let at = format!("state machine \"{}\": when of \"{}\"", machine.name, admit.command);
        let (node, errors) = read(when, &state_names(aggregate), Wanted::Predicate);
        found.errors.extend(errors.iter().map(|e| format!("{}: {at}: {e}", feel_code(node.as_ref(), e))));
        for field in never_set(aggregate, when) {
            found.errors.push(format!("0002 E7: {at}: no event sets \"{field}\" and it has no default"));
        }
    }
    found
}

/// Whether the state has a field from the first event on: by its default, or every event that creates carries it.
fn set_by_create(aggregate: &Aggregate, name: &str) -> bool {
    let Some(field) = aggregate.state.field(name) else { return false };
    let creates = |e: &&esdm_model::Event| e.lifecycle == Lifecycle::Create;
    field.has_default
        || name == "status" && aggregate.state_machine.is_some()
        || aggregate.events.iter().filter(creates).all(|e| e.data.field(name).is_some_and(|f| f.required || f.has_default))
}

fn differs(from: &Field, to: &Field) -> Option<String> {
    mismatch(&schema_type(&from.schema), &schema_type(&to.schema))
}

/// A required event field takes a value of the command, of the state or its default, and every value has the type
/// of the place that takes it.
pub fn events(aggregate: &Aggregate) -> Findings {
    let mut found = Findings::default();
    if aggregate.free {
        return found;
    }
    for command in &aggregate.commands {
        let creates = command.lifecycle == Lifecycle::Create;
        for event in command.publishes.iter().filter_map(|name| aggregate.event(name)) {
            for field in event.data.iter().filter(|f| f.name != aggregate.identity_field) {
                let given = command.data.field(&field.name);
                let source = given.or_else(|| aggregate.state.field(&field.name).filter(|_| !creates));
                if let Some(other) = source.and_then(|s| differs(s, field)) {
                    found.errors.push(format!("core: command \"{}\": \"{}\" {other}, as \"{}\" has it", command.name, field.name, event.name));
                }
                let filled = match given {
                    Some(given) => given.required || given.has_default,
                    None => !creates && set_by_create(aggregate, &field.name),
                };
                if field.required && !field.has_default && !filled {
                    found.errors.push(format!("core: command \"{}\": nothing fills the required \"{}\" of \"{}\"", command.name, field.name, event.name));
                }
            }
        }
    }
    for event in &aggregate.events {
        for field in event.data.iter().filter(|f| f.name != aggregate.identity_field) {
            if let Some(other) = aggregate.state.field(&field.name).and_then(|target| differs(field, target)) {
                found.errors.push(format!("core: event \"{}\": \"{}\" {other}, as the state of \"{}\" has it", event.name, field.name, aggregate.name));
            }
        }
    }
    found
}
