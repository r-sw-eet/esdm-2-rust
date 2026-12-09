//! Every gate of the proposals over a resolved model. All of them run, so the author sees every finding at once.

pub mod aggregates;
pub mod boundaries;
mod machines;
mod policies;
pub mod processes;
mod queries;
mod values;
pub mod wiring;

use esdm_feel::{Names, Node, Type, Wanted, mismatch, read, schema_type};
use esdm_model::{Aggregate, Command, Event, EventRef, Findings, Lifecycle, Model, NamedRule, ReadModel, Schema};

pub use wiring::Wiring;

/// The findings of a model and its wiring files, each text once and in the order of the checks.
pub fn findings(model: &Model, wiring: &Wiring) -> Findings {
    let mut all = model.findings.clone();
    for aggregate in model.aggregates() {
        if let Some(machine) = &aggregate.state_machine {
            all.extend(machines::findings(aggregate, machine));
        }
        all.extend(aggregates::guards(aggregate));
        all.extend(aggregates::events(aggregate));
        all.extend(aggregates::invariants(aggregate).0);
    }
    all.extend(values::findings(model));
    all.extend(allowances(model));
    all.extend(scenarios(model));
    model.policies.iter().for_each(|policy| all.extend(policies::findings(policy, model)));
    model.process_managers.iter().for_each(|pm| all.extend(processes::findings(pm, model)));
    model.boundaries.iter().for_each(|boundary| all.extend(boundaries::plan(boundary, model).findings));
    all.errors.extend(boundaries::bound_commands(model));
    for context in &model.bounded_contexts {
        for read_model in &context.read_models {
            all.extend(queries::read_model(read_model));
            all.errors.extend(projections(model, read_model));
        }
        for query in &context.queries {
            match context.read_model(&query.read_model) {
                Some(read_model) => all.extend(queries::findings(query, read_model)),
                None => all.errors.push(format!("core: query \"{}\": the read model \"{}\" does not exist in \"{}\"", query.name, query.read_model, context.name)),
            }
        }
    }
    all.extend(wiring::findings(model, wiring));
    Findings { errors: unique(all.errors), warnings: unique(all.warnings) }
}

fn unique<T: PartialEq>(items: Vec<T>) -> Vec<T> {
    let mut out: Vec<T> = Vec::new();
    for item in items {
        if !out.contains(&item) {
            out.push(item);
        }
    }
    out
}

/// The names of a schema with their types.
pub fn names_of(schema: &Schema) -> Names {
    schema.iter().map(|f| (f.name.as_str(), schema_type(&f.schema))).collect()
}

fn text_type() -> Type {
    Type::Text { time: None, known: esdm_feel::Known::default() }
}

fn one_of(words: Vec<&str>) -> Type {
    Type::Text { time: None, known: esdm_feel::Known { values: Some(words.into_iter().map(Into::into).collect()), literal: false } }
}

fn commands(model: &Model) -> Vec<(&Aggregate, &Command)> {
    model.aggregates().into_iter().flat_map(|a| a.commands.iter().map(move |c| (a, c))).collect()
}

/// The codes of 0002: E1 the text, E2 a name, E3 the types, E4 a predicate that gives no boolean.
fn feel_code(node: Option<&Node>, error: &str) -> &'static str {
    let counts = error.split_once("takes ").is_some_and(|(_, rest)| rest.starts_with(|c: char| c.is_ascii_digit()));
    if node.is_none() || counts || ["takes a literal", "no existing day", "literal zero"].iter().any(|t| error.contains(t)) {
        "0002 E1"
    } else if error.starts_with("unknown field") {
        "0002 E2"
    } else if error.starts_with("the rule gives") {
        "0002 E4"
    } else {
        "0002 E3"
    }
}

/// The named rules of a document that are compiled one by one (0002): FEEL ones are checked, prose ones are named.
pub fn rules(at: &str, what: &str, rules: &[NamedRule], scopes: &[Names]) -> (Findings, Vec<(String, Node)>) {
    let mut found = Findings::default();
    let mut compiled = Vec::new();
    for NamedRule { name, rule, feel } in rules {
        if !feel {
            found.warnings.push(format!("0002 W1: {at}: {what} \"{name}\" is prose, so it is not compiled"));
            continue;
        }
        let mut errors: Vec<String> = if scopes.len() < 2 { Vec::new() } else { scopes.iter().flat_map(|s| read(rule, s, Wanted::Predicate).1).collect() };
        let (node, common) = read(rule, &Names::common(scopes), Wanted::Predicate);
        errors.extend(common);
        found.errors.extend(unique(errors).iter().map(|e| format!("{}: {at}: {what} \"{name}\": {e}", feel_code(node.as_ref(), e))));
        compiled.extend(node.map(|node| (name.clone(), node)));
    }
    (found, compiled)
}

/// Every rule that `allowed-while-broken` names judges the command (0002 E8).
fn allowances(model: &Model) -> Findings {
    let mut found = Findings::default();
    let naming: Vec<_> = commands(model).into_iter().filter(|(_, c)| !c.allowed_while_broken.is_empty()).collect();
    if naming.is_empty() {
        return found;
    }
    let plans: Vec<_> = model.boundaries.iter().map(|b| (b, boundaries::plan(b, model))).collect();
    for (aggregate, command) in naming {
        let deletes = command.publishes.iter().any(|e| aggregate.event(e).is_some_and(|e| e.lifecycle == Lifecycle::Delete));
        let mut known: Vec<String> = Vec::new();
        // A create has no state before it that could be broken, and a delete ends the rules with the aggregate.
        if command.lifecycle != Lifecycle::Create && !deletes {
            known.extend(aggregates::invariants(aggregate).1.into_iter().map(|(name, _)| name));
        }
        for (boundary, plan) in &plans {
            let bound = command.boundary.as_deref() == Some(boundary.name.as_str()) && command.bounded_context == boundary.bounded_context;
            if bound || plan.consulted.iter().any(|e| publishes(aggregate, command, e)) {
                known.extend(plan.invariants.iter().map(|(name, _)| name.clone()));
            }
        }
        for name in command.allowed_while_broken.iter().filter(|name| !known.contains(name)) {
            found.errors.push(format!("0002 E8: command \"{}\": allowed-while-broken names \"{name}\", which is no invariant that judges it", command.name));
        }
    }
    found
}

fn publishes(aggregate: &Aggregate, command: &Command, event: &Event) -> bool {
    event.bounded_context == aggregate.bounded_context && event.aggregate == aggregate.name && command.publishes.contains(&event.name)
}

/// A command emits exactly the events it publishes, so the events a scenario expects are among them.
fn scenarios(model: &Model) -> Findings {
    let mut found = Findings::default();
    for feature in &model.features {
        let aggregate = model.aggregate(&feature.bounded_context, &feature.aggregate);
        for scenario in &feature.scenarios {
            let at = format!("core: feature \"{}\": scenario \"{}\"", feature.name, scenario.name);
            let Some(command) = aggregate.and_then(|a| a.command(&scenario.command_name)) else {
                found.errors.push(format!("{at}: the command \"{}\" does not exist", scenario.command_name));
                continue;
            };
            if scenario.is_rejection() {
                continue;
            }
            for expected in scenario.then_events.iter().filter(|e| !command.publishes.contains(&e.event)) {
                found.errors.push(format!("{at}: \"{}\" does not publish \"{}\"; a further event belongs in a policy", command.name, expected.event));
            }
        }
    }
    found
}

/// A projection of an event that does not exist would leave its rows as they are, and nobody would know why.
fn projections(model: &Model, read_model: &ReadModel) -> Vec<String> {
    let at = format!("core: read model \"{}\"", read_model.name);
    let key = read_model.key();
    let event = |p: &esdm_model::Projection| {
        model.event(&EventRef { bounded_context: p.bounded_context.clone(), aggregate: p.aggregate.clone(), event: p.event.clone() })
    };
    let events: Vec<&Event> = read_model.projections.iter().filter_map(event).collect();
    let anchor = events.iter().find(|e| e.lifecycle == Lifecycle::Create).or(events.first());
    let mut errors = Vec::new();
    for event in &events {
        for field in &event.data {
            let other = read_model.columns.field(&field.name).and_then(|column| mismatch(&schema_type(&field.schema), &schema_type(&column.schema)));
            errors.extend(other.map(|other| format!("{at}: \"{}\" of \"{}\" {other}, as the column of this name is", field.name, event.name)));
        }
    }
    for p in read_model.projections.iter().filter(|p| event(p).is_none()) {
        errors.push(format!("{at}: the projected event \"{}\" does not exist in \"{}\"", p.event, p.bounded_context));
    }
    // Rows that the anchor keys by a field of its own are out of reach for an event without that field.
    let keyed = anchor.is_some_and(|a| a.data.has(key));
    for event in events.iter().filter(|e| !e.data.has(key)) {
        if keyed || model.aggregate(&event.bounded_context, &event.aggregate).is_some_and(|a| a.free) {
            errors.push(format!("{at}: \"{}\" has no \"{key}\", so it finds no row", event.name));
        }
    }
    errors
}
