use esdm_feel::{Binding, Emitter, FeelType};
use esdm_model::names::camel;
use esdm_model::{Aggregate, Command, Event, Field, Model, NamedRule, Policy};

use super::Lines;
use super::feel;
use super::types::{ident, key, optional_fields, rust_string};

/// A policy with the events it handles and the commands it sends for each of them.
pub struct Resolved<'a> {
    pub policy: &'a Policy,
    pub handles: Vec<(&'a Aggregate, &'a Event)>,
    pub emits: Vec<(&'a Aggregate, &'a Command)>,
}

pub fn resolved(model: &Model) -> Vec<Resolved<'_>> {
    let one = |policy: &'_ Policy| {
        let handles: Vec<_> = policy.handles.iter().filter_map(|r| Some((model.aggregate(&r.bounded_context, &r.aggregate)?, model.event(r)?))).collect();
        let emits: Vec<_> = policy.emits.iter().filter_map(|r| Some((model.aggregate(&r.bounded_context, &r.aggregate)?, model.command(r)?))).collect();
        (!handles.is_empty() && !emits.is_empty()).then_some((handles, emits))
    };
    model.policies.iter().filter_map(|policy| one(policy).map(|(handles, emits)| Resolved { policy, handles, emits })).collect()
}

pub fn handler_fn(policy: &Policy) -> String {
    format!("on_{}", ident(&policy.name).trim_start_matches("r#"))
}

pub fn key_fn(policy: &Policy) -> String {
    format!("key_{}", ident(&policy.name).trim_start_matches("r#"))
}

/// The policy's subscription id (1001 section 4); its reactions name themselves by it.
pub fn group(policy: &Policy) -> String {
    format!("policy_{}_1", super::snake(&policy.name))
}

pub fn policies_module(model: &Model) -> Result<String, String> {
    let mut out = Lines::default();
    out.push("use serde_json::json;");
    out.blank();
    out.push("use crate::AppState;");
    out.push("use crate::failure::Failure;");
    out.push("use crate::projection::payload;");
    out.push("use crate::reaction;");
    out.push("use crate::store::Event;");
    for resolved in &resolved(model) {
        policy(&mut out, resolved)?;
    }
    Ok(out.finish())
}

/// The FEEL constraints of a reaction over the payload `p` of its event: one that is not true ends it.
pub fn constraints(out: &mut Lines, reaction: &str, declared: &[NamedRule], events: &[&Event]) -> Result<(), String> {
    let scopes: Vec<_> = events.iter().map(|e| crate::gates::names_of(&e.data)).collect();
    let (_, rules) = crate::gates::rules(reaction, "constraint", declared, &scopes);
    if rules.is_empty() {
        return Ok(());
    }
    let scope = |name: &str| events.iter().any(|e| e.data.has(name)).then(|| Binding::new(format!("p[{}]", rust_string(&key(name))), FeelType::Any, false));
    let emitter = Emitter::default();
    out.push("    let constraints = [");
    for (name, node) in &rules {
        let test = emitter.guard(node, &scope).map_err(|e| format!("{reaction}: {name}: {e}"))?;
        out.push(format!("        ({}, {test}),", rust_string(name)));
    }
    out.push("    ];");
    out.push("    if !reaction::holds(&event, &constraints) {");
    out.push("        return Ok(());");
    out.push("    }");
    Ok(())
}

/// Where a field of the emitted command comes from.
#[derive(Clone)]
enum Source {
    /// The Rust expression of its JSON value, read from the event's payload `p`.
    Value(String),
    /// The event field of the same name, as it is or absent.
    Copied,
}

/// Every field of a command that the event gives it, by the mapping or else by the convention (0005); the rest is left out.
fn command_values<'a>(policy: &Policy, (source, event): (&Aggregate, &Event), command: &'a Command) -> Result<Vec<(&'a Field, Source)>, String> {
    if !policy.mapping.is_empty() {
        let mapping = feel::mapping(&policy.mapping, &event.data).map_err(|e| format!("policy {}: {e}", policy.name))?;
        return Ok(command.data.fields.iter().filter_map(|f| mapping.get(&f.name).map(|expr| (f, Source::Value(expr.clone())))).collect());
    }
    let reference = (!source.free).then(|| camel(&source.name) + "Id");
    let value = |field: &Field| {
        if Some(&field.name) == reference.as_ref() {
            Some(Source::Value(format!("p[{}]", rust_string(&key(&source.identity_field)))))
        } else {
            event.data.has(&field.name).then_some(Source::Copied)
        }
    };
    Ok(command.data.fields.iter().filter_map(|f| value(f).map(|source| (f, source))).collect())
}

/// The command's data as a Rust expression over `p`.
fn data(command: &Command, values: &[(&Field, Source)]) -> String {
    let given: Vec<String> = values
        .iter()
        .filter_map(|(field, source)| match source {
            Source::Value(value) => Some(format!("{}: {value}", rust_string(&key(&field.name)))),
            Source::Copied => None,
        })
        .collect();
    let copied: Vec<String> = values.iter().filter(|(_, s)| matches!(s, Source::Copied)).map(|(f, _)| rust_string(&key(&f.name))).collect();
    let given = if given.is_empty() { "json!({})".to_owned() } else { format!("json!({{ {} }})", given.join(", ")) };
    format!("reaction::stated(reaction::copied(p, {given}, &[{}]), {})", copied.join(", "), optional_fields(&command.data))
}

/// The ids the commands act on for one event, each as a Rust expression over `p`, once.
fn targets(emits: &[(&Aggregate, &Command)], values: &[Vec<(&Field, Source)>]) -> Vec<String> {
    let mut out = Vec::new();
    for ((aggregate, _), values) in emits.iter().zip(values).filter(|((aggregate, _), _)| !aggregate.free) {
        let id = values.iter().find(|(field, _)| field.name == aggregate.identity_field).map(|(field, source)| match source {
            Source::Value(expr) => expr.clone(),
            Source::Copied => format!("p[{}]", rust_string(&key(&field.name))),
        });
        out.extend(id.filter(|id| !out.contains(id)));
    }
    out
}

fn policy(out: &mut Lines, r: &Resolved) -> Result<(), String> {
    let name = &r.policy.name;
    let names = |names: Vec<&String>| names.iter().map(|n| format!("`{n}`")).collect::<Vec<_>>().join(", ");
    let values: Vec<Vec<Vec<(&Field, Source)>>> = r
        .handles
        .iter()
        .map(|handle| r.emits.iter().map(|(_, command)| command_values(r.policy, *handle, command)).collect())
        .collect::<Result<_, String>>()?;
    let events: Vec<&Event> = r.handles.iter().map(|(_, event)| *event).collect();
    out.blank();
    out.push(format!("/// Policy `{name}`: {} sends {}.", names(events.iter().map(|e| &e.name).collect()), names(r.emits.iter().map(|(_, c)| &c.name).collect())));
    out.push(format!("pub async fn {}(app: AppState, event: Event) -> Result<(), Failure> {{", handler_fn(r.policy)));
    out.push("    let p = payload(&event);");
    out.push("    let commands = match event.ty() {");
    for (event, values) in events.iter().zip(&values) {
        out.push(format!("        {} => [", rust_string(&event.r#type)));
        for ((_, command), values) in r.emits.iter().zip(values) {
            out.push(format!("            {},", data(command, values)));
        }
        out.push("        ],");
    }
    out.push("        _ => return Ok(()),");
    out.push("    };");
    constraints(out, name, &r.policy.constraints, &events)?;
    let each: Vec<String> = (0..r.emits.len()).map(|i| format!("command_{i}")).collect();
    out.push(format!("    let [{}] = commands;", each.join(", ")));
    out.push("    // Policy, source event and command index: a replay of this reaction names the same cause.");
    for (index, (aggregate, command)) in r.emits.iter().enumerate() {
        let run = format!("crate::{}::{}::run_{}", ident(&aggregate.bounded_context), ident(&aggregate.name), ident(&command.name).trim_start_matches("r#"));
        out.push(format!("    let causation = reaction::causation_id({}, event.id(), {index});", rust_string(&group(r.policy))));
        out.push(format!("    let sent = {run}(&app, command_{index}, &causation, Some(&causation)).await;"));
        out.push(format!("    reaction::settled({}, &causation, sent)?;", rust_string(&format!("{}.{}.{}", command.domain, command.aggregate, command.name))));
    }
    out.push("    Ok(())");
    out.push("}");
    out.blank();
    let targets: Vec<Vec<String>> = values.iter().map(|values| targets(&r.emits, values)).collect();
    let key = key_fn(r.policy);
    let types: Vec<String> = events.iter().map(|e| rust_string(&e.r#type)).collect();
    let mut every_event = |about: &str, lane: String| {
        out.push(format!("/// The lane of `{name}`: {about}"));
        out.push(format!("pub fn {key}(event: &Event) -> Option<String> {{"));
        out.push(format!("    matches!(event.ty(), {}).then(|| {lane}.to_owned())", types.join(" | ")));
        out.push("}");
    };
    if targets.iter().any(|t| t.len() > 1) {
        every_event("one event acts on several aggregates, so its events are handled one after the other.", rust_string(name));
        return Ok(());
    }
    if targets.iter().all(Vec::is_empty) {
        every_event("its commands mint a fresh subject, so only the events of one source keep their order.", "event.subject()".to_owned());
        return Ok(());
    }
    let (first, _) = r.emits[0];
    let subject = format!("crate::{}::{}::subject", ident(&first.bounded_context), ident(&first.name));
    out.push(format!("/// The lane of `{name}`: the subject its commands act on; a command that mints one has the source subject's."));
    out.push(format!("pub fn {key}(event: &Event) -> Option<String> {{"));
    if targets.iter().any(|t| t.iter().any(|id| id.contains("p["))) {
        out.push("    let p = payload(event);");
    }
    out.push("    let id = match event.ty() {");
    for (event, targets) in events.iter().zip(&targets) {
        let id = targets.first().map_or_else(|| "json!(null)".to_owned(), |id| format!("json!({id})"));
        out.push(format!("        {} => {id},", rust_string(&event.r#type)));
    }
    out.push("        _ => return None,");
    out.push("    };");
    out.push(format!("    Some(id.as_str().map_or_else(|| event.subject().to_owned(), {subject}))"));
    out.push("}");
    Ok(())
}
