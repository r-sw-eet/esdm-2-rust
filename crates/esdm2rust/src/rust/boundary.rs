//! Dynamic consistency boundaries (proposal 0007): what `src/boundaries.rs` holds. For each event a
//! write appends, the boundaries that consult it name the instances it touches; each instance is
//! read, its invariants evaluated over the stored and the new events, and the write carries one
//! append condition per instance.

use std::collections::HashMap;

use esdm_feel::{Binding, Emitter, FeelType, Node, Op};
use esdm_model::names::camel;
use esdm_model::{Aggregate, Boundary, Command, Event, Model};

use super::Lines;
use super::types::rust_string;

/// A boundary whose strings are FEEL; prose ones are skipped (section 7).
pub fn active(model: &Model) -> Vec<&Boundary> {
    model.boundaries.iter().filter(|b| b.feel).collect()
}

/// The boundaries skipped because their strings are prose, for the warning.
pub fn skipped(model: &Model) -> Vec<&str> {
    model.boundaries.iter().filter(|b| !b.feel).map(|b| b.name.as_str()).collect()
}

/// Whether a write of this command is checked: it publishes an event some boundary consults.
pub fn checks(model: &Model, aggregate: &Aggregate, command: &Command) -> bool {
    active(model).iter().any(|b| {
        b.consults.iter().any(|c| {
            c.event.bounded_context == aggregate.bounded_context
                && c.event.aggregate == aggregate.name
                && command.publishes.contains(&c.event.event)
        })
    })
}

/// One way a criteria picks an instance: each key and the event field that fills it.
type Alternative = Vec<(String, String)>;

/// The criteria in disjunctive form: `event.a = k or event.b = k` gives two instances.
fn alternatives(node: &Node, keys: &[&str], event: &Event) -> Result<Vec<Alternative>, String> {
    match node {
        Node::Or(l, r) => {
            let mut out = alternatives(l, keys, event)?;
            out.extend(alternatives(r, keys, event)?);
            Ok(out)
        }
        Node::And(l, r) => {
            let (l, r) = (alternatives(l, keys, event)?, alternatives(r, keys, event)?);
            Ok(l.iter().flat_map(|a| r.iter().map(move |b| a.iter().chain(b).cloned().collect())).collect())
        }
        Node::Bin { op: Op::Eq, l, r } => {
            let (field, other) = match (event_field(l), event_field(r)) {
                (Some(f), None) => (f, &**r),
                (None, Some(f)) => (f, &**l),
                _ => return Err("a comparison needs exactly one event.<field>".to_owned()),
            };
            if !event.data.has(&field) {
                return Err(format!("event {} has no field {field}", event.name));
            }
            match other {
                Node::Id(key) if keys.contains(&key.as_str()) => Ok(vec![vec![(key.clone(), field)]]),
                Node::Id(name) => Err(format!("{name} is no key of identifiedBy")),
                Node::Str(_) | Node::Num(_) | Node::Bool(_) => Ok(vec![Vec::new()]),
                _ => Err("compare with a key or a literal".to_owned()),
            }
        }
        other => Err(format!("{other:?} is not a selector of section 1")),
    }
}

fn event_field(node: &Node) -> Option<String> {
    match node {
        Node::Path { target, property } if **target == Node::Id("event".to_owned()) => Some(property.clone()),
        _ => None,
    }
}

/// The criteria as a store-neutral `dcb::Filter` expression; each store renders it in its own
/// query language, so a key value is never spliced into query text here.
fn filter(node: &Node) -> Result<String, String> {
    Ok(match node {
        Node::Or(l, r) | Node::And(l, r) => {
            let word = if matches!(node, Node::Or(..)) { "Any" } else { "All" };
            format!("dcb::Filter::{word}(vec![{}, {}])", filter(l)?, filter(r)?)
        }
        Node::Bin { op: Op::Eq, l, r } => {
            let (field, other) = match (event_field(l), event_field(r)) {
                (Some(f), _) => (f, &**r),
                (None, Some(f)) => (f, &**l),
                _ => return Err("no event field".to_owned()),
            };
            let value = match other {
                Node::Id(key) => format!("keys[{}].clone()", rust_string(key)),
                Node::Str(s) => format!("Value::from({})", rust_string(s)),
                Node::Num(n) if n.fract() == 0.0 && n.is_finite() => format!("Value::from({}_i64)", *n as i64),
                Node::Num(n) => format!("Value::from({n:?}_f64)"),
                Node::Bool(b) => format!("Value::from({b})"),
                _ => return Err("compare with a key or a literal".to_owned()),
            };
            format!("dcb::Filter::Eq({}, {value})", rust_string(&camel(&field)))
        }
        other => return Err(format!("{other:?} is not a selector")),
    })
}

/// E1 to E5 of the boundary gate.
pub fn validate(model: &Model, boundary: &Boundary) -> Result<(), String> {
    let fail = |code: &str, why: String| Err(format!("boundary {} ({code}): {why}", boundary.name));
    for key in &boundary.keys {
        if ["event", "events", "type", "data"].contains(&key.name.as_str()) || key.name.contains('-') {
            return fail("E3", format!("key {} cannot be a FEEL name here", key.name));
        }
    }
    let keys: Vec<&str> = boundary.keys.iter().map(|k| k.name.as_str()).collect();
    let mut seen = Vec::new();
    let mut key_types: Vec<(&str, &str)> = Vec::new();
    for consult in &boundary.consults {
        if consult.event.bounded_context != boundary.bounded_context {
            return fail("E5", format!("{} is an event of another bounded context", consult.event.event));
        }
        if seen.contains(&consult.event.event) {
            return fail("E4", format!("{} is consulted twice", consult.event.event));
        }
        seen.push(consult.event.event.clone());
        let Some(event) = model.event(&consult.event) else {
            return fail("E1", format!("no event {}", consult.event.event));
        };
        let node = esdm_feel::parse(&consult.criteria).map_err(|e| format!("boundary {} (E1): {e}", boundary.name))?;
        // A key takes its value from the consulted event's field it is compared with (0007 section 3).
        for (key, field) in alternatives(&node, &keys, event).map_err(|e| format!("boundary {} (E1): {e}", boundary.name))?.concat() {
            if let (Some(key), Some(declared)) = (keys.iter().find(|k| **k == key), event.data.field(&field)) {
                key_types.retain(|(k, _)| k != key);
                key_types.push((key, declared.json_type.as_str()));
            }
        }
    }
    // A command the boundary guards or that is bound to it reads a key from its payload: a key no criteria typed
    // takes that field's type. A boundary is named for itself, so the bound commands alone never suffice.
    let guarded = model.aggregates().into_iter().filter(|a| a.bounded_context == boundary.bounded_context).flat_map(|a| {
        a.commands.iter().filter(move |c| boundary.consults.iter().any(|consult| consult.event.aggregate == a.name && c.publishes.contains(&consult.event.event)))
    });
    let bound: Vec<&Command> = model.aggregates().into_iter().filter(|a| a.bounded_context == boundary.bounded_context && a.name == boundary.name).flat_map(|a| a.commands.iter()).collect();
    for command in guarded.chain(bound.iter().copied()) {
        for key in &boundary.keys {
            let Some(declared) = key.field.as_ref().and_then(|field| command.data.field(field)) else { continue };
            if !key_types.iter().any(|(k, _)| *k == key.name) {
                key_types.push((key.name.as_str(), declared.json_type.as_str()));
            }
        }
    }
    for invariant in &boundary.invariants {
        let node = esdm_feel::parse(&invariant.rule).map_err(|e| format!("boundary {} (E2): {e}", boundary.name))?;
        let mut allowed = keys.clone();
        allowed.push("events");
        let mut errors = esdm_feel::validation_errors(&node, &allowed, &[]);
        errors.extend(esdm_feel::arithmetic_errors(&node, &key_types));
        if !errors.is_empty() {
            return fail("E2", format!("{}: {}", invariant.name, errors.join("; ")));
        }
    }
    for key in boundary.keys.iter().filter(|k| k.source == "command-payload") {
        let Some(field) = &key.field else { continue };
        if let Some(command) = bound.iter().find(|c| !c.data.has(field)) {
            return fail("E6", format!("command \"{}\" lacks \"{field}\"", command.name));
        }
    }
    Ok(())
}

/// `src/boundaries.rs`.
pub fn module(model: &Model) -> Result<String, String> {
    let mut out = Lines::default();
    out.push("use serde_json::{Map, Value};");
    out.blank();
    out.push("use crate::dcb;");
    out.push("use crate::error::ApiError;");
    out.push("use crate::store::{Precondition, Store};");
    out.blank();
    let emitter = Emitter::default();
    let mut names: Vec<(String, String)> = Vec::new();
    let mut checks = Vec::new();
    for boundary in active(model) {
        validate(model, boundary)?;
        let keys: Vec<&str> = boundary.keys.iter().map(|k| k.name.as_str()).collect();
        let key_scope = |name: &str| -> Option<Binding> {
            keys.contains(&name).then(|| Binding::new(format!("keys[{}]", rust_string(name)), FeelType::Any, false))
        };
        let f = super::types::ident(&boundary.name).trim_start_matches("r#").to_owned();
        out.push(format!("/// Boundary `{}`: every instance the new events touch, checked; one condition each.", boundary.name));
        out.push(format!("async fn {f}(store: &Store, command: &str, new: &[(String, Value)]) -> Result<Vec<Precondition>, ApiError> {{"));
        out.push("    let instances = dcb::plan(new, |ty, data| match ty {");
        let mut selectors = Vec::new();
        let mut members = Vec::new();
        for consult in &boundary.consults {
            let event = model.event(&consult.event).ok_or("checked by validate")?;
            if !names.iter().any(|(t, _)| *t == event.r#type) {
                names.push((event.r#type.clone(), event.name.clone()));
            }
            let node = esdm_feel::parse(&consult.criteria).map_err(|e| e.to_string())?;
            let full: Vec<Alternative> =
                alternatives(&node, &keys, event)?.into_iter().filter(|a| keys.iter().all(|k| a.iter().any(|(n, _)| n == k))).collect();
            let builds: Vec<String> = full
                .iter()
                .map(|alt| {
                    let entries: Vec<String> =
                        alt.iter().map(|(k, field)| format!("({}.to_owned(), data[{}].clone())", rust_string(k), rust_string(&camel(field)))).collect();
                    format!("Map::from_iter([{}])", entries.join(", "))
                })
                .collect();
            out.push(format!("        {} => vec![{}],", rust_string(&event.r#type), builds.join(", ")));
            selectors.push(format!("dcb::Clause {{ ty: {}, filter: {} }}", rust_string(&event.r#type), filter(&node)?));
            let scope = |name: &str| -> Option<Binding> {
                if name == "event" { Some(Binding::new("data", FeelType::Any, false)) } else { key_scope(name) }
            };
            let test = emitter.guard(&node, &scope).map_err(|e| e.to_string())?;
            members.push((event.r#type.clone(), test));
        }
        out.push("        _ => Vec::new(),");
        out.push("    });");
        out.push("    let mut conditions = Vec::new();");
        out.push("    for keys in instances {");
        out.push(format!("        let selector = vec![{}];", selectors.join(", ")));
        out.push("        let new = new.to_vec();");
        out.push("        let command = command.to_owned();");
        out.push("        let judge: dcb::Judge = Box::new(move |stored: &[(String, Value)]| {");
        out.push("            let mut events: Vec<Value> = Vec::new();");
        out.push("            for (ty, data) in stored.iter().chain(&new) {");
        out.push("                let belongs = match ty.as_str() {");
        for (ty, test) in &members {
            out.push(format!("                    {} => {test},", rust_string(ty)));
        }
        out.push("                    _ => false,");
        out.push("                };");
        out.push("                if belongs {");
        out.push("                    events.push(dcb::item(event_name(ty), data));");
        out.push("                }");
        out.push("            }");
        out.push("            let events = Value::Array(events);");
        for invariant in &boundary.invariants {
            let node = esdm_feel::parse(&invariant.rule).map_err(|e| e.to_string())?;
            let scope = |name: &str| -> Option<Binding> {
                if name == "events" { Some(Binding::new("events", FeelType::Any, false)) } else { key_scope(name) }
            };
            let test = emitter.guard(&node, &scope).map_err(|e| e.to_string())?;
            out.push(format!("            // {}", invariant.name));
            out.push(format!("            if !{test} {{"));
            out.push(format!(
                "                return Err(dcb::refuse(&command, {}, {}));",
                rust_string(&boundary.name),
                rust_string(&invariant.name)
            ));
            out.push("            }");
        }
        out.push("            Ok(())");
        out.push("        });");
        out.push("        conditions.push(dcb::guard(store, selector, judge).await?);");
        out.push("    }");
        out.push("    Ok(conditions)");
        out.push("}");
        out.blank();
        checks.push((f, boundary.name.clone(), boundary.consults.iter().map(|c| c.event.clone()).collect::<Vec<_>>()));
    }
    out.push("fn event_name(ty: &str) -> &'static str {");
    out.push("    match ty {");
    for (ty, name) in &names {
        out.push(format!("        {} => {},", rust_string(ty), rust_string(name)));
    }
    out.push("        _ => \"\",");
    out.push("    }");
    out.push("}");
    out.blank();
    let mut by_type: HashMap<String, Vec<String>> = HashMap::new();
    for (f, _, events) in &checks {
        for r in events {
            if let Some(event) = model.event(r) {
                by_type.entry(event.r#type.clone()).or_default().push(f.clone());
            }
        }
    }
    out.push("/// The append conditions of every boundary the new events touch (section 4, steps 2 to 4).");
    out.push("pub async fn check(store: &Store, command: &str, new: &[(String, Value)]) -> Result<Vec<Precondition>, ApiError> {");
    out.push("    let mut conditions = Vec::new();");
    for (f, _, _) in &checks {
        out.push(format!("    conditions.extend({f}(store, command, new).await?);"));
    }
    out.push("    Ok(conditions)");
    out.push("}");
    out.blank();
    out.push("/// The boundary a lost race is reported on: the first one the new events touch.");
    out.push("pub fn boundary_of(new: &[(String, Value)]) -> &'static str {");
    out.push("    for (ty, _) in new {");
    out.push("        match ty.as_str() {");
    let mut types: Vec<_> = by_type.into_iter().collect();
    types.sort();
    for (ty, fs) in types {
        let name = checks.iter().find(|(f, _, _)| *f == fs[0]).map(|(_, n, _)| n.clone()).unwrap_or_default();
        out.push(format!("            {} => return {},", rust_string(&ty), rust_string(&name)));
    }
    out.push("            _ => {}");
    out.push("        }");
    out.push("    }");
    out.push("    \"\"");
    out.push("}");
    Ok(out.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use esdm_model::Schema;
    use serde_json::json;

    fn event(fields: &[&str]) -> Event {
        let properties: serde_json::Map<String, serde_json::Value> = fields.iter().map(|f| ((*f).to_owned(), json!({"type": "string"}))).collect();
        Event {
            name: "email-changed".into(),
            domain: "d".into(),
            bounded_context: "c".into(),
            aggregate: "user".into(),
            data: Schema::from_raw(json!({ "properties": properties }).as_object().unwrap()),
            lifecycle: esdm_model::Lifecycle::Mutate,
            r#type: "d.user.email-changed".into(),
        }
    }

    #[test]
    fn an_or_criteria_touches_one_instance_per_side() {
        let e = event(&["oldEmail", "newEmail"]);
        let node = esdm_feel::parse("event.oldEmail = email or event.newEmail = email").unwrap();
        let alts = alternatives(&node, &["email"], &e).unwrap();
        // A change frees the old address and takes the new one: both instances are checked.
        assert_eq!(alts, vec![vec![("email".to_owned(), "oldEmail".to_owned())], vec![("email".to_owned(), "newEmail".to_owned())]]);
        let and = esdm_feel::parse("event.oldEmail = email and event.newEmail = \"x\"").unwrap();
        assert_eq!(alternatives(&and, &["email"], &e).unwrap(), vec![vec![("email".to_owned(), "oldEmail".to_owned())]]);
    }

    #[test]
    fn criteria_outside_section_1_are_refused() {
        let e = event(&["email"]);
        let refused = |text: &str| alternatives(&esdm_feel::parse(text).unwrap(), &["email"], &e).is_err();
        assert!(refused("event.email != email"), "only equality is a selector");
        assert!(refused("event.nope = email"), "the event must declare the field");
        assert!(refused("event.email = other"), "other is no key");
        assert!(refused("contains(event.email, email)"));
    }

    #[test]
    fn the_selector_carries_key_values_as_data_not_query_text() {
        let node = esdm_feel::parse("event.email = email and event.kind = \"user\" or event.age = 3").unwrap();
        // A key spliced into query text would let a value end the literal and add a clause.
        assert_eq!(
            filter(&node).unwrap(),
            r#"dcb::Filter::Any(vec![dcb::Filter::All(vec![dcb::Filter::Eq("email", keys["email"].clone()), dcb::Filter::Eq("kind", Value::from("user"))]), dcb::Filter::Eq("age", Value::from(3_i64))])"#
        );
    }

}
