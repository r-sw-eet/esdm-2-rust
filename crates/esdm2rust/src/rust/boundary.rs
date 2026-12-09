//! Dynamic consistency boundaries (proposal 0007): what `src/boundaries.rs` holds. For each event a
//! write appends, the boundaries that consult it name the instances it touches; each instance is
//! read, its invariants evaluated over the stored and the new events, and the write carries one
//! append condition per instance.

use esdm_feel::{Binding, Emitter, FeelType, Node, Op};
use esdm_model::names::camel;
use esdm_model::{Aggregate, Boundary, BoundaryKey, Command, Event, Model};

use super::Lines;
use super::types::rust_string;

/// A boundary whose strings are FEEL; prose ones are skipped (section 7).
pub fn active(model: &Model) -> Vec<&Boundary> {
    model.boundaries.iter().filter(|b| b.feel).collect()
}

/// The boundary a command is bound to (section 8).
pub fn bound<'a>(model: &'a Model, command: &Command) -> Option<&'a Boundary> {
    model.boundaries.iter().find(|b| command.boundary.as_deref() == Some(b.name.as_str()) && command.bounded_context == b.bounded_context)
}

/// Whether a write of this command is checked: it is bound to a boundary or publishes an event that one consults.
pub fn checks(model: &Model, aggregate: &Aggregate, command: &Command) -> bool {
    bound(model, command).is_some_and(|b| b.feel)
        || active(model).iter().any(|b| {
            b.consults.iter().any(|c| {
                c.event.bounded_context == aggregate.bounded_context
                    && c.event.aggregate == aggregate.name
                    && command.publishes.contains(&c.event.event)
            })
        })
}

/// What an event field must equal in one way of a criteria.
#[derive(Debug, Clone, PartialEq)]
enum Wanted {
    Key(String),
    /// A value of the model, as a Rust expression.
    Fixed(String),
}

/// One way a criteria picks an instance: the event fields and what each must equal.
type Alternative = Vec<(String, Wanted)>;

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
        Node::Bin { op: Op::Eq, l, r, .. } => {
            let (field, other) = match (event_field(l), event_field(r)) {
                (Some(f), None) => (f, &**r),
                (None, Some(f)) => (f, &**l),
                _ => return Err("a comparison needs exactly one event.<field>".to_owned()),
            };
            if !event.data.has(&field) {
                return Err(format!("event {} has no field {field}", event.name));
            }
            match other {
                Node::Id(key) if keys.contains(&key.as_str()) => Ok(vec![vec![(field, Wanted::Key(key.clone()))]]),
                Node::Id(name) => Err(format!("{name} is no key of identifiedBy")),
                other => Ok(vec![vec![(field, Wanted::Fixed(literal(other)?))]]),
            }
        }
        other => Err(format!("{other:?} is not a selector of section 1")),
    }
}

fn literal(node: &Node) -> Result<String, String> {
    Ok(match node {
        Node::Str(s) => format!("serde_json::Value::from({})", rust_string(s)),
        Node::Num(n) if n.fract() == 0.0 && n.is_finite() => format!("serde_json::Value::from({}_i64)", *n as i64),
        Node::Num(n) => format!("serde_json::Value::from({n:?}_f64)"),
        Node::Bool(b) => format!("serde_json::Value::from({b})"),
        _ => return Err("compare with a key or a literal".to_owned()),
    })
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
        Node::Bin { op: Op::Eq, l, r, .. } => {
            let (field, other) = match (event_field(l), event_field(r)) {
                (Some(f), _) => (f, &**r),
                (None, Some(f)) => (f, &**l),
                _ => return Err("no event field".to_owned()),
            };
            let value = match other {
                Node::Id(key) => format!("keys[{}].clone()", rust_string(key)),
                other => literal(other)?,
            };
            format!("dcb::Filter::Eq({}, {value})", rust_string(&camel(&field)))
        }
        other => return Err(format!("{other:?} is not a selector")),
    })
}

/// The call that finds the instance of one way, unless it leaves a key open. A static key has its text whoever writes.
fn instance(boundary: &Boundary, way: &Alternative) -> Option<String> {
    let fixed = |key: &BoundaryKey| (key.source == "static").then(|| format!("serde_json::json!({})", key.value.clone().unwrap_or_default()));
    let named = |name: &str| boundary.keys.iter().find(|k| k.name == name);
    let (mut asked, mut given) = (Vec::new(), Vec::new());
    for (field, wanted) in way {
        let field = rust_string(&camel(field));
        match wanted {
            Wanted::Fixed(value) => asked.push(format!("({field}, {value})")),
            Wanted::Key(key) => match named(key).and_then(fixed) {
                Some(value) => asked.push(format!("({field}, {value})")),
                None => given.push(format!("({}, {field})", rust_string(key))),
            },
        }
    }
    let open = |k: &&BoundaryKey| k.source != "static" && !way.iter().any(|(_, wanted)| *wanted == Wanted::Key(k.name.clone()));
    if boundary.keys.iter().any(|k| open(&k)) {
        return None;
    }
    let fixed: Vec<String> = boundary.keys.iter().filter_map(|k| fixed(k).map(|value| format!("({}, {value})", rust_string(&k.name)))).collect();
    Some(format!("dcb::found(data, &[{}], &[{}], &[{}])", asked.join(", "), given.join(", "), fixed.join(", ")))
}

/// `src/boundaries.rs`.
pub fn module(model: &Model) -> Result<String, String> {
    let mut out = Lines::default();
    out.push("use crate::dcb::{self, Boundary};");
    out.blank();
    out.push("/// The consistency boundaries of the model; every write that touches one is checked against it.");
    out.push("pub static BOUNDARIES: &[Boundary] = &[");
    let emitter = Emitter::default();
    for boundary in active(model) {
        let keys: Vec<&str> = boundary.keys.iter().map(|k| k.name.as_str()).collect();
        let key_scope = |name: &str| -> Option<Binding> {
            keys.contains(&name).then(|| Binding::new(format!("keys[{}]", rust_string(name)), FeelType::Any, false))
        };
        let (mut touched, mut clauses, mut members) = (Vec::new(), Vec::new(), Vec::new());
        for consult in &boundary.consults {
            let event = model.event(&consult.event).ok_or("checked by the gates")?;
            let ty = rust_string(&event.r#type);
            let node = esdm_feel::parse(&consult.criteria).map_err(|e| e.to_string())?;
            let ways = alternatives(&node, &keys, event)?.into_iter().filter_map(|way| instance(boundary, &way));
            let builds: Vec<String> = ways.collect();
            if !builds.is_empty() {
                touched.push(format!("            {ty} => [{}].into_iter().flatten().collect(),", builds.join(", ")));
            }
            clauses.push(format!("dcb::Clause {{ ty: {ty}, filter: {} }}", filter(&node)?));
            let scope = |name: &str| -> Option<Binding> {
                if name == "event" { Some(Binding::new("data", FeelType::Any, false)) } else { key_scope(name) }
            };
            let test = emitter.guard(&node, &scope).map_err(|e| e.to_string())?;
            members.push(format!("            {ty} => {test}.then_some({}),", rust_string(&event.name)));
        }
        out.push("    Boundary {");
        out.push(format!("        name: {},", rust_string(&boundary.name)));
        if touched.is_empty() {
            out.push("        touched: |_, _| Vec::new(),");
        } else {
            out.push("        touched: |ty, data| match ty {");
            touched.into_iter().for_each(|line| out.push(line));
            out.push("            _ => Vec::new(),");
            out.push("        },");
        }
        out.push(format!("        selector: |keys| vec![{}],", clauses.join(", ")));
        out.push("        member: |keys, ty, data| match ty {");
        members.into_iter().for_each(|line| out.push(line));
        out.push("            _ => None,");
        out.push("        },");
        out.push("        invariants: &[");
        for (name, node) in crate::gates::boundaries::plan(boundary, model).invariants {
            let scope = |name: &str| -> Option<Binding> {
                if name == "events" { Some(Binding::new("events", FeelType::Any, false)) } else { key_scope(name) }
            };
            let test = emitter.guard(&node, &scope).map_err(|e| e.to_string())?;
            let named = |name: &'static str| if test.contains(name) { name } else { "_" };
            out.push(format!("            ({}, |{}, {}| {test}),", rust_string(&name), named("keys"), named("events")));
        }
        out.push("        ],");
        out.push("    },");
    }
    out.push("];");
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
        let key = || Wanted::Key("email".to_owned());
        // A change frees the old address and takes the new one: both instances are checked.
        assert_eq!(alts, vec![vec![("oldEmail".to_owned(), key())], vec![("newEmail".to_owned(), key())]]);
        let and = esdm_feel::parse("event.oldEmail = email and event.newEmail = \"x\"").unwrap();
        let fixed = Wanted::Fixed("serde_json::Value::from(\"x\")".to_owned());
        assert_eq!(alternatives(&and, &["email"], &e).unwrap(), vec![vec![("oldEmail".to_owned(), key()), ("newEmail".to_owned(), fixed)]]);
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
            r#"dcb::Filter::Any(vec![dcb::Filter::All(vec![dcb::Filter::Eq("email", keys["email"].clone()), dcb::Filter::Eq("kind", serde_json::Value::from("user"))]), dcb::Filter::Eq("age", serde_json::Value::from(3_i64))])"#
        );
    }

}
