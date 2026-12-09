//! Dynamic consistency boundaries (0007) and the commands that are bound to one.

use esdm_feel::{Names, Node, Op, Type, Wanted, mismatch, read, reads_clock, schema_type};
use esdm_model::{Aggregate, Boundary, BoundaryKey, Command, Event, Findings, Model};

use super::{commands, names_of, one_of, publishes, text_type};

/// What the other gates need to know of a boundary. A prose one consults nothing.
#[derive(Default)]
pub struct Plan<'a> {
    pub findings: Findings,
    pub consulted: Vec<&'a Event>,
    /// The invariants as they are compiled: checked, so their filters and date comparisons are marked.
    pub invariants: Vec<(String, Node)>,
}

/// The keys of the criteria with the event fields they are compared with. Only `event.<field> = <key or literal>`
/// under `and` and `or` can be looked up in a store.
fn compared(node: &Node, event: &Event, keys: &[&str]) -> Result<Vec<(String, String)>, String> {
    let (l, r) = match node {
        Node::Or(l, r) | Node::And(l, r) => return Ok([compared(l, event, keys)?, compared(r, event, keys)?].concat()),
        Node::Bin { op: Op::Eq, l, r, .. } => (&**l, &**r),
        _ => return Err("only \"=\" comparisons are allowed".to_owned()),
    };
    let field = |node: &Node| match node {
        Node::Path { target, property } if matches!(&**target, Node::Id(root) if root == "event") => Some(property.clone()),
        _ => None,
    };
    let (field, other) = field(l).map(|f| (f, r)).or_else(|| field(r).map(|f| (f, l))).ok_or("a comparison needs event.<field> on one side")?;
    if !event.data.has(&field) {
        return Err(format!("\"{}\" has no data property \"{field}\"", event.name));
    }
    match other {
        Node::Id(key) if keys.contains(&key.as_str()) => Ok(vec![(key.clone(), field)]),
        Node::Id(name) => Err(format!("\"{name}\" is not a key of identifiedBy")),
        Node::Str(_) | Node::Num(_) | Node::Bool(_) => Ok(Vec::new()),
        _ => Err("the other side must be a key or a literal".to_owned()),
    }
}

fn is_bound(command: &Command, boundary: &Boundary) -> bool {
    command.boundary.as_deref() == Some(boundary.name.as_str()) && command.bounded_context == boundary.bounded_context
}

/// The type of what gives a field of a free-standing event its value: the command, else the key of its name.
fn given_type(command: &Command, name: &str, keys: &[BoundaryKey]) -> Type {
    let key = keys.iter().find(|k| k.name == name);
    let payload = key.filter(|k| k.source == "command-payload").and_then(|k| k.field.as_deref());
    match command.data.field(name).or_else(|| payload.and_then(|f| command.data.field(f))) {
        Some(field) => schema_type(&field.schema),
        None if key.is_some() => text_type(),
        None => Type::Any,
    }
}

/// The gate of the commands bound to a boundary (section 8), also for a boundary that is prose.
pub fn bound_commands(model: &Model) -> Vec<String> {
    let mut errors = Vec::new();
    for (aggregate, command) in commands(model) {
        let Some(name) = &command.boundary else { continue };
        let at = |code: &str, message: String| format!("0007 {code}: command \"{}\": {message}", command.name);
        let Some(boundary) = model.boundaries.iter().find(|b| is_bound(command, b)) else {
            errors.push(at("E7", format!("the boundary \"{name}\" does not exist in \"{}\"", command.bounded_context)));
            continue;
        };
        for key in boundary.keys.iter().filter(|k| k.source == "command-payload") {
            let source = key.field.as_deref().unwrap_or_default();
            match command.data.field(source) {
                None => errors.push(at("E6", format!("it has no \"{source}\" for the key \"{}\"", key.name))),
                Some(f) if !f.required && !f.has_default => errors.push(at("E6", format!("\"{source}\" fills the key \"{}\" and is not required", key.name))),
                Some(_) => {}
            }
        }
        for event in command.publishes.iter().filter_map(|e| aggregate.event(e)) {
            for field in &event.data {
                let given = command.data.field(&field.name).is_some_and(|f| f.required || f.has_default);
                if field.required && !field.has_default && !given && !boundary.keys.iter().any(|k| k.name == field.name) {
                    errors.push(at("E9", format!("nothing fills the required \"{}\" of \"{}\"", field.name, event.name)));
                }
            }
            for field in &event.data {
                if let Some(other) = mismatch(&given_type(command, &field.name, &boundary.keys), &schema_type(&field.schema)) {
                    errors.push(at("E9", format!("what fills \"{}\" of \"{}\" {other}", field.name, event.name)));
                }
            }
        }
    }
    errors
}

/// Reads a boundary with every check of section 5.
pub fn plan<'a>(boundary: &Boundary, model: &'a Model) -> Plan<'a> {
    let mut plan = Plan::default();
    let at = |code: &str, message: String| format!("0007 {code}: boundary \"{}\": {message}", boundary.name);
    if !boundary.feel {
        plan.findings.warnings.push(at("W4", "its rules are prose, so it is not compiled and checks nothing".to_owned()));
        return plan;
    }
    let Findings { errors, warnings } = &mut plan.findings;
    let keys: Vec<&str> = boundary.keys.iter().map(|k| k.name.as_str()).collect();
    for key in &boundary.keys {
        if ["event", "events", "type", "data", "item"].contains(&key.name.as_str()) || key.name.contains('-') {
            errors.push(at("E3", format!("key \"{}\" cannot be used in FEEL", key.name)));
        }
        if key.source == "generated" && key.generator.as_deref() != Some("uuid") {
            let generator = key.generator.as_deref().unwrap_or_default();
            errors.push(at("E8", format!("key \"{}\" names the generator \"{generator}\", only \"uuid\" is known", key.name)));
        }
    }
    let all = commands(model);
    let mut scopes = vec![boundary.keys.iter().filter(|k| k.source != "command-payload").map(|k| (k.name.as_str(), text_type())).collect()];
    for (_, command) in all.iter().filter(|(_, c)| is_bound(c, boundary)) {
        let of = |k: &BoundaryKey| k.field.as_deref().and_then(|f| command.data.field(f)).map(|f| (k.name.clone(), schema_type(&f.schema)));
        scopes.push(boundary.keys.iter().filter_map(of).collect::<Names>());
    }
    let mut key_types = Names::union(&scopes);
    // A key that no command and no criteria give a type is open.
    let with_keys = |types: &Names| keys.iter().map(|k| (*k, types.get(k).cloned().unwrap_or(Type::Any))).collect::<Names>();

    let mut in_criteria: Vec<String> = Vec::new();
    for (i, consult) in boundary.consults.iter().enumerate() {
        let name = &consult.event.event;
        if boundary.consults[..i].iter().any(|c| c.event.event == *name) {
            errors.push(at("E4", format!("event \"{name}\" is consulted twice")));
        }
        if consult.event.bounded_context != boundary.bounded_context {
            errors.push(at("E5", format!("event \"{name}\" lies in another bounded context")));
        }
        let Some(event) = model.event(&consult.event) else {
            errors.push(at("E1", format!("consulted event \"{name}\" does not exist")));
            continue;
        };
        let fields = names_of(&event.data);
        let (node, wrong) = read(&consult.criteria, &with_keys(&key_types).and("event", Type::Object(Some(fields.clone()))), Wanted::Predicate);
        let pairs = match node {
            Some(node) => compared(&node, event, &keys).and_then(|pairs| if wrong.is_empty() { Ok(pairs) } else { Err(wrong.join(", ")) }),
            None => Err(wrong.join(", ")),
        };
        match pairs {
            Err(message) => errors.push(at("E1", format!("criteria of \"{name}\": {message}"))),
            Ok(pairs) => {
                for (key, field) in pairs {
                    // A key is what it is compared with: the next criteria and the invariants see its type.
                    if let (None, Some(ty)) = (key_types.get(&key), fields.get(&field)) {
                        key_types.set(&key, ty.clone());
                    }
                    in_criteria.push(key);
                }
                plan.consulted.push(event);
            }
        }
    }

    let data = Names::union(&plan.consulted.iter().map(|e| names_of(&e.data)).collect::<Vec<_>>());
    let kinds = one_of(boundary.consults.iter().map(|c| c.event.event.as_str()).collect());
    let item = Names::default().and("type", kinds).and("data", Type::Object(Some(data)));
    let scope = with_keys(&key_types).and("events", Type::List(Box::new(Type::Object(Some(item)))));
    for invariant in &boundary.invariants {
        let (node, wrong) = read(&invariant.rule, &scope, Wanted::Predicate);
        errors.extend(wrong.into_iter().map(|message| at("E2", format!("invariant \"{}\": {message}", invariant.name))));
        let Some(node) = node else { continue };
        let clock = reads_clock(&node);
        plan.invariants.push((invariant.name.clone(), node));
        if clock {
            warnings.push(at("W5", format!("invariant \"{}\" reads the clock, so time alone can break it", invariant.name)));
        }
    }

    if boundary.invariants.is_empty() {
        warnings.push(at("W1", "no invariants, so it checks nothing".to_owned()));
    }
    for event in plan.consulted.iter().filter(|e| !all.iter().any(|(a, c)| publishes(a, c, e))) {
        warnings.push(at("W2", format!("no command publishes \"{}\"", event.name)));
    }
    let of_aggregate = |(a, c): &(&Aggregate, &Command)| c.boundary.as_deref() != Some(boundary.name.as_str()) && plan.consulted.iter().any(|e| publishes(a, c, e));
    if all.iter().any(of_aggregate) {
        for key in boundary.keys.iter().filter(|k| k.source == "command-payload" && !in_criteria.contains(&k.name)) {
            warnings.push(at("W3", format!("key \"{}\" appears in no criteria, so a command of an aggregate cannot fill it", key.name)));
        }
    }
    plan
}
