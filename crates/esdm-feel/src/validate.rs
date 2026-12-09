use crate::ast::{Node, Op};
use crate::error::ValidationError;

/// Arity of every function the parser can produce.
pub fn arity(func: &str) -> Option<usize> {
    Some(match func {
        "today" | "now" => 0,
        "date" | "duration" | "count" | "sum" => 1,
        "starts with" | "ends with" | "contains" | "list contains" => 2,
        _ => return None,
    })
}

/// Binds identifiers against the allowed fields and runs the arithmetic gate of 0002's
/// 2026-08-14 amendment. `types` maps a field to its model `jsonType`; an absent entry skips the type check.
pub fn validate(
    ast: &Node,
    allowed: &[&str],
    types: &[(&str, &str)],
) -> Result<(), ValidationError> {
    let errors = validation_errors(ast, allowed, types);
    if errors.is_empty() {
        Ok(())
    } else {
        Err(ValidationError { errors })
    }
}

/// The same checks as [`validate`], as the plain list of messages (empty means valid).
pub fn validation_errors(ast: &Node, allowed: &[&str], types: &[(&str, &str)]) -> Vec<String> {
    let mut errors = Vec::new();
    bind(ast, allowed, &mut errors);
    arithmetic(ast, types, &mut errors);
    errors
}

/// The arithmetic gate alone (nimbus `arithmeticFeel`), for sites with their own binder.
pub fn arithmetic_errors(ast: &Node, types: &[(&str, &str)]) -> Vec<String> {
    let mut errors = Vec::new();
    arithmetic(ast, types, &mut errors);
    errors
}

/// The `state.<p>` and `event.<p>` properties an expression reads, and every other free name.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Roots {
    pub state: std::collections::BTreeSet<String>,
    pub event: std::collections::BTreeSet<String>,
    pub other: std::collections::BTreeSet<String>,
}

pub fn roots(ast: &Node) -> Roots {
    let mut out = Roots::default();
    collect_roots(ast, &mut out, &[]);
    out
}

fn collect_roots(node: &Node, out: &mut Roots, locals: &[&str]) {
    match node {
        Node::Path { target, property } => match &**target {
            Node::Id(root) if root == "state" => {
                out.state.insert(property.clone());
            }
            Node::Id(root) if root == "event" => {
                out.event.insert(property.clone());
            }
            _ => collect_roots(target, out, locals),
        },
        Node::Id(name) => {
            if !locals.contains(&name.as_str()) {
                out.other.insert(name.clone());
            }
        }
        Node::Or(l, r) | Node::And(l, r) | Node::Bin { l, r, .. } => {
            collect_roots(l, out, locals);
            collect_roots(r, out, locals);
        }
        Node::Not(e) | Node::Neg(e) => collect_roots(e, out, locals),
        Node::Call { args, .. } => args.iter().for_each(|a| collect_roots(a, out, locals)),
        Node::Cond { c, a, b } => {
            collect_roots(c, out, locals);
            collect_roots(a, out, locals);
            collect_roots(b, out, locals);
        }
        Node::In { e, list, .. } => {
            collect_roots(e, out, locals);
            list.iter().for_each(|item| collect_roots(item, out, locals));
        }
        Node::Quant { variable, collection, predicate, .. } => {
            collect_roots(collection, out, locals);
            let mut inner = locals.to_vec();
            inner.push(variable);
            collect_roots(predicate, out, &inner);
        }
        Node::Filter { list, predicate, .. } => {
            collect_roots(list, out, locals);
            collect_roots(predicate, out, locals);
        }
        Node::Context(entries) => entries.iter().for_each(|(_, v)| collect_roots(v, out, locals)),
        Node::Str(_) | Node::Num(_) | Node::Bool(_) | Node::Null => {}
    }
}

fn arithmetic(node: &Node, types: &[(&str, &str)], errors: &mut Vec<String>) {
    match node {
        Node::Bin { op, l, r, .. } => {
            if op.is_arithmetic() {
                operand(l, types, errors);
                operand(r, types, errors);
                if *op == Op::Div && matches!(**r, Node::Num(v) if v == 0.0) {
                    errors.push("division by a literal zero".to_owned());
                }
            }
            arithmetic(l, types, errors);
            arithmetic(r, types, errors);
        }
        Node::Or(l, r) | Node::And(l, r) => {
            arithmetic(l, types, errors);
            arithmetic(r, types, errors);
        }
        Node::Neg(e) => {
            operand(e, types, errors);
            arithmetic(e, types, errors);
        }
        Node::Not(e) => arithmetic(e, types, errors),
        Node::Call { args, .. } => args.iter().for_each(|a| arithmetic(a, types, errors)),
        Node::Filter { list, predicate, .. } => {
            arithmetic(list, types, errors);
            arithmetic(predicate, types, errors);
        }
        Node::Context(entries) => entries
            .iter()
            .for_each(|(_, v)| arithmetic(v, types, errors)),
        Node::Quant {
            collection,
            predicate,
            ..
        } => {
            arithmetic(collection, types, errors);
            arithmetic(predicate, types, errors);
        }
        Node::Cond { c, a, b } => {
            arithmetic(c, types, errors);
            arithmetic(a, types, errors);
            arithmetic(b, types, errors);
        }
        Node::In { e, list, .. } => {
            arithmetic(e, types, errors);
            list.iter().for_each(|item| arithmetic(item, types, errors));
        }
        _ => {}
    }
}

fn operand(node: &Node, types: &[(&str, &str)], errors: &mut Vec<String>) {
    // `state.returned` and `event.dueAt` are typed by their qualified path, a bare name by itself.
    let qualified = match node {
        Node::Id(name) => Some(name.clone()),
        Node::Path { target, property } => match &**target {
            Node::Id(root) => Some(format!("{root}.{property}")),
            _ => None,
        },
        _ => None,
    };
    match node {
        _ if qualified.is_some() => {
            let name = qualified.unwrap_or_default();
            let declared = types
                .iter()
                .find(|(field, _)| *field == name)
                .map(|(_, ty)| *ty);
            if let Some(ty @ ("string" | "boolean")) = declared {
                errors.push(format!("arithmetic on the {ty} field \"{name}\""));
            }
        }
        Node::Str(_) => errors.push("arithmetic on a string literal".to_owned()),
        Node::Bool(_) => errors.push("arithmetic on a boolean literal".to_owned()),
        _ => {}
    }
}

/// A date or duration literal that does not exist is found before generation.
fn literal_error(func: &str, argument: Option<&Node>) -> Option<String> {
    match (func, argument) {
        ("duration", Some(node)) => crate::emit::duration_days(node).err().map(|e| e.to_string()),
        ("date", Some(Node::Str(text))) if !crate::runtime::date(&text.as_str().into()).is_string() => Some(format!("date(\"{text}\") is no existing day")),
        _ => None,
    }
}

fn bind(node: &Node, allowed: &[&str], errors: &mut Vec<String>) {
    match node {
        Node::Id(name) => {
            if !allowed.contains(&name.as_str()) {
                errors.push(format!("unknown field \"{name}\""));
            }
        }
        Node::Or(l, r) | Node::And(l, r) | Node::Bin { l, r, .. } => {
            bind(l, allowed, errors);
            bind(r, allowed, errors);
        }
        Node::Not(e) | Node::Neg(e) => bind(e, allowed, errors),
        Node::Cond { c, a, b } => {
            bind(c, allowed, errors);
            bind(a, allowed, errors);
            bind(b, allowed, errors);
        }
        Node::Path { target, .. } => bind(target, allowed, errors),
        Node::Quant {
            variable,
            collection,
            predicate,
            ..
        } => {
            bind(collection, allowed, errors);
            let mut inner = allowed.to_vec();
            inner.push(variable);
            bind(predicate, &inner, errors);
        }
        Node::In { e, list, .. } => {
            bind(e, allowed, errors);
            list.iter().for_each(|item| bind(item, allowed, errors));
        }
        Node::Call { func, args, .. } => {
            match arity(func) {
                None => errors.push(format!("unknown function \"{func}\"")),
                Some(expected) if expected != args.len() => errors.push(format!(
                    "{func} takes {expected} argument{}, got {}",
                    if expected == 1 { "" } else { "s" },
                    args.len()
                )),
                Some(_) => errors.extend(literal_error(func, args.first())),
            }
            args.iter().for_each(|a| bind(a, allowed, errors));
        }
        Node::Filter { list, .. } => {
            // An item's properties are not known here, so the predicate binds at run time.
            bind(list, allowed, errors);
        }
        Node::Context(entries) => entries.iter().for_each(|(_, v)| bind(v, allowed, errors)),
        Node::Str(_) | Node::Num(_) | Node::Bool(_) | Node::Null => {}
    }
}
