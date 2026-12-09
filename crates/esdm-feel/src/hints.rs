use crate::ast::Node;
use crate::parser::parse;

/// Authoring hints for one field that guards constrain, so a domain console can render a fitting
/// input: a date picker for a temporal field, a value list for one compared with literals.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldHint {
    pub field: String,
    /// `"date"` or `"datetime"` when a guard compares the field with a clock call.
    pub temporal: Option<&'static str>,
    pub values: Vec<String>,
    pub rules: Vec<String>,
}

/// Hints from a set of guard sources, in first-seen order. A guard that does not parse is skipped:
/// the validation gate reports it, and it must not break catalog emission.
pub fn hints(guards: &[&str]) -> Vec<FieldHint> {
    let mut out = Vec::new();
    for rule in guards.iter().filter(|g| !g.is_empty()) {
        if let Ok(ast) = parse(rule) {
            collect(&ast, rule, &mut out);
        }
    }
    out
}

fn entry<'a>(out: &'a mut Vec<FieldHint>, field: &str) -> &'a mut FieldHint {
    if let Some(i) = out.iter().position(|h| h.field == field) {
        return &mut out[i];
    }
    out.push(FieldHint {
        field: field.to_owned(),
        temporal: None,
        values: Vec::new(),
        rules: Vec::new(),
    });
    out.last_mut().expect("just pushed")
}

fn push_unique(list: &mut Vec<String>, value: &str) {
    if !list.iter().any(|v| v == value) {
        list.push(value.to_owned());
    }
}

fn collect(node: &Node, rule: &str, out: &mut Vec<FieldHint>) {
    match node {
        Node::And(l, r) | Node::Or(l, r) => {
            collect(l, rule, out);
            collect(r, rule, out);
        }
        Node::Not(e) => collect(e, rule, out),
        Node::Bin { l, r, .. } => {
            record(l, r, rule, out);
            record(r, l, rule, out);
        }
        Node::In { e, list, .. } => {
            if let Node::Id(name) = &**e {
                list.iter()
                    .for_each(|item| add_literal(out, name, item, rule));
            }
        }
        _ => {}
    }
}

fn record(field: &Node, other: &Node, rule: &str, out: &mut Vec<FieldHint>) {
    let Node::Id(name) = field else {
        return;
    };
    if let Node::Call { func, .. } = other {
        let hint = entry(out, name);
        hint.temporal = Some(if func == "now" { "datetime" } else { "date" });
        push_unique(&mut hint.rules, rule);
        return;
    }
    add_literal(out, name, other, rule);
}

fn add_literal(out: &mut Vec<FieldHint>, field: &str, literal: &Node, rule: &str) {
    let value = match literal {
        Node::Str(s) => s.clone(),
        Node::Num(v) if v.fract() == 0.0 && v.is_finite() => format!("{}", *v as i64),
        Node::Num(v) => format!("{v}"),
        Node::Bool(b) => b.to_string(),
        _ => return,
    };
    let hint = entry(out, field);
    push_unique(&mut hint.values, &value);
    push_unique(&mut hint.rules, rule);
}
