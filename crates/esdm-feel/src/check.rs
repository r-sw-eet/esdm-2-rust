//! The model-aware gate of 0002: every name exists, the types fit, and the result is what the place asks for.

use serde_json::{Map, Value};

use crate::ast::{Node, Op};
use crate::emit::duration_days;
use crate::error::ParseError;
use crate::mapping::Mapping;
use crate::parser::parse;
use crate::runtime;
use crate::validate::arity;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Time {
    Date,
    DateTime,
}

/// What a FEEL expression gives, as far as the schemas of the model tell.
#[derive(Debug, Clone, PartialEq)]
pub enum Type {
    Any,
    Null,
    Boolean,
    /// `whole: Some(false)` is a quotient or a literal fraction, `None` is not known.
    Number { whole: Option<bool>, known: Known },
    /// `time`: by `format`, or the result of a date function.
    Text { time: Option<Time>, known: Known },
    List(Box<Type>),
    /// `None` is an object that declares no properties.
    Object(Option<Names>),
    Duration,
}

/// The values a schema declares, or the one of a literal.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Known {
    pub values: Option<Vec<Value>>,
    pub literal: bool,
}

impl Known {
    fn literal(value: Value) -> Known {
        Known { values: Some(vec![value]), literal: true }
    }

    fn with(&self, other: &Known) -> Known {
        let both = self.values.as_ref().zip(other.values.as_ref());
        Known { values: both.map(|(a, b)| a.iter().chain(b).cloned().collect()), literal: false }
    }
}

/// The names an expression may use, with their types; `*` stands for every other name, where no schema is known.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Names(Vec<(String, Type)>);

impl Names {
    pub fn get(&self, name: &str) -> Option<&Type> {
        self.0.iter().find(|(n, _)| n == name).map(|(_, t)| t)
    }

    /// The same names with this one added or replaced.
    #[must_use]
    pub fn and(mut self, name: &str, ty: Type) -> Names {
        self.set(name, ty);
        self
    }

    pub fn set(&mut self, name: &str, ty: Type) {
        match self.0.iter_mut().find(|(n, _)| n == name) {
            Some((_, old)) => *old = ty,
            None => self.0.push((name.to_owned(), ty)),
        }
    }

    #[must_use]
    pub fn without(mut self, name: &str) -> Names {
        self.0.retain(|(n, _)| n != name);
        self
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &Type)> {
        self.0.iter().map(|(n, t)| (n.as_str(), t))
    }

    /// The common type of each name in several scopes; a name that one of them lacks is left out.
    pub fn common(scopes: &[Names]) -> Names {
        let Some((first, others)) = scopes.split_first() else { return Names::default() };
        let common = first.0.iter().filter_map(|(name, ty)| {
            others.iter().try_fold(ty.clone(), |ty, other| other.get(name).map(|o| merged(&ty, o))).map(|ty| (name.clone(), ty))
        });
        Names(common.collect())
    }

    /// Every name of several scopes, with the common type where two of them have it.
    pub fn union(scopes: &[Names]) -> Names {
        let mut out = Names::default();
        for (name, ty) in scopes.iter().flat_map(Names::iter) {
            let ty = out.get(name).map_or_else(|| ty.clone(), |old| merged(old, ty));
            out.set(name, ty);
        }
        out
    }
}

impl<S: Into<String>> FromIterator<(S, Type)> for Names {
    fn from_iter<I: IntoIterator<Item = (S, Type)>>(names: I) -> Names {
        Names(names.into_iter().map(|(n, t)| (n.into(), t)).collect())
    }
}

/// The type a JSON Schema declares; what it leaves open is `Any`.
pub fn schema_type(schema: &Map<String, Value>) -> Type {
    let words: Vec<&str> = match schema.get("type") {
        Some(Value::Array(types)) => types.iter().filter_map(Value::as_str).filter(|t| *t != "null").collect(),
        Some(Value::String(one)) => vec![one],
        _ => Vec::new(),
    };
    let [word] = words[..] else { return Type::Any };
    let values = schema.get("enum").and_then(Value::as_array).cloned().or_else(|| schema.get("const").map(|c| vec![c.clone()]));
    let known = Known { values, literal: false };
    let inner = |raw: Option<&Value>| raw.and_then(Value::as_object).map_or(Type::Any, schema_type);
    match word {
        "string" => {
            let time = match schema.get("format").and_then(Value::as_str) {
                Some("date") => Some(Time::Date),
                Some("date-time") => Some(Time::DateTime),
                _ => None,
            };
            Type::Text { time, known }
        }
        "integer" => Type::Number { whole: Some(true), known },
        "number" => Type::Number { whole: None, known },
        "boolean" => Type::Boolean,
        "array" => Type::List(Box::new(inner(schema.get("items")))),
        "object" => Type::Object(schema.get("properties").map(|p| {
            p.as_object().map(|p| p.iter().map(|(name, s)| (name.as_str(), inner(Some(s)))).collect()).unwrap_or_default()
        })),
        _ => Type::Any,
    }
}

/// What the place of an expression asks of its result.
#[derive(Debug, Clone, Copy)]
pub enum Wanted<'a> {
    Value,
    Predicate,
    Field(&'a Type),
}

impl Type {
    fn word(&self) -> &'static str {
        match self {
            Type::Any => "any",
            Type::Null => "null",
            Type::Boolean => "boolean",
            Type::Number { .. } => "number",
            Type::Text { .. } => "string",
            Type::List(_) => "list",
            Type::Object(_) => "object",
            Type::Duration => "duration",
        }
    }

    fn is_open(&self) -> bool {
        matches!(self, Type::Any | Type::Null)
    }

    fn is(&self, other: &Type) -> bool {
        std::mem::discriminant(self) == std::mem::discriminant(other)
    }

    fn article(&self) -> String {
        format!("{} {}", if matches!(self, Type::Object(_)) { "an" } else { "a" }, self.word())
    }

    fn known(&self) -> Option<&Known> {
        match self {
            Type::Number { known, .. } | Type::Text { known, .. } => Some(known),
            _ => None,
        }
    }

    fn literal_text(&self) -> Option<&str> {
        match self {
            Type::Text { known: Known { values: Some(values), literal: true }, .. } => values.first().and_then(Value::as_str),
            _ => None,
        }
    }

    fn is_time(&self) -> bool {
        matches!(self, Type::Text { time: Some(_), .. })
    }

    /// A literal that is a day or a moment, so it may stand beside a date.
    fn is_literal_date(&self) -> bool {
        self.literal_text().is_some_and(|t| runtime::date(&Value::from(t)).is_string())
    }

    fn is_literal_moment(&self) -> bool {
        let shape = |t: &str| t.len() > 10 && t.bytes().take(11).enumerate().all(|(i, b)| match i {
            4 | 7 => b == b'-',
            10 => b == b'T',
            _ => b.is_ascii_digit(),
        });
        self.literal_text().is_some_and(shape)
    }
}

fn merged(a: &Type, b: &Type) -> Type {
    match (a, b) {
        (Type::Null, other) | (other, Type::Null) => other.clone(),
        (Type::Number { whole: w, known: k }, Type::Number { whole: v, known: l }) => {
            let whole = if *w == Some(false) || *v == Some(false) { Some(false) } else { w.zip(*v).map(|_| true) };
            Type::Number { whole, known: k.with(l) }
        }
        (Type::Text { time: t, known: k }, Type::Text { time: u, known: l }) => {
            let time = if t == u { *t } else { t.and(*u).map(|_| Time::DateTime) };
            Type::Text { time, known: k.with(l) }
        }
        (Type::Boolean, Type::Boolean) => Type::Boolean,
        (Type::List(a), Type::List(b)) => Type::List(Box::new(merged(a, b))),
        (Type::Object(a), Type::Object(b)) => Type::Object(a.as_ref().zip(b.as_ref()).map(|(a, b)| Names::common(&[a.clone(), b.clone()]))),
        _ => Type::Any,
    }
}

/// Why a value of one type can never be one of the other, at any depth; `None` when it can.
pub fn mismatch(from: &Type, to: &Type) -> Option<String> {
    if from.is_open() || to.is_open() {
        return None;
    }
    if !from.is(to) {
        return Some(format!("is {}, not {}", from.article(), to.article()));
    }
    match (from, to) {
        (Type::List(a), Type::List(b)) => mismatch(a, b).map(|m| format!("has items of which each {m}")),
        (Type::Object(Some(a)), Type::Object(Some(b))) => {
            b.iter().find_map(|(name, ty)| a.get(name).and_then(|own| mismatch(own, ty)).map(|m| format!("has a \"{name}\" that {m}")))
        }
        _ => None,
    }
}

/// Whether the expression reads the clock: what it says changes without any event.
pub fn reads_clock(node: &Node) -> bool {
    matches!(node, Node::Call { func, .. } if func == "today" || func == "now") || node.parts().into_iter().any(reads_clock)
}

/// The text of a name or a path, else what the expression is.
fn told(node: &Node) -> String {
    match node {
        Node::Id(name) => format!("\"{name}\""),
        Node::Path { target, property } => match told(target).strip_suffix('"') {
            Some(target) => format!("{target}.{property}\""),
            None => format!("\"{property}\""),
        },
        Node::Str(text) => format!("the text \"{text}\""),
        Node::Num(n) => n.to_string(),
        Node::Bool(b) => b.to_string(),
        Node::Call { func, .. } => format!("{func}()"),
        _ => "the expression".to_owned(),
    }
}

fn is_name(node: &Node) -> bool {
    matches!(node, Node::Id(_) | Node::Path { .. })
}

#[derive(Default)]
struct Check {
    errors: Vec<String>,
}

impl Check {
    fn fail(&mut self, message: String) -> Type {
        self.errors.push(message);
        Type::Any
    }

    fn ty(&mut self, node: &mut Node, names: &Names) -> Type {
        match node {
            Node::Str(text) => Type::Text { time: None, known: Known::literal(Value::from(text.as_str())) },
            Node::Num(n) => Type::Number { whole: Some(n.fract() == 0.0), known: Known::literal(runtime::num(*n)) },
            Node::Bool(_) => Type::Boolean,
            Node::Null => Type::Null,
            Node::Id(name) => match names.get(name).or_else(|| names.get("*")) {
                Some(ty) => ty.clone(),
                None => self.fail(format!("unknown field \"{name}\"")),
            },
            Node::Path { .. } => self.path(node, names),
            Node::Or(l, r) => self.both(l, r, "or", names),
            Node::And(l, r) => self.both(l, r, "and", names),
            Node::Not(e) => {
                self.boolean(e, names, "the argument of not()");
                Type::Boolean
            }
            Node::Neg(e) => self.number(e, names).map_or(Type::Any, |whole| Type::Number { whole, known: Known::default() }),
            Node::Cond { c, a, b } => {
                self.boolean(c, names, "the condition of \"if\"");
                let (a, b) = (self.ty(a, names), self.ty(b, names));
                merged(&a, &b)
            }
            Node::Quant { every, variable, collection, predicate } => {
                let item = self.list(collection, names, if *every { "\"every\"" } else { "\"some\"" });
                self.boolean(predicate, &names.clone().and(variable, item), "the condition after \"satisfies\"");
                Type::Boolean
            }
            Node::Filter { list, predicate, names: known } => {
                let item = self.list(list, names, "a filter");
                let mut inner = names.clone();
                let mut own = Vec::new();
                if let Type::Object(Some(properties)) = &item {
                    for (name, ty) in properties.iter() {
                        own.push(name.to_owned());
                        inner.set(name, ty.clone());
                    }
                }
                *known = Some(own);
                self.boolean(predicate, &inner.and("item", item.clone()), "the condition of a filter");
                Type::List(Box::new(item))
            }
            Node::In { e, list, time } => {
                let value = self.ty(e, names);
                let items: Vec<Type> = list.iter_mut().map(|item| self.ty(item, names)).collect();
                for (item, ty) in list.iter().zip(&items) {
                    self.equal(e, &value, item, ty, Op::Eq);
                }
                *time |= value.is_time() || items.iter().any(Type::is_time);
                Type::Boolean
            }
            Node::Context(entries) => {
                let types: Vec<Type> = entries.iter_mut().map(|(_, value)| self.ty(value, names)).collect();
                Type::Object(Some(entries.iter().map(|(name, _)| name.as_str()).zip(types).collect()))
            }
            Node::Call { .. } => self.call(node, names),
            Node::Bin { .. } => self.binary(node, names),
        }
    }

    fn both(&mut self, l: &mut Node, r: &mut Node, word: &str, names: &Names) -> Type {
        let side = format!("a side of \"{word}\"");
        self.boolean(l, names, &side);
        self.boolean(r, names, &side);
        Type::Boolean
    }

    fn boolean(&mut self, node: &mut Node, names: &Names, what: &str) {
        let ty = self.ty(node, names);
        if !ty.is_open() && ty != Type::Boolean {
            self.fail(format!("{what} is {}, not a boolean", ty.article()));
        }
    }

    fn path(&mut self, node: &mut Node, names: &Names) -> Type {
        let whole = told(node);
        let Node::Path { target, property } = node else { return Type::Any };
        match self.ty(target, names) {
            ty if ty.is_open() => Type::Any,
            Type::Object(None) => Type::Any,
            Type::Object(Some(of)) => match of.get(property) {
                Some(ty) => ty.clone(),
                None => self.fail(format!("unknown field \"{property}\" in {whole}")),
            },
            ty => self.fail(format!("unknown field \"{property}\": {} is {}, not an object", told(target), ty.article())),
        }
    }

    /// The item type of a list; what is no list is an error.
    fn list(&mut self, node: &mut Node, names: &Names, what: &str) -> Type {
        match self.ty(node, names) {
            Type::List(item) => *item,
            ty if ty.is_open() => Type::Any,
            ty => self.fail(format!("{what} needs a list, {} is {}", told(node), ty.article())),
        }
    }

    /// An operand of arithmetic and whether it is whole; `None` after an error.
    fn number(&mut self, node: &mut Node, names: &Names) -> Option<Option<bool>> {
        let before = self.errors.len();
        let ty = self.ty(node, names);
        if let Type::Number { whole, .. } = ty {
            return Some(whole);
        }
        if ty.is_open() {
            return (self.errors.len() == before).then_some(None);
        }
        let word = ty.word();
        self.fail(if is_name(node) {
            format!("arithmetic on the {word} field {}", told(node))
        } else {
            format!("arithmetic on a {word} {}", if matches!(node, Node::Str(_) | Node::Bool(_)) { "literal" } else { "value" })
        });
        None
    }

    fn binary(&mut self, node: &mut Node, names: &Names) -> Type {
        let Node::Bin { op, l: left, r: right, time } = node else { return Type::Any };
        let op = *op;
        if op.is_comparison() {
            let (l, r) = (self.ty(left, names), self.ty(right, names));
            *time |= l.is_time() || r.is_time();
            if !self.equal(left, &l, right, &r, op) {
                return Type::Any;
            }
            let no_order = |t: &Type| matches!(t, Type::Boolean | Type::List(_) | Type::Object(_));
            if op.is_order() && (no_order(&l) || no_order(&r)) {
                self.fail(format!("\"{}\" has no order between a {} and a {}", op.as_str(), l.word(), r.word()));
            }
            return Type::Boolean;
        }
        if matches!(&**right, Node::Call { func, .. } if func == "duration") {
            let value = self.ty(left, names);
            self.ty(right, names);
            if !matches!(op, Op::Add | Op::Sub) {
                return self.fail("arithmetic on a duration: only a date plus or minus a duration is known".to_owned());
            }
            if !value.is_open() && !value.is_time() && !value.is_literal_date() {
                return self.fail(format!("arithmetic on a date: {} is {} without the format date or date-time", told(left), value.article()));
            }
            return Type::Text { time: if let Type::Text { time, .. } = value { time } else { None }, known: Known::default() };
        }
        let (l, r) = (self.number(left, names), self.number(right, names));
        if op == Op::Div && matches!(**right, Node::Num(v) if v == 0.0) {
            return self.fail("division by a literal zero".to_owned());
        }
        let Some((l, r)) = l.zip(r) else { return Type::Any };
        let whole = if op == Op::Div || l == Some(false) || r == Some(false) { Some(false) } else { l.zip(r).map(|_| true) };
        Type::Number { whole, known: Known::default() }
    }

    /// Whether two values can be equal at all: the same type, a declared value, a date with a date.
    fn equal(&mut self, left: &Node, l: &Type, right: &Node, r: &Type, op: Op) -> bool {
        if l.is_open() || r.is_open() {
            return true;
        }
        if *l == Type::Duration || !l.is(r) {
            self.fail(format!("{} is {} and {} is {}, they do not compare", told(left), l.article(), told(right), r.article()));
            return false;
        }
        let sides = [(left, l, right, r), (right, r, left, l)];
        for (a, at, b, bt) in sides {
            if at.is_time() && !is_name(a) && !bt.is_time() && !bt.is_literal_date() && !bt.is_literal_moment() {
                self.fail(format!("{} is compared with a date, but has not the format date or date-time", told(b)));
                return false;
            }
        }
        if op.is_order() {
            return true;
        }
        for (_, at, b, bt) in sides {
            let Some((known, value)) = at.known().zip(bt.known()) else { break };
            let (Some(declared), Some(given)) = (&known.values, &value.values) else { continue };
            if !known.literal && value.literal && !declared.iter().any(|d| runtime::equal(d, &given[0])) {
                self.fail(format!("{} is none of the declared values ({})", told(b), listed(declared)));
                return false;
            }
        }
        true
    }

    fn call(&mut self, node: &mut Node, names: &Names) -> Type {
        let Node::Call { func, args, time } = node else { return Type::Any };
        let Some(expected) = arity(func) else { return self.fail(format!("unknown function \"{func}\"")) };
        let lists = func == "count" || func == "sum";
        let types: Vec<Type> = if lists { Vec::new() } else { args.iter_mut().map(|a| self.ty(a, names)).collect() };
        if expected != args.len() {
            return self.fail(format!("{func} takes {expected} argument{}, got {}", if expected == 1 { "" } else { "s" }, args.len()));
        }
        let text = |check: &mut Check, i: usize| {
            if !types[i].is_open() && !matches!(types[i], Type::Text { .. }) {
                check.fail(format!("{func}() needs a text, {} is {}", told(&args[i]), types[i].article()));
            }
        };
        let timed = |time| Type::Text { time: Some(time), known: Known::default() };
        match func.as_str() {
            "today" => timed(Time::Date),
            "now" => timed(Time::DateTime),
            "date" => {
                text(self, 0);
                if let Node::Str(day) = &args[0]
                    && !runtime::date(&Value::from(day.as_str())).is_string()
                {
                    self.fail(format!("date(\"{day}\") is no existing day"));
                }
                timed(Time::Date)
            }
            "duration" => {
                if let Err(error) = duration_days(&args[0]) {
                    self.fail(error.to_string());
                }
                Type::Duration
            }
            "count" => {
                self.list(&mut args[0], names, "count()");
                Type::Number { whole: Some(true), known: Known::default() }
            }
            "sum" => {
                let item = self.list(&mut args[0], names, "sum()");
                let whole = match &item {
                    Type::Number { whole, .. } => *whole,
                    open if open.is_open() => None,
                    other => {
                        self.fail(format!("sum() needs a list of numbers, {} is a list of {} items", told(&args[0]), other.word()));
                        None
                    }
                };
                Type::Number { whole, known: Known::default() }
            }
            "list contains" => {
                match &types[0] {
                    Type::List(item) => {
                        self.equal(&args[0], item, &args[1], &types[1], Op::Eq);
                        *time |= item.is_time() || types[1].is_time();
                    }
                    open if open.is_open() => {}
                    other => {
                        self.fail(format!("list contains() needs a list, {} is {}", told(&args[0]), other.article()));
                    }
                }
                Type::Boolean
            }
            _ => {
                text(self, 0);
                text(self, 1);
                Type::Boolean
            }
        }
    }

    fn fits(&mut self, ty: &Type, wanted: &Type, node: &Node) {
        if ty.is_open() || wanted.is_open() {
            return;
        }
        if !ty.is(wanted) {
            self.fail(format!("{} is {}, the field is {}", told(node), ty.article(), wanted.article()));
            return;
        }
        if let Some(inner) = mismatch(ty, wanted) {
            self.fail(format!("{} {inner}, as the field is", told(node)));
        }
        if matches!((ty, wanted), (Type::Number { whole: Some(false), .. }, Type::Number { whole: Some(true), .. })) {
            self.fail("a division or a fraction cannot fill an integer field".to_owned());
        }
        if let (Some(Known { values: Some(declared), .. }), Some(Known { values: Some(given), .. })) = (wanted.known(), ty.known())
            && let Some(foreign) = given.iter().find(|v| !declared.iter().any(|d| runtime::equal(d, v)))
        {
            self.fail(format!("\"{}\" is none of the declared values ({})", plain(foreign), listed(declared)));
        }
    }
}

fn plain(value: &Value) -> String {
    value.as_str().map_or_else(|| value.to_string(), str::to_owned)
}

fn listed(values: &[Value]) -> String {
    values.iter().map(plain).collect::<Vec<_>>().join(", ")
}

/// The errors of an expression in its place. It also marks the comparisons of dates and tells each filter the
/// properties of its items, so an expression is checked before it is compiled.
pub fn check(node: &mut Node, names: &Names, wanted: Wanted<'_>) -> Vec<String> {
    let mut check = Check::default();
    let ty = check.ty(node, names);
    if !check.errors.is_empty() {
        return check.errors;
    }
    match wanted {
        Wanted::Predicate if !matches!(ty, Type::Boolean | Type::Any) => {
            let gives = if ty == Type::Null { "null".to_owned() } else { ty.article() };
            vec![format!("the rule gives {gives}, not a boolean")]
        }
        Wanted::Value if ty == Type::Duration => vec!["a duration alone is no value".to_owned()],
        Wanted::Field(field) => {
            check.fits(&ty, field, node);
            check.errors
        }
        _ => Vec::new(),
    }
}

/// Parse and check in one step: the errors are those of both. A context literal is no expression.
pub fn read(source: &str, names: &Names, wanted: Wanted<'_>) -> (Option<Node>, Vec<String>) {
    match parse(source) {
        Ok(node) if node.has_context() => (None, vec![ParseError::context().message]),
        Ok(mut node) => {
            let errors = check(&mut node, names, wanted);
            (Some(node), errors)
        }
        Err(error) => (None, vec![error.message]),
    }
}

/// The errors of every value of a mapping, prefixed with its key; `target` has the types of the fields.
pub fn check_mapping(mapping: &mut Mapping, names: &Names, target: &Names) -> Vec<String> {
    let mut errors = Vec::new();
    for (key, value) in &mut mapping.entries {
        let wanted = target.get(key).map_or(Wanted::Value, Wanted::Field);
        errors.extend(check(value, names, wanted).into_iter().map(|e| format!("{key}: {e}")));
    }
    errors
}
