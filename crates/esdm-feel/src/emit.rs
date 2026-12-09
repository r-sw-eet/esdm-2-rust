use crate::ast::{Node, Op};
use crate::error::EmitError;
use crate::mapping::Mapping;
use crate::scope::{FeelType, Scope};
use crate::validate::arity;

/// Compiles FEEL to Rust expressions over the runtime in `runtime/feel_runtime.rs`.
///
/// Every sub-expression becomes a `Value`; operators go through runtime helpers, never bare Rust
/// operators, because FEEL compares numbers across types, orders ISO dates as strings and divides in binary64.
#[derive(Debug, Clone)]
pub struct Emitter {
    runtime: String,
}

impl Default for Emitter {
    fn default() -> Emitter {
        Emitter::new("crate::feel_runtime")
    }
}

impl Emitter {
    /// `runtime` is the module path the generated app mounts the runtime at.
    pub fn new(runtime: impl Into<String>) -> Emitter {
        Emitter {
            runtime: runtime.into(),
        }
    }

    /// A Rust expression of type `Value`.
    pub fn value<S: Scope + ?Sized>(&self, node: &Node, scope: &S) -> Result<String, EmitError> {
        self.emit(node, &|name: &str| scope.resolve(name), &[])
    }

    /// A Rust `bool` expression: true only when the FEEL value is `true` (null fails a guard).
    pub fn guard<S: Scope + ?Sized>(&self, node: &Node, scope: &S) -> Result<String, EmitError> {
        Ok(format!(
            "{}::truthy(&{})",
            self.runtime,
            self.value(node, scope)?
        ))
    }

    /// A Rust expression of the field's own type, for a mapping (0005) that assigns `node` to a
    /// command field of type `ty`. An optional field gets `Option<T>`; a required one the default on null.
    pub fn assign<S: Scope + ?Sized>(
        &self,
        node: &Node,
        scope: &S,
        ty: &FeelType,
        optional: bool,
    ) -> Result<String, EmitError> {
        if let Node::Id(name) = node {
            let binding = scope
                .resolve(name)
                .ok_or_else(|| EmitError::UnknownName(name.clone()))?;
            if binding.ty == *ty && binding.optional == optional {
                return Ok(if ty.is_copy() {
                    binding.rust
                } else {
                    format!("{}.clone()", binding.rust)
                });
            }
        }

        let rt = &self.runtime;
        let value = self.value(node, scope)?;
        let converted = match ty {
            FeelType::String | FeelType::Date | FeelType::DateTime => {
                format!("{rt}::as_text(&{value})")
            }
            FeelType::Integer => format!("{rt}::as_i64(&{value})"),
            FeelType::Number => format!("{rt}::as_f64(&{value})"),
            FeelType::Boolean => format!("{rt}::as_bool(&{value})"),
            FeelType::List(_) | FeelType::Object | FeelType::Any => {
                format!("serde_json::from_value({value}).ok()")
            }
        };

        Ok(if optional {
            converted
        } else {
            format!("{converted}.unwrap_or_default()")
        })
    }

    /// Every entry of a mapping as `(field, rust expression)`, in the author's order.
    /// `target` gives the command field's type and optionality.
    pub fn mapping<S: Scope + ?Sized>(
        &self,
        mapping: &Mapping,
        scope: &S,
        target: impl Fn(&str) -> Option<(FeelType, bool)>,
    ) -> Result<Vec<(String, String)>, EmitError> {
        mapping
            .entries
            .iter()
            .map(|(key, node)| {
                let (ty, optional) =
                    target(key).ok_or_else(|| EmitError::UnknownTarget(key.clone()))?;
                Ok((key.clone(), self.assign(node, scope, &ty, optional)?))
            })
            .collect()
    }

    /// `inner` are the names that a quantifier or a filter binds, the innermost last, with their code.
    fn emit(
        &self,
        node: &Node,
        scope: &dyn Scope,
        inner: &[(String, String)],
    ) -> Result<String, EmitError> {
        let rt = &self.runtime;
        let sub = |n: &Node| self.emit(n, scope, inner);

        Ok(match node {
            Node::Or(l, r) => format!("{rt}::or({}, || {})", sub(l)?, sub(r)?),
            Node::And(l, r) => format!("{rt}::and({}, || {})", sub(l)?, sub(r)?),
            Node::Not(e) => format!("{rt}::not({})", sub(e)?),
            Node::Bin { op, l, r, time } => {
                if let (Op::Add | Op::Sub, Node::Call { func, args, .. }) = (op, &**r)
                    && func == "duration"
                {
                    check_arity(func, args)?;
                    let days = duration_days(&args[0])?;
                    let days = if *op == Op::Sub { -days } else { days };
                    return Ok(format!("{rt}::date_plus_days(&{}, {days})", sub(l)?));
                }
                format!("{rt}::{}{}(&{}, &{})", helper(*op), timed(*time), sub(l)?, sub(r)?)
            }
            Node::In { e, list, time } => {
                let items = list.iter().map(sub).collect::<Result<Vec<_>, _>>()?;
                format!("{rt}::is_in{}(&{}, &[{}])", timed(*time), sub(e)?, items.join(", "))
            }
            Node::Id(name) => match inner.iter().rev().find(|(bound, _)| bound == name) {
                Some((_, code)) => code.clone(),
                None => {
                    let binding = scope
                        .resolve(name)
                        .ok_or_else(|| EmitError::UnknownName(name.clone()))?;
                    format!("{rt}::val(&{})", binding.rust)
                }
            },
            Node::Str(s) => format!("{rt}::Value::from({s:?})"),
            Node::Num(v) => number_literal(rt, *v),
            Node::Bool(b) => format!("{rt}::Value::Bool({b})"),
            Node::Null => format!("{rt}::Value::Null"),
            Node::Neg(e) => format!("{rt}::neg(&{})", sub(e)?),
            Node::Cond { c, a, b } => {
                format!(
                    "if {rt}::truthy(&{}) {{ {} }} else {{ {} }}",
                    sub(c)?,
                    sub(a)?,
                    sub(b)?
                )
            }
            Node::Path { target, property } => {
                format!("{rt}::property(&{}, {property:?})", sub(target)?)
            }
            Node::Quant {
                every,
                variable,
                collection,
                predicate,
            } => {
                let mut names = inner.to_vec();
                names.push((variable.clone(), format!("{rt}::val({})", local(variable))));
                format!(
                    "{rt}::{}(&{}, |{}: &{rt}::Value| {})",
                    if *every { "every" } else { "some" },
                    sub(collection)?,
                    local(variable),
                    self.emit(predicate, scope, &names)?
                )
            }
            Node::Filter { list, predicate, names } => {
                let own = names.as_ref().ok_or(EmitError::Unchecked)?;
                let depth = inner.iter().filter(|(name, code)| name == "item" && code.contains("_feel_item")).count();
                let var = format!("_feel_item{depth}");
                let mut names = inner.to_vec();
                names.extend(own.iter().map(|name| (name.clone(), format!("{rt}::property({var}, {name:?})"))));
                names.push(("item".to_owned(), format!("{rt}::val({var})")));
                format!(
                    "{rt}::filter(&{}, |{var}: &{rt}::Value| {rt}::truthy(&{}))",
                    sub(list)?,
                    self.emit(predicate, scope, &names)?
                )
            }
            Node::Context(entries) => {
                let items = entries
                    .iter()
                    .map(|(k, v)| Ok(format!("({k:?}, {})", sub(v)?)))
                    .collect::<Result<Vec<_>, EmitError>>()?;
                format!("{rt}::context(vec![{}])", items.join(", "))
            }
            Node::Call { func, args, time } => {
                check_arity(func, args)?;
                let arg = |i: usize| sub(&args[i]);
                match func.as_str() {
                    "today" => format!("{rt}::today()"),
                    "now" => format!("{rt}::now()"),
                    "duration" => format!("{rt}::Value::from({}_i64)", duration_days(&args[0])?),
                    "date" | "count" | "sum" => format!("{rt}::{func}(&{})", arg(0)?),
                    "list contains" => format!("{rt}::list_contains{}(&{}, &{})", timed(*time), arg(0)?, arg(1)?),
                    "starts with" | "ends with" | "contains" => {
                        format!(
                            "{rt}::{}(&{}, &{})",
                            func.replace(' ', "_"),
                            arg(0)?,
                            arg(1)?
                        )
                    }
                    _ => return Err(EmitError::UnknownFunction(func.clone())),
                }
            }
        })
    }
}

/// The helpers that compare two values as instants have this ending.
fn timed(time: bool) -> &'static str {
    if time { "_time" } else { "" }
}

fn check_arity(func: &str, args: &[Node]) -> Result<(), EmitError> {
    let expected = arity(func).ok_or_else(|| EmitError::UnknownFunction(func.to_owned()))?;
    if expected != args.len() {
        return Err(EmitError::Arity {
            func: func.to_owned(),
            expected,
            got: args.len(),
        });
    }
    Ok(())
}

fn helper(op: Op) -> &'static str {
    match op {
        Op::Eq => "eq",
        Op::Ne => "ne",
        Op::Lt => "lt",
        Op::Le => "le",
        Op::Gt => "gt",
        Op::Ge => "ge",
        Op::Add => "add",
        Op::Sub => "sub",
        Op::Mul => "mul",
        Op::Div => "div",
    }
}

/// The prefix keeps a quantifier variable clear of Rust keywords and the app's names; the leading
/// underscore keeps a variable an inner quantifier shadows from warning as unused.
fn local(name: &str) -> String {
    format!("_feel_{name}")
}

fn number_literal(rt: &str, v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 9_007_199_254_740_992.0 {
        format!("{rt}::Value::from({}_i64)", v as i64)
    } else {
        format!("{rt}::Value::from({v:?}_f64)")
    }
}

/// A duration is always a literal, so its day count is computed here rather than by emitted code.
/// Weeks are days; months and years are not, since their length depends on the date.
pub fn duration_days(node: &Node) -> Result<i64, EmitError> {
    let Node::Str(text) = node else {
        return Err(EmitError::Duration);
    };
    let unsupported = || EmitError::Duration;
    let body = text.strip_prefix('P').ok_or_else(unsupported)?;
    let (amount, unit) = body.split_at(body.len().saturating_sub(1));
    if amount.is_empty() || !amount.bytes().all(|b| b.is_ascii_digit()) {
        return Err(unsupported());
    }
    let amount: i64 = amount.parse().map_err(|_| unsupported())?;
    match unit {
        "D" => Ok(amount),
        "W" => amount.checked_mul(7).ok_or_else(unsupported),
        _ => Err(unsupported()),
    }
}
