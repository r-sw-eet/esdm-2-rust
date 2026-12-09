//! Process managers (proposal 0006): `src/processes.rs`, one `crate::process::Process` per manager
//! whose rules are FEEL. The runtime in `runtime/process.rs` owns the feed, the timers and the commit.

use esdm_feel::{Binding, Emitter, FeelType, Node, Wanted};
use esdm_model::names::studly;
use esdm_model::{Model, ProcessManager, Reaction, Trigger};

use crate::gates::{names_of, processes::scope};

use super::Lines;
use super::types::{ident, json_value_default, key, optional_fields, rust_string};

/// The managers this target compiles; prose ones are skipped (section 9).
pub fn active(model: &Model) -> Vec<&ProcessManager> {
    model.process_managers.iter().filter(|p| p.feel).collect()
}

pub fn type_name(pm: &ProcessManager) -> String {
    studly(&pm.name)
}

/// The entries of a reaction rule: `condition`, `set`, `emit` (E5).
#[derive(Debug)]
struct Rule {
    condition: Option<Node>,
    set: Vec<(String, Node)>,
    emit: Vec<(String, Node)>,
}

/// The rule of a reaction, checked, so its filters and date comparisons are marked. The gates let only right ones pass.
fn rule(model: &Model, pm: &ProcessManager, reaction: &Reaction) -> Result<Rule, String> {
    let event = if let Trigger::Event(r) = &reaction.when { model.event(r) } else { None };
    let mut node = esdm_feel::parse(&reaction.rule).map_err(|e| e.to_string())?;
    let errors = esdm_feel::check(&mut node, &scope(&names_of(&pm.state), event), Wanted::Value);
    let (Node::Context(entries), true) = (node, errors.is_empty()) else {
        return Err(format!("process manager {}: {}", pm.name, errors.join("; ")));
    };
    let mut out = Rule { condition: None, set: Vec::new(), emit: Vec::new() };
    for (name, value) in entries {
        match (name.as_str(), value) {
            ("set", Node::Context(set)) => out.set = set,
            ("emit", Node::Context(emit)) => out.emit = emit,
            (_, value) => out.condition = Some(value),
        }
    }
    Ok(out)
}

/// `src/processes.rs`.
pub fn module(model: &Model) -> Result<String, String> {
    let mut out = Lines::default();
    out.push("use chrono::{DateTime, Utc};");
    out.push("use serde_json::{Value, json};");
    out.blank();
    out.push("use crate::AppState;");
    out.push("use crate::failure::Failure;");
    let emits = active(model).iter().any(|pm| pm.reactions.iter().any(|r| !r.emits.is_empty()));
    out.push(format!("use crate::process::{{{}Outcome, Process, Reacted, Trigger}};", if emits { "Emit, " } else { "" }));
    for pm in active(model) {
        manager(&mut out, model, pm)?;
    }
    Ok(out.finish())
}

fn manager(out: &mut Lines, model: &Model, pm: &ProcessManager) -> Result<(), String> {
    let emitter = Emitter::default();
    let ty = type_name(pm);
    let wire = |r: &esdm_model::EventRef| model.event(r).map(|e| e.r#type.clone()).unwrap_or_default();
    let starts: Vec<String> = pm.starts_when.iter().map(wire).collect();
    let mut handled = starts.clone();
    for reaction in &pm.reactions {
        if let Trigger::Event(e) = &reaction.when {
            handled.push(wire(e));
        }
    }
    handled.sort();
    handled.dedup();
    let alternatives = |types: &[String]| types.iter().map(|t| rust_string(t)).collect::<Vec<_>>().join(" | ");
    out.blank();
    out.push(format!("/// Process manager `{}`.", pm.name));
    out.push(format!("pub struct {ty};"));
    out.blank();
    out.push(format!("impl Process for {ty} {{"));
    out.push("    fn name(&self) -> &'static str {");
    out.push(format!("        {}", rust_string(&pm.name)));
    out.push("    }");
    out.blank();
    out.push("    fn handles(&self, ty: &str) -> bool {");
    out.push(format!("        matches!(ty, {})", alternatives(&handled)));
    out.push("    }");
    out.blank();
    out.push("    fn starts(&self, ty: &str) -> bool {");
    out.push(format!("        matches!(ty, {})", alternatives(&starts)));
    out.push("    }");
    out.blank();
    out.push("    fn key(&self, data: &Value) -> Option<String> {");
    out.push(format!("        match &data[{}] {{", rust_string(&key(&pm.correlation_field))));
    out.push("            Value::String(text) => Some(text.clone()),");
    out.push("            Value::Null => None,");
    out.push("            other => Some(other.to_string()),");
    out.push("        }");
    out.push("    }");
    out.blank();
    let initial: Vec<String> = pm
        .state
        .fields
        .iter()
        .map(|f| {
            let value = if f.name == pm.correlation_field {
                "key".to_owned()
            } else if f.has_default {
                json_value_default(f).to_string()
            } else {
                "null".to_owned()
            };
            format!("{}: {value}", rust_string(&key(&f.name)))
        })
        .collect();
    out.push("    fn initial(&self, key: &str) -> Value {");
    out.push(format!("        json!({{ {} }})", initial.join(", ")));
    out.push("    }");
    out.blank();
    out.push("    fn react(&self, trigger: &Trigger, state: &Value, time: DateTime<Utc>) -> Result<Reacted, Failure> {");
    out.push("        let _ = time;");
    out.push("        let outcome = match trigger {");
    for reaction in &pm.reactions {
        let pattern = match &reaction.when {
            Trigger::Event(e) => format!("Trigger::Event {{ ty: {}, data }}", rust_string(&wire(e))),
            Trigger::Timer(t) => format!("Trigger::Timer({})", rust_string(t)),
        };
        let is_event = matches!(reaction.when, Trigger::Event(_));
        let r = rule(model, pm, reaction)?;
        let scope = |name: &str| -> Option<Binding> {
            match name {
                "state" => Some(Binding::new("state", FeelType::Any, false)),
                "event" if is_event => Some(Binding::new("data", FeelType::Any, false)),
                _ => None,
            }
        };
        let value = |node: &Node| emitter.value(node, &scope).map_err(|e| format!("process manager {}: {e}", pm.name));
        out.push(format!("            {pattern} => {{"));
        if !is_event {
            out.push("                let data = &Value::Null;");
        }
        out.push("                let _ = data;");
        if let Some(condition) = &r.condition {
            out.push(format!("                if !({}) {{", emitter.guard(condition, &scope).map_err(|e| e.to_string())?));
            out.push("                    return Ok(Reacted::Unmet);");
            out.push("                }");
        }
        if r.set.is_empty() {
            out.push("                let next = state.clone();");
        } else {
            out.push("                let mut next = state.clone();");
            let values: Vec<String> = r.set.iter().map(|(k, n)| Ok(format!("({}, {})", rust_string(k), value(n)?))).collect::<Result<_, String>>()?;
            out.push("                // Every value reads the old state; then all apply together (section 2, step 2).");
            out.push(format!("                let values: Vec<(&str, Value)> = vec![{}];", values.join(", ")));
            out.push("                for (property, value) in values {");
            out.push("                    next[property] = value;");
            out.push("                }");
        }
        let cancel: Vec<String> = reaction.cancel_timers.iter().map(|t| rust_string(t)).collect();
        let mut arm = Vec::new();
        for name in &reaction.set_timers {
            let timer = pm.timers.iter().find(|t| t.name == *name).ok_or("checked by the gates")?;
            let due = match (&timer.after, &timer.at) {
                (Some((n, unit)), _) => format!("Some(crate::process::after(time, {n}, {}))", rust_string(unit)),
                (None, Some(at)) => format!("crate::process::at(&next[{}])", rust_string(&key(at))),
                (None, None) => "None".to_owned(),
            };
            arm.push(format!("({}, {due})", rust_string(name)));
        }
        let emits: Vec<String> = r
            .emit
            .iter()
            .map(|(k, n)| {
                let reference = reaction.emits.iter().find(|c| c.command == *k).ok_or("checked by the gates")?;
                let command = model.command(reference).ok_or("checked by the gates")?;
                let aggregate = model.aggregate(&reference.bounded_context, &reference.aggregate).ok_or("checked by the gates")?;
                let identity = if command.data.has(&aggregate.identity_field) { format!("Some({})", rust_string(&key(&aggregate.identity_field))) } else { "None".to_owned() };
                let ty = format!("{}.{}.{}", command.domain, reference.aggregate, reference.command);
                let data = format!("crate::reaction::stated({}, {})", value(n)?, optional_fields(&command.data));
                Ok(format!("Emit {{ command: {}, ty: {}, identity: {identity}, data: {data} }}", rust_string(k), rust_string(&ty)))
            })
            .collect::<Result<_, String>>()?;
        if emits.is_empty() {
            out.push("                let emit = Vec::new();");
        } else {
            out.push("                // `emit` reads the new state (section 2, step 5).");
            out.push(format!("                let emit = {{\n                    #[allow(unused_variables, reason = \"a model may emit only fields of the event\")]\n                    let state = &next;\n                    vec![{}]\n                }};", emits.join(", ")));
        }
        // An `at` timer reads the new state, so its due time is taken before `next` moves away.
        out.push(format!("                let arm = vec![{}];", arm.join(", ")));
        out.push(format!("                Reacted::Done(Outcome {{ state: next, cancel: vec![{}], arm, emit }})", cancel.join(", ")));
        out.push("            }");
    }
    out.push("            _ => return Ok(Reacted::None),");
    out.push("        };");
    out.push("        Ok(outcome)");
    out.push("    }");
    out.blank();
    out.push("    fn ends(&self, state: &Value) -> bool {");
    let state_scope = |name: &str| (name == "state").then(|| Binding::new("state", FeelType::Any, false));
    let ends: Vec<String> = pm
        .ends_when
        .iter()
        .map(|e| {
            let (node, errors) = esdm_feel::read(&e.rule, &scope(&names_of(&pm.state), None), Wanted::Predicate);
            let node = node.ok_or_else(|| errors.join("; "))?;
            emitter.guard(&node, &state_scope).map_err(|e| e.to_string())
        })
        .collect::<Result<_, String>>()?;
    if ends.is_empty() {
        out.push("        let _ = state;");
        out.push("        false");
    } else {
        out.push(format!("        {}", ends.join("\n            || ")));
    }
    out.push("    }");
    out.blank();
    let mut commands: Vec<&esdm_model::CommandRef> = pm.reactions.iter().flat_map(|r| &r.emits).collect();
    let mut seen = std::collections::HashSet::new();
    commands.retain(|c| seen.insert(&c.command));
    let unused = if commands.is_empty() { "_" } else { "" };
    out.push(format!("    async fn dispatch(&self, {unused}app: &AppState, command: &str, {unused}id: &str, {unused}data: Value) -> Result<(), Failure> {{"));
    if commands.is_empty() {
        out.push("        Err(Failure::fatal(format!(\"{command} is not emitted here\")))");
    } else {
        out.push("        match command {");
        for command in commands {
            let module = format!("crate::{}::{}", ident(&command.bounded_context), ident(&command.aggregate));
            let bare = ident(&command.command).trim_start_matches("r#").to_owned();
            out.push(format!("            {} => {module}::run_{bare}(app, data, id, Some(id)).await.map(|_| ()).map_err(Failure::from),", rust_string(&command.command)));
        }
        out.push("            other => Err(Failure::fatal(format!(\"{other} is not emitted here\"))),");
        out.push("        }");
    }
    out.push("    }");
    out.push("}");
    Ok(())
}
