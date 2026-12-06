//! Process managers (proposal 0006): `src/processes.rs`, one `crate::process::Process` per manager
//! whose rules are FEEL. The runtime in `runtime/process.rs` owns the feed, the timers and the commit.

use esdm_feel::{Binding, Emitter, FeelType, Node};
use esdm_model::names::studly;
use esdm_model::{Model, ProcessManager, Reaction, Trigger};

use super::Lines;
use super::types::{ident, json_value_default, key, rust_string};

/// The managers this target compiles; prose ones are skipped (section 9).
pub fn active(model: &Model) -> Vec<&ProcessManager> {
    model.process_managers.iter().filter(|p| p.feel).collect()
}

pub fn skipped(model: &Model) -> Vec<&str> {
    model.process_managers.iter().filter(|p| !p.feel).map(|p| p.name.as_str()).collect()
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

fn rule(pm: &ProcessManager, reaction: &Reaction) -> Result<Rule, String> {
    let fail = |why: String| format!("process manager {} (E5): {why}", pm.name);
    let node = esdm_feel::parse(&reaction.rule).map_err(|e| fail(e.to_string()))?;
    let Node::Context(entries) = node else { return Err(fail("a rule is a FEEL context".to_owned())) };
    let mut out = Rule { condition: None, set: Vec::new(), emit: Vec::new() };
    for (name, value) in entries {
        match (name.as_str(), value) {
            ("condition", value) => out.condition = Some(value),
            ("set", Node::Context(set)) => {
                for (property, _) in &set {
                    if !pm.state.has(property) {
                        return Err(fail(format!("set names {property}, which the state does not declare")));
                    }
                }
                out.set = set;
            }
            ("emit", Node::Context(emit)) => out.emit = emit,
            ("set" | "emit", _) => return Err(fail(format!("{name} is a context"))),
            (other, _) => return Err(fail(format!("{other} is no entry of a rule"))),
        }
    }
    let mut emits: Vec<&str> = reaction.emits.iter().map(|c| c.command.as_str()).collect();
    let mut keys: Vec<&str> = out.emit.iter().map(|(k, _)| k.as_str()).collect();
    emits.sort_unstable();
    keys.sort_unstable();
    if emits != keys {
        return Err(format!("process manager {} (E6): emit keys {keys:?} are not the reaction's emits {emits:?}", pm.name));
    }
    Ok(out)
}

fn trigger_key(trigger: &Trigger) -> String {
    match trigger {
        Trigger::Event(e) => format!("event {}.{}.{}", e.bounded_context, e.aggregate, e.event),
        Trigger::Timer(t) => format!("timer {t}"),
    }
}

/// E1, E2, E4 to E8 and the v1 scope; FEEL identifiers are checked against their two roots.
pub fn validate(model: &Model, pm: &ProcessManager) -> Result<(), String> {
    let fail = |code: &str, why: String| Err(format!("process manager {} ({code}): {why}", pm.name));
    if pm.delivery_guarantee != "at-least-once" || pm.idempotency_owner != "self" {
        return fail("scope", "v1 compiles at-least-once with idempotency owner self only".to_owned());
    }
    let mut events: Vec<_> = pm.starts_when.iter().collect();
    events.extend(pm.reactions.iter().filter_map(|r| if let Trigger::Event(e) = &r.when { Some(e) } else { None }));
    for r in &events {
        let Some(event) = model.event(r) else { return fail("E1", format!("no event {}", r.event)) };
        if !event.data.has(&pm.correlation_field) {
            return fail("E1", format!("{} has no field {}", r.event, pm.correlation_field));
        }
    }
    // The 0002 arithmetic gate over declared types: `state.<p>` by the state schema, `event.<p>` by the handled event's.
    let bind = |node: &esdm_feel::Node, at: &str, event: Option<&esdm_model::Event>, code: &str| -> Result<(), String> {
        let found = esdm_feel::roots(node);
        let mut errors: Vec<String> = found.state.iter().filter(|s| !pm.state.has(s)).map(|s| format!("{at}: no state property \"{s}\"")).collect();
        for e in &found.event {
            match event {
                None => errors.push(format!("{at}: event is not bound here")),
                Some(handled) if !handled.data.has(e) => errors.push(format!("{at}: \"{}\" has no \"{e}\"", handled.name)),
                Some(_) => {}
            }
        }
        errors.extend(found.other.iter().map(|o| format!("{at}: \"{o}\" is neither state nor event")));
        let mut qualified: Vec<(String, &str)> = pm.state.fields.iter().map(|f| (format!("state.{}", f.name), f.json_type.as_str())).collect();
        qualified.extend(event.into_iter().flat_map(|e| e.data.fields.iter().map(|f| (format!("event.{}", f.name), f.json_type.as_str()))));
        let types: Vec<(&str, &str)> = qualified.iter().map(|(name, ty)| (name.as_str(), *ty)).collect();
        errors.extend(esdm_feel::arithmetic_errors(node, &types).into_iter().map(|e| format!("{at}: {e}")));
        if errors.is_empty() { Ok(()) } else { fail(code, errors.join("; ")) }
    };
    let timers: Vec<&str> = pm.timers.iter().map(|t| t.name.as_str()).collect();
    let mut seen = Vec::new();
    for reaction in &pm.reactions {
        for t in reaction.set_timers.iter().chain(&reaction.cancel_timers).chain(match &reaction.when {
            Trigger::Timer(t) => Some(t),
            Trigger::Event(_) => None,
        }) {
            if !timers.contains(&t.as_str()) {
                return fail("E2", format!("timer {t} is not declared"));
            }
        }
        let key = trigger_key(&reaction.when);
        if seen.contains(&key) {
            return fail("E4", format!("{key} has two reactions"));
        }
        seen.push(key);
        let rule = rule(pm, reaction)?;
        let roots: &[&str] = if matches!(reaction.when, Trigger::Timer(_)) { &["state"] } else { &["state", "event"] };
        let nodes = rule.condition.iter().chain(rule.set.iter().map(|(_, n)| n)).chain(rule.emit.iter().map(|(_, n)| n));
        let (handled, at) = match &reaction.when {
            Trigger::Event(e) => {
                let event = model.event(e);
                (event, format!("reaction on event:{}", event.map_or(e.event.as_str(), |ev| ev.r#type.as_str())))
            }
            Trigger::Timer(t) => (None, format!("reaction on timer:{t}")),
        };
        for node in nodes {
            let errors = esdm_feel::validation_errors(node, roots, &[]);
            if !errors.is_empty() {
                return fail("E7", errors.join("; "));
            }
            bind(node, &at, handled, "E7")?;
        }
        for command in &reaction.emits {
            if model.command(command).is_none() {
                return fail("E6", format!("no command {}", command.command));
            }
        }
    }
    for timer in &pm.timers {
        if let Some(at) = &timer.at {
            let ok = pm.state.field(at).is_some_and(|f| f.json_type == "string" && f.format.as_deref() == Some("date-time"));
            if !ok {
                return fail("E3", format!("timer {} reads {at}, which is no date-time state property", timer.name));
            }
        }
    }
    for end in &pm.ends_when {
        let node = esdm_feel::parse(&end.rule).map_err(|e| format!("process manager {} (E8): {e}", pm.name))?;
        let errors = esdm_feel::validation_errors(&node, &["state"], &[]);
        if !errors.is_empty() {
            return fail("E8", format!("{}: {}", end.name, errors.join("; ")));
        }
        bind(&node, &format!("endsWhen {}", end.name), None, "E8")?;
    }
    Ok(())
}

/// `src/processes.rs`.
pub fn module(model: &Model) -> Result<String, String> {
    let mut out = Lines::default();
    out.push("use chrono::{DateTime, Utc};");
    out.push("use serde_json::{Value, json};");
    out.blank();
    out.push("use crate::AppState;");
    out.push("use crate::process::{self, Dispatch, Outcome, Process, Trigger};");
    for pm in active(model) {
        validate(model, pm)?;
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
    out.push("    fn react(&self, trigger: &Trigger, state: &Value, time: DateTime<Utc>) -> Result<Option<Outcome>, String> {");
    out.push("        let _ = time;");
    out.push("        let outcome = match trigger {");
    for reaction in &pm.reactions {
        let pattern = match &reaction.when {
            Trigger::Event(e) => format!("Trigger::Event {{ ty: {}, data }}", rust_string(&wire(e))),
            Trigger::Timer(t) => format!("Trigger::Timer({})", rust_string(t)),
        };
        let is_event = matches!(reaction.when, Trigger::Event(_));
        let r = rule(pm, reaction)?;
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
        match &r.condition {
            Some(c) => out.push(format!("                let applies = {};", emitter.guard(c, &scope).map_err(|e| e.to_string())?)),
            None => out.push("                let applies = true;"),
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
            let timer = pm.timers.iter().find(|t| t.name == *name).ok_or("checked by validate")?;
            let due = match (&timer.after, &timer.at) {
                (Some((n, unit)), _) => format!("Some(process::after(time, {n}, {}))", rust_string(unit)),
                (None, Some(at)) => format!("process::at(&next[{}])", rust_string(&key(at))),
                (None, None) => "None".to_owned(),
            };
            arm.push(format!("({}, {due})", rust_string(name)));
        }
        let emits: Vec<String> = r.emit.iter().map(|(k, n)| Ok(format!("({}, {})", rust_string(k), value(n)?))).collect::<Result<_, String>>()?;
        if emits.is_empty() {
            out.push("                let emit = Vec::new();");
        } else {
            out.push("                // `emit` reads the new state (section 2, step 5).");
            out.push(format!("                let emit = {{ let state = &next; vec![{}] }};", emits.join(", ")));
        }
        // An `at` timer reads the new state, so its due time is taken before `next` moves away.
        out.push(format!("                let arm = vec![{}];", arm.join(", ")));
        out.push(format!("                Outcome {{ applies, state: next, cancel: vec![{}], arm, emit }}", cancel.join(", ")));
        out.push("            }");
    }
    out.push("            _ => return Ok(None),");
    out.push("        };");
    out.push("        Ok(Some(outcome))");
    out.push("    }");
    out.blank();
    out.push("    fn ends(&self, state: &Value) -> bool {");
    let state_scope = |name: &str| (name == "state").then(|| Binding::new("state", FeelType::Any, false));
    let ends: Vec<String> = pm
        .ends_when
        .iter()
        .map(|e| {
            let node = esdm_feel::parse(&e.rule).map_err(|e| e.to_string())?;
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
    out.push("    async fn dispatch(&self, app: &AppState, command: &str, id: &str, data: Value) -> Dispatch {");
    out.push("        match command {");
    let mut commands: Vec<&esdm_model::CommandRef> = pm.reactions.iter().flat_map(|r| &r.emits).collect();
    commands.dedup();
    for command in commands {
        let module = format!("crate::{}::{}", ident(&command.bounded_context), ident(&command.aggregate));
        let bare = ident(&command.command).trim_start_matches("r#").to_owned();
        out.push(format!("            {} => match serde_json::from_value::<{module}::{}>(data) {{", rust_string(&command.command), studly(&command.command)));
        out.push(format!("                Ok(command) => Dispatch::of({module}::run_{bare}(app, command, id, Some(id)).await),"));
        out.push("                Err(error) => Dispatch::Rejected(error.to_string()),");
        out.push("            },");
    }
    out.push("            other => Dispatch::Rejected(format!(\"{other} is not emitted here\")),");
    out.push("        }");
    out.push("    }");
    out.push("}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use esdm_model::{CommandRef, Schema};
    use serde_json::json;

    fn pm(rule_text: &str, emits: &[&str]) -> (ProcessManager, Reaction) {
        let reaction = Reaction {
            when: Trigger::Timer("t".into()),
            rule: rule_text.into(),
            set_timers: Vec::new(),
            cancel_timers: Vec::new(),
            emits: emits.iter().map(|c| CommandRef { bounded_context: "b".into(), aggregate: "a".into(), command: (*c).into() }).collect(),
        };
        let pm = ProcessManager {
            name: "p".into(),
            feel: true,
            delivery_guarantee: "at-least-once".into(),
            idempotency_owner: "self".into(),
            correlation_field: "id".into(),
            correlation_source: "event-field".into(),
            state: Schema::from_raw(json!({"properties": {"id": {"type": "string"}, "outcome": {"type": "string"}}}).as_object().unwrap()),
            starts_when: Vec::new(),
            ends_when: Vec::new(),
            timers: Vec::new(),
            reactions: vec![reaction.clone()],
        };
        (pm, reaction)
    }

    #[test]
    fn a_rule_takes_only_condition_set_and_emit() {
        let (p, r) = pm(r#"{ set: { outcome: "x" }, emit: { "go": { id: state.id } } }"#, &["go"]);
        let parsed = rule(&p, &r).unwrap();
        assert_eq!((parsed.set.len(), parsed.emit.len()), (1, 1));
        // A generator that ignored unknown entries would silently drop a misspelt `condtion`.
        let (p, r) = pm(r#"{ condtion: true }"#, &[]);
        assert!(rule(&p, &r).unwrap_err().contains("E5"));
        let (p, r) = pm(r#"{ set: { nope: 1 } }"#, &[]);
        assert!(rule(&p, &r).unwrap_err().contains("does not declare"));
    }

    #[test]
    fn emit_keys_must_be_exactly_the_reactions_emits() {
        let (p, r) = pm(r#"{ emit: { "go": null } }"#, &["go", "stop"]);
        assert!(rule(&p, &r).unwrap_err().contains("E6"));
        let (p, r) = pm(r#"{ emit: { "go": null, "stop": null } }"#, &["go"]);
        assert!(rule(&p, &r).unwrap_err().contains("E6"));
    }
}
