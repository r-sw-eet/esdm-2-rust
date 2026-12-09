use esdm_model::names::studly;
use esdm_model::{Aggregate, Command, Event, Field, Lifecycle, Model, Scenario, Schema};
use serde_json::{Map, Value};

use super::Lines;
use super::boundary;
use super::feel;
use super::types::{default_literal, ident, is_copy, is_optional_input, key, owned, rust_string, rust_type};

pub fn event_enum(aggregate: &Aggregate) -> String {
    studly(&aggregate.name) + "Event"
}

pub fn state_type(aggregate: &Aggregate) -> String {
    studly(&aggregate.name) + "State"
}

pub fn subject_root(aggregate: &Aggregate) -> String {
    format!("/{}", aggregate.name)
}

/// Commands the emitter can run: those whose primary event exists on the aggregate.
pub fn runnable_commands(aggregate: &Aggregate) -> Vec<(&Command, &Event)> {
    aggregate
        .commands
        .iter()
        .filter_map(|c| c.primary_event().and_then(|e| aggregate.event(e)).map(|e| (c, e)))
        .collect()
}

/// The name of the identity in a command; a free-standing one mints it and has none.
fn identity(aggregate: &Aggregate) -> Option<&str> {
    (!aggregate.free).then_some(aggregate.identity_field.as_str())
}

fn created_at<'a>(aggregate: &Aggregate, command: &'a Command) -> Option<&'a Field> {
    identity(aggregate).and_then(|name| command.data.field(name))
}

/// The module for one aggregate: events, state and fold, commands, deciders, HTTP handlers, tests.
pub fn aggregate_module(model: &Model, aggregate: &Aggregate) -> Result<String, String> {
    let mut out = Lines::default();
    let has_commands = !runnable_commands(aggregate).is_empty();
    out.push("use serde::{Deserialize, Serialize};");
    if has_commands {
        out.push("use axum::Json;");
        out.push("use axum::extract::State;");
        out.push("use serde_json::Value;");
        out.blank();
        out.push("use crate::AppState;");
        out.push("use crate::error::{ApiError, DomainError};");
        out.push("use crate::http::{CommandBody, CorrelationId};");
        out.push("use crate::store::DomainEvent;");
    } else {
        out.blank();
        out.push("use crate::store::DomainEvent;");
    }
    out.blank();
    events(&mut out, aggregate);
    state(&mut out, aggregate)?;
    for (command, _) in runnable_commands(aggregate) {
        let taken = |field: &Field| command.publishes.iter().filter_map(|e| aggregate.event(e)).any(|e| e.data.field(&field.name).is_some());
        if !command.data.fields.iter().all(taken) {
            out.push("#[allow(dead_code, reason = \"no event takes every field over\")]");
        }
        command_struct(&mut out, &studly(&command.name), &command.data, identity(aggregate).unwrap_or_default());
        decider(&mut out, model, aggregate, command)?;
    }
    if has_commands {
        handlers(&mut out, model, aggregate);
    } else {
        out.push("/// M3 `subject`: the subject of one instance.");
        out.push("#[allow(dead_code, reason = \"no command writes this aggregate\")]");
        subject_fn(&mut out, aggregate);
    }
    tests(&mut out, model, aggregate);
    Ok(out.finish())
}

fn events(out: &mut Lines, aggregate: &Aggregate) {
    let name = event_enum(aggregate);
    out.push("// Names and sizes of the variants come from the model, where events usually repeat the aggregate name.");
    out.push("#[allow(clippy::enum_variant_names, clippy::large_enum_variant)]");
    out.push("#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]");
    out.push("#[serde(tag = \"type\", content = \"payload\")]");
    out.push(format!("pub enum {name} {{"));
    for event in &aggregate.events {
        out.push(format!("    #[serde(rename = {})]", rust_string(&event.r#type)));
        out.push(format!("    {0}({0}),", studly(&event.name)));
    }
    out.push("}");
    out.blank();
    out.push(format!("impl DomainEvent for {name} {{}}"));
    out.blank();
    for event in &aggregate.events {
        event_struct(out, &studly(&event.name), &event.data);
    }
}

/// An event's payload. Every field is optional: one that is absent stays absent, and an older event still replays;
/// whether a payload fits the model is the schema check's to say, not the type's.
fn event_struct(out: &mut Lines, name: &str, schema: &Schema) {
    out.push("#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]");
    if schema.fields.is_empty() {
        out.push(format!("pub struct {name} {{}}"));
        out.blank();
        return;
    }
    out.push(format!("pub struct {name} {{"));
    for field in &schema.fields {
        out.push(format!(
            "    #[serde(rename = {}, default, deserialize_with = \"crate::store::stated\", skip_serializing_if = \"Option::is_none\")]",
            rust_string(&key(&field.name))
        ));
        out.push(format!("    pub {}: Option<{}>,", ident(&field.name), rust_type(field)));
    }
    out.push("}");
    out.blank();
}

/// A command's data, read after its schema check; the identity stays the JSON value the caller sent.
fn command_struct(out: &mut Lines, name: &str, schema: &Schema, identity: &str) {
    out.push("#[derive(Debug, Clone, Deserialize)]");
    if schema.fields.is_empty() {
        out.push(format!("pub struct {name} {{}}"));
        out.blank();
        return;
    }
    out.push(format!("pub struct {name} {{"));
    let mut defaults = Vec::new();
    for field in &schema.fields {
        let mut attrs = vec![format!("rename = {}", rust_string(&key(&field.name)))];
        let ty = if field.name == identity { "Value" } else { rust_type(field) };
        let optional = field.name == identity || is_optional_input(field);
        if optional {
            attrs.push("default".to_owned());
            attrs.push("deserialize_with = \"crate::store::stated\"".to_owned());
        } else if field.has_default {
            let function = format!("default_{}_{}", ident(name).trim_start_matches("r#"), ident(&field.name).trim_start_matches("r#"));
            attrs.push(format!("default = {}", rust_string(&function)));
            defaults.push((function, field));
        }
        out.push(format!("    #[serde({})]", attrs.join(", ")));
        out.push(format!("    pub {}: {},", ident(&field.name), if optional { format!("Option<{ty}>") } else { ty.to_owned() }));
    }
    out.push("}");
    out.blank();
    for (function, field) in defaults {
        out.push(format!("fn {function}() -> {} {{", rust_type(field)));
        out.push(format!("    {}", default_literal(field)));
        out.push("}");
        out.blank();
    }
}

/// A command's JSON schema as its router checks it: top-level names in their wire form, the identity of any type.
fn command_schema(aggregate: &Aggregate, command: &Command) -> String {
    let mut schema = wire_schema(&command.data);
    if let Some(name) = identity(aggregate)
        && let Some(Value::Object(identity)) = schema["properties"].get_mut(key(name))
    {
        identity.remove("type");
    }
    schema.to_string()
}

/// The JSON schema of a payload with its top-level names in their wire form.
pub fn wire_schema(schema: &Schema) -> Value {
    let properties: Map<String, Value> = schema.fields.iter().map(|f| (key(&f.name), Value::Object(f.schema.clone()))).collect();
    let required: Vec<String> = schema.fields.iter().filter(|f| f.required && !f.has_default).map(|f| key(&f.name)).collect();
    serde_json::json!({ "type": "object", "properties": properties, "required": required })
}

fn state(out: &mut Lines, aggregate: &Aggregate) -> Result<(), String> {
    let name = state_type(aggregate);
    let has_machine = aggregate.state_machine.is_some();
    if has_machine {
        out.push("/// Write model; `status` is the 0001 state machine position, `None` before the first event.");
    } else {
        out.push("/// Write model, folded from the aggregate's events.");
    }
    out.push("#[derive(Debug, Clone, Default, PartialEq)]");
    out.push(format!("pub struct {name} {{"));
    out.push(format!("    pub {}: String,", ident(&aggregate.identity_field)));
    for field in state_fields(aggregate) {
        out.push(format!("    pub {}: Option<{}>,", ident(&field.name), rust_type(field)));
    }
    if has_machine {
        out.push("    pub status: Option<&'static str>,");
    }
    out.push("}");
    out.blank();
    if aggregate.commands.iter().any(|c| is_judged(aggregate, c)) {
        out.push(format!("type Invariant = (&'static str, fn(&{name}) -> bool);"));
        out.blank();
    }
    out.push(format!("impl {name} {{"));
    out.push("    /// M3 `evolve`: one event applied to the state.");
    out.push(format!("    pub fn evolve(&mut self, event: &{}) {{", event_enum(aggregate)));
    out.push("        match event {");
    for event in &aggregate.events {
        let assigns = state_assignments(aggregate, event);
        let binding = if assigns.iter().any(|a| a.contains("e.")) { "e" } else { "_" };
        if assigns.is_empty() {
            out.push(format!("            {}::{}(_) => {{}}", event_enum(aggregate), studly(&event.name)));
            continue;
        }
        out.push(format!("            {}::{}({binding}) => {{", event_enum(aggregate), studly(&event.name)));
        for assign in assigns {
            out.push(format!("                {assign}"));
        }
        out.push("            }");
    }
    out.push("        }");
    out.push("    }");
    out.blank();
    out.push(format!("    pub fn fold<'a>(id: &str, events: impl IntoIterator<Item = &'a {}>) -> Self {{", event_enum(aggregate)));
    let rest = if state_fields(aggregate).is_empty() && !has_machine { "" } else { ", ..Self::default()" };
    out.push(format!("        let mut state = Self {{ {}: id.to_owned(){rest} }};", ident(&aggregate.identity_field)));
    out.push("        for event in events {");
    out.push("            state.evolve(event);");
    out.push("        }");
    out.push("        state");
    out.push("    }");
    out.blank();
    out.push("    /// M3 `admit`: the command is allowed in the state the subject is in, else `ILLEGAL_TRANSITION`.");
    if !has_machine || !aggregate.commands.iter().any(|c| c.lifecycle != Lifecycle::Create) {
        out.push("    #[allow(dead_code, reason = \"no command of this aggregate names the states it starts from\")]");
    }
    if has_machine {
        out.push("    pub fn admit(&self, command: &'static str, from: &[&str]) -> Result<(), DomainError> {");
        out.push("        match self.status {");
        out.push("            Some(status) if from.contains(&status) => Ok(()),");
        out.push("            status => Err(DomainError::illegal_transition(command, status)),");
        out.push("        }");
    } else {
        out.push("    pub fn admit(&self, _command: &'static str, _from: &[&str]) -> Result<(), DomainError> {");
        out.push("        Ok(())");
    }
    out.push("    }");
    invariants(out, aggregate)?;
    out.push("}");
    out.blank();
    Ok(())
}

/// The compiled invariants of an aggregate (0002), in the order of the model.
fn rules(aggregate: &Aggregate) -> Vec<(String, esdm_feel::Node)> {
    crate::gates::aggregates::invariants(aggregate).1
}

/// Whether the invariants judge a command: one whose events delete the aggregate ends them with it.
fn is_judged(aggregate: &Aggregate, command: &Command) -> bool {
    let deletes = command.publishes.iter().filter_map(|e| aggregate.event(e)).any(|e| e.lifecycle == Lifecycle::Delete);
    !deletes && !rules(aggregate).is_empty()
}

fn invariants(out: &mut Lines, aggregate: &Aggregate) -> Result<(), String> {
    let rules = rules(aggregate);
    if !aggregate.commands.iter().any(|c| is_judged(aggregate, c)) {
        return Ok(());
    }
    out.blank();
    out.push("    /// The invariants of the model; null is not true.");
    out.push("    const INVARIANTS: &[Invariant] = &[");
    for (name, node) in &rules {
        let test = feel::predicate(aggregate, node).map_err(|e| format!("{}: invariant {name}: {e}", aggregate.name))?;
        out.push(format!("        ({}, |{}| {test}),", rust_string(name), if test.contains("state") { "state" } else { "_" }));
    }
    out.push("    ];");
    out.blank();
    out.push("    /// The first invariant the new events break refuses the command; an `allowed` one only if it held before them.");
    out.push(format!("    fn keep(&self, command: &'static str, events: &[{}], allowed: &[&str]) -> Result<(), DomainError> {{", event_enum(aggregate)));
    out.push("        let mut after = self.clone();");
    out.push("        events.iter().for_each(|event| after.evolve(event));");
    out.push("        match Self::INVARIANTS.iter().find(|(name, holds)| !holds(&after) && !(allowed.contains(name) && !holds(self))) {");
    out.push("            Some((name, _)) => Err(DomainError::invariant_violation(command, name)),");
    out.push("            None => Ok(()),");
    out.push("        }");
    out.push("    }");
    Ok(())
}

/// The state's own fields; a state machine keeps `status` itself.
fn state_fields(aggregate: &Aggregate) -> Vec<&Field> {
    let machine = aggregate.state_machine.is_some();
    aggregate.non_identity_state().into_iter().filter(|f| !(machine && f.name == "status")).collect()
}

/// The fold for one event: what it sets on the state, mirroring the family's reducer.
fn state_assignments(aggregate: &Aggregate, event: &Event) -> Vec<String> {
    let mut out = Vec::new();
    match event.lifecycle {
        Lifecycle::Create => {
            for field in state_fields(aggregate) {
                let value = match event.data.field(&field.name) {
                    Some(source) => {
                        let default = [source, field].into_iter().find(|f| f.has_default);
                        let value = moved(&format!("e.{}", ident(&field.name)), source, field);
                        default.map_or(value.clone(), |_| or(&value, &with_default(field, default)))
                    }
                    None if field.has_default => format!("Some({})", default_literal(field)),
                    None => continue,
                };
                out.push(format!("self.{} = {value};", ident(&field.name)));
            }
        }
        Lifecycle::Mutate => {
            for source in &event.data.fields {
                if source.name == aggregate.identity_field {
                    continue;
                }
                if let Some(field) = state_fields(aggregate).into_iter().find(|f| f.name == source.name) {
                    let name = ident(&field.name);
                    out.push(format!("if e.{name}.is_some() {{"));
                    out.push(format!("    self.{name} = {};", moved(&format!("e.{name}"), source, field)));
                    out.push("}".to_owned());
                }
            }
        }
        Lifecycle::Delete => {}
    }
    if let Some(machine) = &aggregate.state_machine {
        let target = machine
            .transition_target(&event.name)
            .map(str::to_owned)
            .or_else(|| (event.lifecycle == Lifecycle::Create).then(|| machine.initial.clone()));
        if let Some(target) = target {
            out.push(format!("self.status = Some({});", rust_string(&target)));
        }
    }
    out
}

/// `field` with the default another schema of the same name declares.
fn with_default(field: &Field, default: Option<&Field>) -> Field {
    match default {
        Some(source) => Field { default: source.default.clone(), has_default: true, ..field.clone() },
        None => field.clone(),
    }
}

/// The optional `expr` of field `from` as one of field `to`: a clone, or a JSON round trip when the types differ.
fn moved(expr: &str, from: &Field, to: &Field) -> String {
    if rust_type(from) == rust_type(to) { owned_option(expr, from) } else { format!("{expr}.as_ref().and_then(crate::write::convert)") }
}

fn owned_option(expr: &str, field: &Field) -> String {
    if is_copy(field) { expr.to_owned() } else { format!("{expr}.clone()") }
}

/// M3 `decide_<command>`.
pub fn decide_fn(command: &Command) -> String {
    format!("decide_{}", ident(&command.name).trim_start_matches("r#"))
}

fn decider(out: &mut Lines, model: &Model, aggregate: &Aggregate, command: &Command) -> Result<(), String> {
    let state = state_type(aggregate);
    out.push(format!("/// M3 `decide_{}`.", esdm_model::names::snake(&command.name)));
    out.push(format!(
        "pub fn {}(state: &{state}, command: &{}) -> Result<Vec<{}>, DomainError> {{",
        decide_fn(command),
        studly(&command.name),
        event_enum(aggregate)
    ));
    if command.lifecycle != Lifecycle::Create
        && let Some(machine) = &aggregate.state_machine
    {
        let admit = machine.admit_for(&command.name);
        let from: Vec<String> = machine.admitted_in(&command.name).into_iter().map(rust_string).collect();
        out.push(format!("    state.admit({}, &[{}])?;", rust_string(&command.name), from.join(", ")));
        if let Some(when) = admit.and_then(|a| a.when.as_deref()).filter(|w| !w.is_empty()) {
            let expr = feel::guard(aggregate, when).map_err(|e| format!("{}.when \"{when}\": {e}", command.name))?;
            out.push(format!("    if !({expr}) {{"));
            out.push(format!("        return Err(DomainError::guard_violation({}, {}));", rust_string(&command.name), rust_string(when)));
            out.push("    }");
        }
    }
    let events: Vec<String> = command
        .publishes
        .iter()
        .filter_map(|name| aggregate.event(name))
        .map(|event| {
            let fields: Vec<String> = event.data.fields.iter().map(|f| format!("{}: {}", ident(&f.name), event_value(model, aggregate, command, f))).collect();
            let body = if fields.is_empty() { String::new() } else { format!(" {} ", fields.join(", ")) };
            format!("{}::{1}({1} {{{body}}})", event_enum(aggregate), studly(&event.name))
        })
        .collect();
    if !events.iter().any(|event| event.contains("command.")) {
        out.push("    let _ = command;");
    }
    if !events.iter().any(|event| event.contains("state.")) && command.lifecycle == Lifecycle::Create && !is_judged(aggregate, command) {
        out.push("    let _ = state;");
    }
    if is_judged(aggregate, command) {
        // A create has no state before it that could be broken.
        let allowed = if command.lifecycle == Lifecycle::Create { String::new() } else { allowed(command) };
        out.push(format!("    let events = vec![{}];", events.join(", ")));
        out.push(format!("    state.keep({}, &events, &[{allowed}])?;", rust_string(&command.name)));
        out.push("    Ok(events)");
    } else {
        out.push(format!("    Ok(vec![{}])", events.join(", ")));
    }
    out.push("}");
    out.blank();
    Ok(())
}

fn allowed(command: &Command) -> String {
    command.allowed_while_broken.iter().map(|name| rust_string(name)).collect::<Vec<_>>().join(", ")
}

/// A value, or the default of its field.
fn or(value: &str, field: &Field) -> String {
    let default = default_literal(field);
    if default == "Vec::new()" {
        return format!("Some({value}.unwrap_or_default())");
    }
    if default.contains('(') { format!("Some({value}.unwrap_or_else(|| {default}))") } else { format!("{value}.or(Some({default}))") }
}

/// What gives an event field its value: the command, else the key of a bound command or the state of a change, else the
/// default of the event. An optional field nothing gives is left out.
fn event_value(model: &Model, aggregate: &Aggregate, command: &Command, field: &Field) -> String {
    let id = || {
        let id = format!("Some(state.{}.clone())", ident(&aggregate.identity_field));
        if rust_type(field) == "String" { id } else { format!("{id}.as_ref().and_then(crate::write::convert)") }
    };
    let or_default = |value: String| if field.has_default { or(&value, field) } else { value };
    // Only a stream of an older model lacks what is required today; its commands still work.
    let or_empty = |value: String| if field.required { or(&value, field) } else { or_default(value) };
    let given = |input: &Field| {
        let expr = format!("command.{}", ident(&input.name));
        if is_optional_input(input) {
            or_default(moved(&expr, input, field))
        } else if rust_type(input) == rust_type(field) {
            format!("Some({})", owned(&expr, input))
        } else {
            format!("crate::write::convert(&{expr})")
        }
    };
    if identity(aggregate) == Some(field.name.as_str()) {
        return id();
    }
    if let Some(input) = command.data.field(&field.name) {
        return given(input);
    }
    if let Some(key) = boundary::bound(model, command).and_then(|b| b.keys.iter().find(|k| k.name == field.name)) {
        return match (key.source.as_str(), key.field.as_deref().and_then(|f| command.data.field(f))) {
            ("command-payload", Some(input)) => given(input),
            ("static", _) => format!("crate::write::convert(&serde_json::json!({}))", key.value.clone().unwrap_or_default()),
            _ => id(),
        };
    }
    if command.lifecycle != Lifecycle::Create {
        if aggregate.state_machine.is_some() && field.name == "status" && (aggregate.state.has("status") || !field.has_default) {
            return or_default("state.status.map(str::to_owned)".to_owned());
        }
        if let Some(source) = state_fields(aggregate).into_iter().find(|f| f.name == field.name) {
            return or_empty(moved(&format!("state.{}", ident(&field.name)), source, field));
        }
    }
    if field.has_default { format!("Some({})", default_literal(field)) } else { "None".to_owned() }
}

/// What a command brings to the boundaries its write touches.
fn boundary_rules(model: &Model, command: &Command) -> String {
    let bound = boundary::bound(model, command).filter(|b| b.feel).map(|b| {
        let keys = b.keys.iter().map(|key| {
            let value = match (key.source.as_str(), &key.field) {
                ("command-payload", Some(field)) => format!("command.{}", ident(field)),
                ("static", _) => key.value.clone().unwrap_or_default().to_string(),
                _ => "id".to_owned(),
            };
            format!("({}.to_owned(), serde_json::json!({value}))", rust_string(&key.name))
        });
        format!("({}, crate::dcb::Keys::from_iter([{}]))", rust_string(&b.name), keys.collect::<Vec<_>>().join(", "))
    });
    match (bound, allowed(command)) {
        (None, names) if names.is_empty() => "crate::write::Rules::default()".to_owned(),
        (None, names) => format!("crate::write::Rules {{ bound: None, allowed: &[{names}] }}"),
        (Some(bound), names) => format!("crate::write::Rules {{ bound: Some({bound}), allowed: &[{names}] }}"),
    }
}

fn handlers(out: &mut Lines, model: &Model, aggregate: &Aggregate) {
    let state = state_type(aggregate);
    let events = event_enum(aggregate);
    let id_key = key(&aggregate.identity_field);
    out.push("/// M3 `subject`: the subject of one instance; a policy names its lane with it.");
    subject_fn(out, aggregate);
    let checked = |c: &Command| boundary::checks(model, aggregate, c);
    for (command, _) in runnable_commands(aggregate) {
        let name = decide_fn(command);
        let ident_name = ident(&command.name);
        let bare = ident_name.trim_start_matches("r#");
        let input = studly(&command.name);
        let schema = format!("{}_SCHEMA", esdm_model::names::snake(&command.name).to_uppercase());
        out.push(format!("static {schema}: std::sync::LazyLock<Value> = crate::write::schema!({});", rust_string(&command_schema(aggregate, command))));
        out.blank();
        let message_type = format!("{}.{}.{}", command.domain, command.aggregate, command.name);
        let creates = command.lifecycle == Lifecycle::Create;
        let id_field = created_at(aggregate, command);
        let door = format!("accept(data, &{schema}, {}, {creates})", id_field.map_or_else(|| "None".to_owned(), |f| format!("Some({})", rust_string(&key(&f.name)))));
        let mut router = |function: &str, about: &str, read: &str| {
            out.push(format!("/// M3 `{function}_{bare}`: {about}"));
            if function == "run" {
                out.push("#[allow(dead_code, reason = \"no reaction sends this command\")]");
            }
            out.push(format!("pub async fn {function}_{bare}(app: &AppState, data: Value, correlation_id: &str, causation: Option<&str>) -> Result<Value, ApiError> {{"));
            out.push(format!("    let run = async {{ execute_{bare}(app, crate::http::{read}?, correlation_id, causation).await }};"));
            out.push(format!("    crate::otel::routed(\"commandRouter\", {}, correlation_id, run).await", rust_string(&message_type)));
            out.push("}");
            out.blank();
        };
        router("accept", &format!("routes `{}` as a caller or a webhook sends it.", command.name), &door);
        router("run", "the same for a policy or a process manager; its `causation` makes a replay of the reaction a no-op.", &format!("decode(data, &{schema})"));
        out.push(format!(
            "async fn execute_{bare}(app: &AppState, command: {input}, correlation_id: &str, causation: Option<&str>) -> Result<Value, ApiError> {{"
        ));
        let id_input = id_field.map(|f| format!("command.{}.as_ref()", ident(&f.name)));
        if command.lifecycle == Lifecycle::Create {
            match id_input {
                // A caller-assigned identity makes the create idempotent: a repeat hits the pristine check.
                Some(id) => {
                    out.push(format!("    let id = match {id} {{"));
                    out.push("        Some(id) => crate::write::assert_safe_id(id)?.to_owned(),");
                    out.push("        None => crate::write::minted_id(causation),");
                    out.push("    };");
                }
                None => out.push("    let id = crate::write::minted_id(causation);"),
            }
            out.push("    let subject = subject(&id);");
            out.push(format!("    let decide = || {name}(&{state}::fold(&id, []), &command);"));
            if checked(command) {
                out.push(format!("    let rules = {};", boundary_rules(model, command)));
                out.push(format!("    crate::write::create_checked(&app.store, &subject, {}, correlation_id, causation, rules, decide).await?;", rust_string(&command.name)));
            } else {
                out.push("    crate::write::create(&app.store, &subject, correlation_id, causation, decide).await?;");
            }
        } else {
            out.push(format!("    let id = crate::write::subject_id({});", id_input.unwrap_or_else(|| "None".to_owned())));
            let (write, rules) = if checked(command) { ("mutate_checked", "rules, ") } else { ("mutate", "") };
            out.push(format!("    let decide = |events: &[{events}]| {name}(&{state}::fold(id, events), &command);"));
            out.push("    // An id no subject can hold names none, so no store is asked for it.");
            out.push("    if id.is_empty() {");
            out.push(format!("        return Err(DomainError::illegal_transition({}, None).into());", rust_string(&command.name)));
            out.push("    }");
            if checked(command) {
                out.push(format!("    let rules = {};", boundary_rules(model, command)));
            }
            out.push(format!(
                "    crate::write::{write}(&app.store, &subject(id), {}, correlation_id, causation, {rules}decide).await?;",
                rust_string(&command.name)
            ));
        }
        out.push(format!("    Ok(serde_json::json!({{ {}: id }}))", rust_string(&id_key)));
        out.push("}");
        out.blank();
        post_handler(out, bare);
    }
}

fn subject_fn(out: &mut Lines, aggregate: &Aggregate) {
    out.push("pub fn subject(id: &str) -> String {");
    out.push(format!("    format!(\"{}/{{id}}\")", subject_root(aggregate)));
    out.push("}");
    out.blank();
}

fn post_handler(out: &mut Lines, bare: &str) {
    out.push(format!("pub async fn post_{bare}("));
    out.push("    State(app): State<AppState>,");
    out.push("    CorrelationId(correlation_id): CorrelationId,");
    out.push("    CommandBody(body): CommandBody,");
    out.push(") -> Result<Json<Value>, ApiError> {");
    out.push(format!("    accept_{bare}(&app, body, &correlation_id, None).await.map(Json)"));
    out.push("}");
    out.blank();
}

fn tests(out: &mut Lines, model: &Model, aggregate: &Aggregate) {
    let scenarios: Vec<&Scenario> = model
        .features
        .iter()
        .filter(|f| f.bounded_context == aggregate.bounded_context && f.aggregate == aggregate.name)
        .flat_map(|f| &f.scenarios)
        .filter(|s| {
            aggregate.command(&s.command_name).and_then(|c| c.primary_event()).and_then(|e| aggregate.event(e)).is_some()
        })
        .collect();
    if scenarios.is_empty() {
        return;
    }
    out.push("#[cfg(test)]");
    out.push("mod tests {");
    out.push("    use serde_json::json;");
    out.blank();
    out.push("    use super::*;");
    out.push("    use crate::store::testing::assert_event;");
    let mut seen = std::collections::HashSet::new();
    for scenario in scenarios {
        let command = aggregate.command(&scenario.command_name).expect("filtered above");
        let mut name = ident(&scenario.name).trim_start_matches("r#").to_owned();
        while !seen.insert(name.clone()) {
            name.push('_');
        }
        out.blank();
        out.push("    #[test]");
        out.push(format!("    fn {name}() {{"));
        if let Some(reason) = scenario.rejection_reason.as_deref().filter(|_| scenario.is_rejection()) {
            out.push(format!("        // {}", reason.replace('\n', " ")));
        }
        let id = scenario_id(aggregate, scenario);
        let state = state_type(aggregate);
        if scenario.given.is_empty() {
            out.push(format!("        let state = {state}::fold({}, []);", rust_string(&id)));
        } else {
            out.push("        let given: Vec<_> = [");
            for example in &scenario.given {
                if let Some(event) = aggregate.event(&example.event) {
                    let wire = serde_json::json!({ "type": event.r#type, "payload": camel_keys(&event.data, &example.data) });
                    out.push(format!("            json!({wire}),"));
                }
            }
            out.push("        ]");
            out.push("        .into_iter()");
            out.push("        .map(|e| serde_json::from_value(e).expect(\"a given event matches its schema\"))");
            out.push("        .collect();");
            out.push(format!("        let state = {state}::fold({}, &given);", rust_string(&id)));
        }
        // Scenarios test the decider, not input validation, so a required field they omit gets its empty value.
        let mut data = camel_keys(&command.data, &scenario.command_data);
        for field in command.data.fields.iter().filter(|f| f.required && !scenario.command_data.contains_key(&f.name)) {
            data.insert(key(&field.name), super::types::json_value_default(field));
        }
        let data = Value::Object(data);
        out.push(format!(
            "        let command: {} = serde_json::from_value(json!({data})).expect(\"the command matches its schema\");",
            studly(&command.name)
        ));
        if scenario.is_rejection() {
            out.push(format!("        assert!({}(&state, &command).is_err());", decide_fn(command)));
        } else {
            out.push(format!("        let events = {}(&state, &command).expect(\"the command is accepted\");", decide_fn(command)));
            out.push(format!("        assert_eq!(events.len(), {});", scenario.then_events.len()));
            for (index, example) in scenario.then_events.iter().enumerate() {
                let (ty, payload) = match aggregate.event(&example.event) {
                    Some(event) => (event.r#type.clone(), Value::Object(camel_keys(&event.data, &example.data))),
                    None => (String::new(), Value::Object(Map::new())),
                };
                out.push(format!("        assert_event(&events[{index}], {}, &json!({payload}));", rust_string(&ty)));
            }
        }
        out.push("    }");
    }
    out.push("}");
}

/// A scenario's declared fields under their wire keys, in schema order; undeclared ones stay absent.
fn camel_keys(schema: &Schema, data: &Map<String, Value>) -> Map<String, Value> {
    schema
        .fields
        .iter()
        .filter_map(|f| data.get(&f.name).map(|v| (key(&f.name), v.clone())))
        .collect()
}

/// The aggregate id a scenario works on: command data, else the then events, else the given ones.
fn scenario_id(aggregate: &Aggregate, scenario: &Scenario) -> String {
    let id = &aggregate.identity_field;
    let text = |v: &Value| v.as_str().map_or_else(|| v.to_string(), str::to_owned);
    scenario
        .command_data
        .get(id)
        .filter(|v| !v.is_null())
        .or_else(|| scenario.then_events.iter().find_map(|e| e.data.get(id).filter(|v| !v.is_null())))
        .or_else(|| scenario.given.iter().find_map(|e| e.data.get(id).filter(|v| !v.is_null())))
        .map(text)
        .unwrap_or_default()
}
