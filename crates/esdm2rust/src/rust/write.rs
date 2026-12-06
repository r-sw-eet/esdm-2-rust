use esdm_model::names::studly;
use esdm_model::{Aggregate, Command, Event, Field, Lifecycle, Model, Scenario, Schema};
use serde_json::{Map, Value};

use super::Lines;
use super::boundary;
use super::feel;
use super::types::{default_literal, ident, is_optional_input, key, owned, rust_string, rust_type};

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
    for (command, event) in runnable_commands(aggregate) {
        command_input(&mut out, command);
        decider(&mut out, aggregate, command, event)?;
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
    out.push("// Variant names come from the model, where events usually repeat the aggregate name.");
    out.push("#[allow(clippy::enum_variant_names)]");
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
        payload_struct(out, &studly(&event.name), &event.data, true);
    }
}

/// Whether a field's items or properties declare a schema a plain JSON value would not check.
fn has_inner_schema(field: &Field) -> bool {
    match field.json_type.as_str() {
        "array" => field.element.as_deref().is_some_and(|item| item.json_type != "mixed" || has_inner_schema(item)),
        "object" => !field.nested.is_empty(),
        _ => false,
    }
}

/// A payload or command struct. Event fields all default, so an older event still replays.
fn payload_struct(out: &mut Lines, name: &str, schema: &Schema, is_event: bool) {
    let derives = if is_event { "Debug, Clone, PartialEq, Serialize, Deserialize" } else { "Debug, Clone, Deserialize" };
    out.push(format!("#[derive({derives})]"));
    if schema.fields.is_empty() {
        out.push(format!("pub struct {name} {{}}"));
        out.blank();
        return;
    }
    out.push(format!("pub struct {name} {{"));
    let mut defaults = Vec::new();
    let mut shapes = Vec::new();
    for field in &schema.fields {
        let optional = !is_event && is_optional_input(field);
        let mut attrs = vec![format!("rename = {}", rust_string(&key(&field.name)))];
        if field.has_default && !optional {
            let function = format!("default_{}_{}", ident(name).trim_start_matches("r#"), ident(&field.name).trim_start_matches("r#"));
            attrs.push(format!("default = {}", rust_string(&function)));
            defaults.push((function, field));
        } else if is_event || optional {
            attrs.push("default".to_owned());
        }
        let ty = rust_type(field);
        let ty = if optional { format!("Option<{ty}>") } else { ty.to_owned() };
        if has_inner_schema(field) {
            let function = format!("shape_{}_{}", esdm_model::names::snake(name), ident(&field.name).trim_start_matches("r#"));
            attrs.push(format!("deserialize_with = {}", rust_string(&function)));
            shapes.push((function, ty.clone(), field));
        }
        out.push(format!("    #[serde({})]", attrs.join(", ")));
        out.push(format!("    pub {}: {ty},", ident(&field.name)));
    }
    out.push("}");
    out.blank();
    for (function, ty, field) in shapes {
        let schema = serde_json::Value::Object(field.schema.clone()).to_string();
        out.push(format!("fn {function}<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<{ty}, D::Error> {{"));
        out.push(format!("    crate::store::shaped(deserializer, {})", rust_string(&schema)));
        out.push("}");
        out.blank();
    }
    for (function, field) in defaults {
        out.push(format!("fn {function}() -> {} {{", rust_type(field)));
        out.push(format!("    {}", default_literal(field)));
        out.push("}");
        out.blank();
    }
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
    for field in aggregate.non_identity_state() {
        out.push(format!("    pub {}: {},", ident(&field.name), rust_type(field)));
    }
    if has_machine {
        out.push("    pub status: Option<&'static str>,");
    }
    out.push("}");
    out.blank();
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
    out.push(format!("        let mut state = Self {{ {}: id.to_owned(), ..Self::default() }};", ident(&aggregate.identity_field)));
    out.push("        for event in events {");
    out.push("            state.evolve(event);");
    out.push("        }");
    out.push("        state");
    out.push("    }");
    out.blank();
    out.push("    /// M3 `admit`: the command is allowed in the state the subject is in, else `ILLEGAL_TRANSITION`.");
    let used = has_machine && aggregate.state_machine.as_ref().is_some_and(|m| m.admits.iter().any(|a| !a.from.is_empty()));
    if !used {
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
    out.push("}");
    out.blank();
    Ok(())
}

/// The fold for one event: what it sets on the state, mirroring the family's reducer.
fn state_assignments(aggregate: &Aggregate, event: &Event) -> Vec<String> {
    let mut out = Vec::new();
    match event.lifecycle {
        Lifecycle::Create => {
            for field in aggregate.non_identity_state() {
                let value = match event.data.field(&field.name) {
                    Some(source) => moved(&format!("e.{}", ident(&field.name)), source, field),
                    None => default_literal(field),
                };
                out.push(format!("self.{} = {value};", ident(&field.name)));
            }
        }
        Lifecycle::Mutate => {
            for source in &event.data.fields {
                if source.name == aggregate.identity_field {
                    continue;
                }
                if let Some(field) = aggregate.state.field(&source.name) {
                    out.push(format!("self.{} = {};", ident(&field.name), moved(&format!("e.{}", ident(&field.name)), source, field)));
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

/// `expr` of field `from` as a value of field `to`: a clone, or a JSON round trip when the types differ.
fn moved(expr: &str, from: &Field, to: &Field) -> String {
    if rust_type(from) == rust_type(to) { owned(expr, from) } else { format!("crate::write::convert(&{expr})") }
}

/// M3 `decide_<command>`.
pub fn decide_fn(command: &Command) -> String {
    format!("decide_{}", ident(&command.name).trim_start_matches("r#"))
}

fn command_input(out: &mut Lines, command: &Command) {
    payload_struct(out, &studly(&command.name), &command.data, false);
}

fn decider(out: &mut Lines, aggregate: &Aggregate, command: &Command, event: &Event) -> Result<(), String> {
    let state = state_type(aggregate);
    out.push(format!("/// M3 `decide_{}`.", esdm_model::names::snake(&command.name)));
    out.push(format!(
        "pub fn {}(state: &{state}, command: &{}) -> Result<Vec<{}>, DomainError> {{",
        decide_fn(command),
        studly(&command.name),
        event_enum(aggregate)
    ));
    let mut uses_command = false;
    if command.lifecycle != Lifecycle::Create
        && let Some(admit) = aggregate.state_machine.as_ref().and_then(|m| m.admit_for(&command.name))
    {
        if !admit.from.is_empty() {
            let from: Vec<_> = admit.from.iter().map(|s| rust_string(s)).collect();
            out.push(format!("    state.admit({}, &[{}])?;", rust_string(&command.name), from.join(", ")));
        }
        if let Some(when) = admit.when.as_deref().filter(|w| !w.is_empty()) {
            let expr = feel::guard(aggregate, when).map_err(|e| format!("{}.when \"{when}\": {e}", command.name))?;
            out.push(format!("    if !({expr}) {{"));
            out.push("        return Err(DomainError::GuardViolation {".to_owned());
            out.push(format!("            command: {},", rust_string(&command.name)));
            out.push(format!("            message: {}.to_owned(),", rust_string(&format!("{} requires: {when}", command.name))));
            out.push("        });");
            out.push("    }");
        }
    }
    let mut fields = Vec::new();
    for field in &event.data.fields {
        let value = if field.name == aggregate.identity_field {
            moved(&format!("state.{}", ident(&aggregate.identity_field)), &string_field(), field)
        } else if let Some(input) = command.data.field(&field.name) {
            uses_command = true;
            let expr = format!("command.{}", ident(&input.name));
            if is_optional_input(input) {
                let inner = if rust_type(input) == rust_type(field) {
                    format!("{expr}.clone()")
                } else {
                    format!("{expr}.as_ref().map(crate::write::convert)")
                };
                format!("{inner}.unwrap_or_else(|| {})", default_literal(field))
            } else {
                moved(&expr, input, field)
            }
        } else if command.lifecycle != Lifecycle::Create && aggregate.state.has(&field.name) {
            let source = aggregate.state.field(&field.name).expect("checked by has");
            moved(&format!("state.{}", ident(&field.name)), source, field)
        } else {
            default_literal(field)
        };
        fields.push(format!("{}: {value}", ident(&field.name)));
    }
    if !uses_command {
        out.push("    let _ = command;");
    }
    let body = if fields.is_empty() { String::new() } else { format!(" {} ", fields.join(", ")) };
    out.push(format!("    Ok(vec![{}::{}({} {{{body}}})])", event_enum(aggregate), studly(&event.name), studly(&event.name)));
    out.push("}");
    out.blank();
    Ok(())
}

fn string_field() -> Field {
    Field {
        name: String::new(),
        json_type: "string".to_owned(),
        required: true,
        default: Value::Null,
        has_default: false,
        is_identity: true,
        nested: Vec::new(),
        element: None,
        format: None,
        schema: serde_json::Map::new(),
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
        out.push(format!("/// M3 `run_{bare}`: runs `{}` through the router, as the HTTP handler does. A policy or a process manager", command.name));
        out.push("/// names itself as the `causation`, which makes a replay of its reaction a no-op.");
        out.push("#[allow(dead_code, reason = \"only a policy or a process manager sends a typed command\")]");
        out.push(format!(
            "pub async fn run_{bare}(app: &AppState, command: {input}, correlation_id: &str, causation: Option<&str>) -> Result<Value, ApiError> {{"
        ));
        let message_type = format!("{}.{}.{}", command.domain, command.aggregate, command.name);
        out.push(format!(
            "    crate::otel::routed(\"commandRouter\", {}, correlation_id, execute_{bare}(app, command, correlation_id, causation)).await",
            rust_string(&message_type)
        ));
        out.push("}");
        out.blank();
        out.push(format!(
            "pub(crate) async fn execute_{bare}(app: &AppState, command: {input}, correlation_id: &str, causation: Option<&str>) -> Result<Value, ApiError> {{"
        ));
        let id_input = command.data.field(&aggregate.identity_field);
        if command.lifecycle == Lifecycle::Create {
            let id = match id_input {
                // A caller-assigned identity makes the create idempotent: a repeat hits the pristine check.
                Some(field) if is_optional_input(field) => format!(
                    "command.{}.clone().unwrap_or_else(|| crate::write::minted_id(causation))",
                    ident(&field.name)
                ),
                Some(field) if field.json_type == "string" => format!("command.{}.clone()", ident(&field.name)),
                Some(field) => format!("command.{}.to_string()", ident(&field.name)),
                None => "crate::write::minted_id(causation)".to_owned(),
            };
            out.push(format!("    let id = {id};"));
            if id_input.is_some() {
                out.push("    crate::write::assert_safe_id(&id)?;");
            }
            out.push("    let subject = subject(&id);");
            out.push(format!("    let events = {name}(&{state}::fold(&id, []), &command)?;"));
            if checked(command) {
                out.push(format!("    crate::write::create_checked(&app.store, &subject, {}, &events, correlation_id, causation).await?;", rust_string(&command.name)));
                out.push(format!("    Ok(serde_json::json!({{ {}: id }}))", rust_string(&id_key)));
                out.push("}");
                out.blank();
                post_handler(out, bare, &message_type);
                continue;
            }
            out.push("    crate::write::create(&app.store, &subject, &events, correlation_id, causation).await?;");
            out.push(format!("    Ok(serde_json::json!({{ {}: id }}))", rust_string(&id_key)));
        } else {
            let id = match id_input {
                Some(field) if is_optional_input(field) => format!("command.{}.clone().unwrap_or_default()", ident(&field.name)),
                Some(field) if field.json_type == "string" => format!("command.{}.clone()", ident(&field.name)),
                Some(field) => format!("command.{}.to_string()", ident(&field.name)),
                None => "String::new()".to_owned(),
            };
            out.push(format!("    let id = {id};"));
            let write = if checked(command) { "mutate_checked" } else { "mutate" };
            out.push(format!("    let decide = |events: &[{events}]| {name}(&{state}::fold(&id, events), &command);"));
            out.push(format!(
                "    crate::write::{write}(&app.store, &subject(&id), {}, correlation_id, causation, decide).await?;",
                rust_string(&command.name)
            ));
            out.push(format!("    Ok(serde_json::json!({{ {}: id }}))", rust_string(&id_key)));
        }
        out.push("}");
        out.blank();
        post_handler(out, bare, &message_type);
    }
}

fn subject_fn(out: &mut Lines, aggregate: &Aggregate) {
    out.push("pub fn subject(id: &str) -> String {");
    out.push(format!("    format!(\"{}/{{id}}\")", subject_root(aggregate)));
    out.push("}");
    out.blank();
}

/// The body is decoded inside `router.route`, so a refused field is a router error (only a body
/// that is not JSON is refused before it).
fn post_handler(out: &mut Lines, bare: &str, message_type: &str) {
    out.push(format!("pub async fn post_{bare}("));
    out.push("    State(app): State<AppState>,");
    out.push("    CorrelationId(correlation_id): CorrelationId,");
    out.push("    CommandBody(body): CommandBody,");
    out.push(") -> Result<Json<Value>, ApiError> {");
    out.push(format!("    let run = async {{ execute_{bare}(&app, crate::http::decode(body)?, &correlation_id, None).await }};"));
    out.push(format!("    crate::otel::routed(\"commandRouter\", {}, &correlation_id, run).await.map(Json)", rust_string(message_type)));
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
