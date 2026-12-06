use esdm_model::names::{camel, studly};
use esdm_model::{Aggregate, Command, Event, Field, Lifecycle, Model, Policy};
use serde_json::Value;

use super::Lines;
use super::feel;
use super::types::{ident, is_optional_input, json_value_default, key, rust_string, rust_type};
use super::write::subject_root;

/// A policy whose handled event and emitted command both exist.
pub struct Resolved<'a> {
    pub policy: &'a Policy,
    pub handle: &'a Aggregate,
    pub event: &'a Event,
    pub emit: &'a Aggregate,
    pub command: &'a Command,
}

pub fn resolved(model: &Model) -> Vec<Resolved<'_>> {
    model
        .policies
        .iter()
        .filter_map(|policy| {
            let handle = model.aggregate(&policy.handle_context, &policy.handle_aggregate)?;
            let emit = model.aggregate(&policy.emit_context, &policy.emit_aggregate)?;
            let event = handle.event(&policy.handle_event)?;
            let command = emit.command(&policy.emit_command)?;
            command.primary_event().and_then(|e| emit.event(e))?;
            Some(Resolved { policy, handle, event, emit, command })
        })
        .collect()
}

pub fn handler_fn(policy: &Policy) -> String {
    format!("on_{}", ident(&policy.name).trim_start_matches("r#"))
}

pub fn key_fn(policy: &Policy) -> String {
    format!("key_{}", ident(&policy.name).trim_start_matches("r#"))
}

/// The policy's subscription id (1001 section 4); its reactions name themselves by it.
pub fn group(policy: &Policy) -> String {
    format!("policy_{}_1", super::snake(&policy.name))
}

pub fn policies_module(model: &Model) -> Result<String, String> {
    let mut out = Lines::default();
    out.push("use serde_json::json;");
    out.blank();
    out.push("use crate::AppState;");
    out.push("use crate::projection::payload;");
    out.push("use crate::store::Event;");
    out.push("use crate::failure::Failure;");
    let policies = resolved(model);
    for resolved in &policies {
        policy(&mut out, resolved)?;
    }
    tests(&mut out, &policies)?;
    Ok(out.finish())
}

/// Every field of the emitted command with the Rust expression of its JSON value, read from `p`.
fn command_values<'a>(r: &Resolved<'a>) -> Result<Vec<(&'a Field, String)>, String> {
    // A declared mapping (0005) wins per field; the rest follows the family convention.
    let mapping = if r.policy.mapping.is_empty() {
        Default::default()
    } else {
        feel::mapping(&r.policy.mapping, &r.event.data).map_err(|e| format!("policy {}: {e}", r.policy.name))?
    };
    let target_id = camel(&r.policy.handle_aggregate) + "Id";
    let mut values = Vec::new();
    for field in &r.command.data.fields {
        let value = if let Some(expr) = mapping.get(&field.name) {
            expr.clone()
        } else if field.name == target_id {
            format!("p[{}]", rust_string(&key(&r.handle.identity_field)))
        } else if r.event.data.has(&field.name) {
            format!("p[{}]", rust_string(&key(&field.name)))
        } else {
            json_value_default(field).to_string()
        };
        values.push((field, value));
    }
    Ok(values)
}

/// What names a policy's lane (1002 section 9): the subject its command acts on, where it has one.
enum Lane<'a> {
    /// The create mints a fresh subject per event, so no two events share a target: the source subject.
    Source,
    /// The command carries no id, so its handler acts on the empty one.
    NoId,
    /// The command field holding the id and its value; `or_minted` when a create mints the id it lacks.
    Carried { field: &'a Field, value: &'a str, or_minted: bool },
}

/// The lane as the command's own handler finds its subject.
fn lane<'a>(r: &Resolved, values: &'a [(&'a Field, String)]) -> Lane<'a> {
    let create = r.command.lifecycle == Lifecycle::Create;
    match values.iter().find(|(field, _)| field.name == r.emit.identity_field) {
        Some((field, value)) => Lane::Carried { field, value, or_minted: create && is_optional_input(field) },
        None if create => Lane::Source,
        None => Lane::NoId,
    }
}

fn policy(out: &mut Lines, r: &Resolved) -> Result<(), String> {
    let module = format!("crate::{}::{}", ident(&r.emit.bounded_context), ident(&r.emit.name));
    let run = format!("{module}::run_{}", ident(&r.command.name).trim_start_matches("r#"));
    let values = command_values(r)?;
    let fields: Vec<String> = values.iter().map(|(field, value)| format!("{}: {value}", rust_string(&key(&field.name)))).collect();
    out.blank();
    out.push(format!("/// Policy `{}`: `{}` starts `{}`.", r.policy.name, r.event.name, r.command.name));
    out.push(format!("pub async fn {}(app: AppState, event: Event) -> Result<(), Failure> {{", handler_fn(r.policy)));
    out.push(format!("    if event.ty() != {} {{", rust_string(&r.event.r#type)));
    out.push("        return Ok(());");
    out.push("    }");
    out.push("    let p = payload(&event);");
    out.push(format!("    let data = json!({{ {} }});", fields.join(", ")));
    out.push("    let correlation_id = event.data()[\"nimbusMeta\"][\"correlationid\"].as_str().unwrap_or_default().to_owned();");
    out.push("    // Policy, source event and command index: a replay of this reaction names the same cause.");
    out.push(format!("    let causation = crate::reaction::causation_id({}, event.id(), 0);", rust_string(&group(r.policy))));
    out.push("    // An event of the handled type that does not decode is a failed attempt (1002 section 15).");
    out.push(format!("    let command = serde_json::from_value::<{module}::{}>(data).map_err(|e| Failure::fatal(format!(\"{{}} does not decode: {{e}}\", event.ty())))?;", studly(&r.command.name)));
    out.push(format!("    match {run}(&app, command, &correlation_id, Some(&causation)).await {{"));
    out.push("        Ok(_) => Ok(()),");
    out.push("        // A domain refusal is final; a lost race or an outage retries the event.");
    out.push("        Err(error) if error.is_refusal() => {");
    out.push(format!("            tracing::error!(policy = {}, command = %causation, ?error, \"policy command refused\");", rust_string(&r.policy.name)));
    out.push("            Ok(())");
    out.push("        }");
    out.push("        Err(error) => Err(error.into()),");
    out.push("    }");
    out.push("}");
    out.blank();
    let subject = format!("{module}::subject");
    let ty = rust_string(&r.event.r#type);
    let key = key_fn(r.policy);
    let (name, command) = (&r.policy.name, &r.command.name);
    match lane(r, &values) {
        Lane::Source => {
            out.push(format!("/// The lane of `{name}`: `{command}` mints a fresh subject per event, so no two events share a target;"));
            out.push("/// one source subject's events keep log order (1002 section 9).");
            out.push(format!("pub fn {key}(event: &Event) -> Option<String> {{"));
            out.push(format!("    (event.ty() == {ty}).then(|| event.subject().to_owned())"));
        }
        Lane::NoId => {
            out.push(format!("/// The lane of `{name}`: `{command}` carries no id, so every event acts on the same subject (1002 section 9)."));
            out.push(format!("pub fn {key}(event: &Event) -> Option<String> {{"));
            out.push(format!("    (event.ty() == {ty}).then(|| {subject}(\"\"))"));
        }
        Lane::Carried { field, value, or_minted } => {
            out.push(format!("/// The lane of `{name}`: the subject `{command}` acts on, whatever subject the event comes from (1002 section 9)."));
            out.push(format!("pub fn {key}(event: &Event) -> Option<String> {{"));
            out.push(format!("    if event.ty() != {ty} {{"));
            out.push("        return None;");
            out.push("    }");
            if value.contains("p[") {
                out.push("    let p = payload(event);");
            }
            // The id as the command's handler reads it: the string itself, any other type through its own text form.
            let id = if field.json_type == "string" {
                out.push(format!("    let id = json!({value});"));
                "id.as_str()"
            } else {
                out.push(format!("    let id = serde_json::from_value::<{}>(json!({value})).ok().map(|id| id.to_string());", rust_type(field)));
                "id.as_deref()"
            };
            if or_minted {
                out.push("    // Without an id the create mints one: a fresh subject, so the source subject names the lane.");
                out.push(format!("    Some({id}.map_or_else(|| event.subject().to_owned(), {subject}))"));
            } else {
                out.push(format!("    Some({subject}({id}.unwrap_or_default()))"));
            }
        }
    }
    out.push("}");
    Ok(())
}

/// A payload of the handled event: every field filled, strings with a word.
fn sample_payload(event: &Event) -> Value {
    let fields = event.data.fields.iter().map(|field| {
        let value = if field.json_type == "string" { Value::from("one") } else { json_value_default(field) };
        (key(&field.name), value)
    });
    Value::Object(fields.collect())
}

/// Per policy, what its lane must keep in order and what it may run side by side.
fn tests(out: &mut Lines, policies: &[Resolved]) -> Result<(), String> {
    if policies.is_empty() {
        return Ok(());
    }
    out.blank();
    out.push("#[cfg(test)]");
    out.push("mod tests {");
    out.push("    use super::*;");
    out.push("    use crate::projection::testing::finish_order;");
    out.push("    use crate::store::testing::{fresh_position, live_app, written};");
    out.push("    use crate::store::{test_event, test_event_from};");
    for r in policies {
        let name = ident(&r.policy.name).trim_start_matches("r#").to_owned();
        let key = key_fn(r.policy);
        let (a, b) = (rust_string(&format!("{}/a", subject_root(r.handle))), rust_string(&format!("{}/b", subject_root(r.handle))));
        let values = command_values(r)?;
        let (test, checks) = match lane(r, &values) {
            Lane::Source => (
                "runs_two_source_subjects_side_by_side_and_keeps_each_in_log_order",
                vec![
                    ("// No two events share a target, so the later source may finish first; one lane for all would hold it back.".to_owned(), &a, &b, "[\"2\", \"1\"]"),
                    ("// One source subject's events stay in log order.".to_owned(), &a, &a, "[\"1\", \"2\"]"),
                ],
            ),
            Lane::Carried { or_minted: true, .. } => ("keeps_one_source_subject_in_log_order", vec![(String::new(), &a, &a, "[\"1\", \"2\"]")]),
            Lane::NoId | Lane::Carried { .. } => (
                "keeps_log_order_on_one_target_fed_by_two_source_subjects",
                vec![("// Lanes named after the source subject would run the two side by side, and the later one would finish first.".to_owned(), &a, &b, "[\"1\", \"2\"]")],
            ),
        };
        out.blank();
        out.push("    #[tokio::test]");
        out.push(format!("    async fn {name}_{test}() {{"));
        out.push(format!("        let payload = json!({});", sample_payload(r.event)));
        out.push(format!("        let event = |position, subject: &str| test_event(position, subject, {}, payload.clone());", rust_string(&r.event.r#type)));
        for (why, first, second, order) in checks {
            if !why.is_empty() {
                out.push(format!("        {why}"));
            }
            out.push(format!("        assert_eq!(finish_order(vec![event(1, {first}), event(2, {second})], {key}).await, {order});"));
        }
        out.push("    }");
        let handler = handler_fn(r.policy);
        out.blank();
        out.push("    // Against the live store, only when its test variable names one.");
        out.push("    #[tokio::test]");
        out.push(format!("    async fn {name}_replayed_after_a_crash_writes_nothing_more() {{"));
        out.push("        let Some(app) = live_app().await else { return };");
        out.push("        let correlation = uuid::Uuid::new_v4().to_string();");
        out.push(format!(
            "        let event = test_event_from(fresh_position(), {a}, {}, json!({}), &correlation);",
            rust_string(&r.event.r#type),
            sample_payload(r.event)
        ));
        out.push("        // The crash window: the command is stored, the cursor is not, so the restart hands the event in again.");
        out.push(format!("        {handler}(app.clone(), event.clone()).await.expect(\"the first run\");"));
        out.push("        let once = written(&app, &correlation).await;");
        out.push(format!("        {handler}(app.clone(), event).await.expect(\"the replay\");"));
        out.push("        assert_eq!(written(&app, &correlation).await, once, \"the replay wrote again\");");
        out.push("    }");
    }
    out.push("}");
    Ok(())
}
