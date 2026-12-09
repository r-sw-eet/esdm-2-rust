//! External systems (proposal 0010): `src/external.rs` with one typed function per outbound call,
//! a stub per unwired capability, the event handlers that call them, and the inbound routes.

use esdm_feel::{Binding, Emitter, FeelType, Names, Node, Type, Wanted};
use esdm_model::names::{camel, snake};
use esdm_model::{Event, EventHandler, Model};
use serde_json::{Map, Value, json};

use super::Lines;
use super::types::{ident, optional_fields, rust_string};

pub use crate::gates::wiring::{Wiring, load};

pub fn active(model: &Model, wiring: &Wiring) -> bool {
    !model.external_systems.is_empty() || !wiring.outbound.is_empty() || !wiring.inbound.is_empty()
}

fn calls(doc: &Value) -> Map<String, Value> {
    doc.get("calls").and_then(Value::as_object).cloned().unwrap_or_default()
}

fn routes(doc: &Value) -> Map<String, Value> {
    doc.get("routes").and_then(Value::as_object).cloned().unwrap_or_default()
}

fn text<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key).and_then(Value::as_str).unwrap_or_default()
}

fn method(call: &Value) -> String {
    let method = text(call, "method").to_uppercase();
    if method.is_empty() { "POST".to_owned() } else { method }
}

fn route_command<'a>(model: &'a Model, spec: &Value) -> Result<(&'a esdm_model::Aggregate, &'a esdm_model::Command), String> {
    let c = spec.get("command").cloned().unwrap_or(Value::Null);
    let aggregate = model.aggregate(text(&c, "boundedContext"), text(&c, "aggregate")).ok_or("checked by the gates")?;
    Ok((aggregate, aggregate.command(text(&c, "name")).ok_or("checked by the gates")?))
}

fn payload(spec: &Value) -> Result<Vec<(String, Node)>, String> {
    let open = Names::default().and("*", Type::Any);
    let mut node = esdm_feel::parse(text(spec, "payload")).map_err(|e| e.to_string())?;
    let errors = esdm_feel::check(&mut node, &open, Wanted::Value);
    match node {
        Node::Context(entries) if errors.is_empty() => Ok(entries),
        _ => Err(errors.join("; ")),
    }
}

/// The capability an external-call runs: the system's only call, else the one its rule names.
fn handler_call(wiring: &Wiring, system: &str, rule: &str) -> Option<String> {
    let calls = calls(wiring.outbound.get(system)?);
    if calls.len() == 1 {
        return calls.keys().next().cloned();
    }
    let named: Vec<&String> = calls.keys().filter(|c| rule.contains(c.as_str()) || rule.contains(&c.replace('-', " "))).collect();
    (named.len() == 1).then(|| named[0].clone())
}

fn call_fn(system: &str, capability: &str) -> String {
    format!("{}_{}", snake(system), snake(capability))
}

pub fn handler_fn(handler: &EventHandler) -> String {
    format!("on_{}", ident(&handler.name).trim_start_matches("r#"))
}

/// The function naming the subject a handled event belongs to, so handlers run subjects side by side.
pub fn handler_key_fn(handler: &EventHandler) -> String {
    format!("key_{}", ident(&handler.name).trim_start_matches("r#"))
}

/// The handlers this target runs: every handler with at least one external call.
pub fn handlers(model: &Model) -> Vec<&EventHandler> {
    model.event_handlers.iter().filter(|h| h.side_effects.iter().any(|s| s.kind == "external-call")).collect()
}

fn seconds(text: &str) -> f64 {
    let t = text.trim();
    let (digits, unit) = t.split_at(t.find(|c: char| !c.is_ascii_digit() && c != '.').unwrap_or(t.len()));
    let value: f64 = digits.parse().unwrap_or_default();
    match unit.trim() {
        "ms" => value / 1000.0,
        "m" => value * 60.0,
        _ => value,
    }
}

/// `src/external.rs`.
pub fn module(model: &Model, wiring: &Wiring) -> Result<String, String> {
    let emitter = Emitter::default();
    let mut out = Lines::default();
    let has_routes = wiring.inbound.values().any(|d| !routes(d).is_empty());
    out.push("#![allow(dead_code, reason = \"a call no handler names still belongs to the system's typed surface\")]");
    out.blank();
    if has_routes {
        out.push("use axum::Json;");
        out.push("use axum::Router;");
        out.push("use axum::extract::State;");
        out.push("use axum::http::{HeaderMap, StatusCode};");
        out.push("use axum::routing::post;");
    }
    out.push("use serde_json::{Value, json};");
    out.blank();
    out.push("use crate::AppState;");
    if has_routes {
        out.push("use crate::error::ApiError;");
        out.push("use crate::http::{CorrelationId, RawBody};");
    }
    out.push("use crate::external_runtime::{self as ext, Auth};");
    out.push("use crate::failure::Failure;");
    out.push("use crate::projection::payload;");
    if handlers(model).iter().any(|h| h.constraints.iter().any(|c| c.feel)) {
        out.push("use crate::reaction;");
    }
    out.push("use crate::store::Event;");
    let mut wired: Vec<(String, String)> = Vec::new();
    for (system, doc) in &wiring.outbound {
        let literal = text(doc, "base-url");
        let base = match literal.strip_prefix("${").and_then(|r| r.strip_suffix('}')) {
            Some(env) => format!("({}, \"\")", rust_string(env)),
            None => format!("({}, {})", rust_string(&format!("{}_BASE_URL", snake(system).to_uppercase())), rust_string(literal)),
        };
        let auth = doc.get("auth").cloned().unwrap_or(Value::Null);
        let auth = match text(&auth, "kind") {
            "bearer" => format!("Auth::Bearer {{ env: {} }}", rust_string(text(&auth, "env"))),
            "basic" => format!("Auth::Basic {{ env: {} }}", rust_string(text(&auth, "env"))),
            "header" => format!("Auth::Header {{ env: {}, header: {} }}", rust_string(text(&auth, "env")), rust_string(text(&auth, "header"))),
            _ => "Auth::None".to_owned(),
        };
        for (capability, call) in calls(doc) {
            let scope = |name: &str| -> Option<Binding> {
                matches!(name, "event" | "command").then(|| Binding::new(name, FeelType::Any, false))
            };
            let values = |part: &str| -> Result<Vec<String>, String> {
                let declared = call.get(part).and_then(Value::as_object).cloned().unwrap_or_default();
                let value = |(field, spec): (&String, &Value)| {
                    let at = |e: String| format!("{system}.{capability}.{field}: {e}");
                    let value = match spec.get("value") {
                        Some(constant) => format!("json!({constant})"),
                        None => match esdm_feel::read(text(spec, "from"), &Names::default().and("*", Type::Any), Wanted::Value) {
                            (Some(node), errors) if errors.is_empty() => emitter.value(&node, &scope).map_err(|e| at(e.to_string()))?,
                            (_, errors) => return Err(at(errors.join("; "))),
                        },
                    };
                    Ok(format!("({}, ext::cast({value}, {}))", rust_string(field), rust_string(spec.get("type").and_then(Value::as_str).unwrap_or("string"))))
                };
                declared.iter().map(value).collect()
            };
            let (params, body) = (values("params")?.join(", "), values("body")?.join(", "));
            let retry = call.get("retry").cloned().unwrap_or(Value::Null);
            let times = retry.get("times").and_then(Value::as_u64).unwrap_or(1);
            let backoff = seconds(retry.get("backoff").and_then(Value::as_str).unwrap_or("0"));
            let method = method(&call);
            let path = text(&call, "path");
            out.blank();
            out.push(format!("/// {system} {capability}: {method} {path}."));
            out.push(format!("pub async fn {}(event: &Value, command: &Value, key: Option<&str>) -> Result<u16, Failure> {{", call_fn(system, &capability)));
            for unused in ["event", "command"].into_iter().filter(|name| !format!("{params}{body}").contains(&format!("&{name}"))) {
                out.push(format!("    let _ = {unused};"));
            }
            out.push("    let call = ext::Call {");
            for (field, value) in [("system", system), ("capability", &capability), ("method", &method), ("path", &path.to_owned())] {
                out.push(format!("        {field}: {},", rust_string(value)));
            }
            out.push(format!("        base: {base},"));
            out.push(format!("        auth: {auth},"));
            out.push(format!("        times: {times},"));
            out.push(format!("        backoff: std::time::Duration::from_secs_f64({backoff:?}),"));
            out.push(format!("        log_response: {},", call.pointer("/response/log").and_then(Value::as_bool).unwrap_or(false)));
            out.push("    };");
            out.push(format!("    let body: serde_json::Map<String, Value> = [{body}].into_iter().map(|(k, v): (&str, Value)| (k.to_owned(), v)).collect();"));
            out.push(format!("    ext::send(&call, &[{params}], Value::Object(body), key).await"));
            out.push("}");
            wired.push((system.clone(), capability.clone()));
        }
    }
    for s in &model.external_systems {
        for capability in &s.capabilities {
            let routed = wiring.inbound.get(&s.name).is_some_and(|d| routes(d).values().any(|r| text(r, "capability") == capability));
            if routed || wired.iter().any(|(a, b)| *a == s.name && b == capability) {
                continue;
            }
            out.blank();
            out.push(format!("/// {} {capability}: no call is wired (0010 W1).", s.name));
            out.push(format!("pub async fn {}(event: &Value, command: &Value, key: Option<&str>) -> Result<u16, Failure> {{", call_fn(&s.name, capability)));
            out.push("    let _ = (event, command, key);");
            out.push(format!("    ext::not_wired({}, {}).await", rust_string(&s.name), rust_string(capability)));
            out.push("}");
            wired.push((s.name.clone(), capability.clone()));
        }
    }
    for handler in handlers(model) {
        let events: Vec<&Event> = handler.handles.iter().filter_map(|r| model.event(r)).collect();
        let types: Vec<String> = events.iter().map(|e| rust_string(&e.r#type)).collect();
        if types.is_empty() {
            continue;
        }
        out.blank();
        out.push(format!("pub fn {}(event: &Event) -> Option<String> {{", handler_key_fn(handler)));
        out.push(format!("    matches!(event.ty(), {}).then(|| event.subject().to_owned())", types.join(" | ")));
        out.push("}");
        out.blank();
        out.push(format!("/// Event handler `{}`: runs after the event is stored.", handler.name));
        out.push(format!("pub async fn {}(_app: AppState, event: Event) -> Result<(), Failure> {{", handler_fn(handler)));
        out.push(format!("    if !matches!(event.ty(), {}) {{", types.join(" | ")));
        out.push("        return Ok(());");
        out.push("    }");
        out.push("    let p = payload(&event);");
        super::policies::constraints(&mut out, &handler.name, &handler.constraints, &events)?;
        let id = format!("handler_{}_1", super::snake(&handler.name));
        for (index, effect) in handler.side_effects.iter().filter(|s| s.kind == "external-call").enumerate() {
            let system = effect.external_system.as_deref().unwrap_or_default();
            let rule = effect.rule.as_deref().unwrap_or_default();
            let capability = match handler_call(wiring, system, rule) {
                Some(c) => c,
                None => match model.external_systems.iter().find(|s| s.name == system).map(|s| s.capabilities.as_slice()) {
                    Some([only]) => only.clone(),
                    _ => return Err(format!("event handler {}: cannot tell which {system} capability its call runs", handler.name)),
                },
            };
            out.push(format!("    let key = crate::reaction::causation_id({}, event.id(), {index});", rust_string(&id)));
            out.push(format!(
                "    ext::run_effects({}, || {}(p, &Value::Null, Some(&key))).await?;",
                rust_string(&handler.name),
                call_fn(system, &capability)
            ));
        }
        out.push("    Ok(())");
        out.push("}");
    }
    if has_routes {
        let mut router = Vec::new();
        for (system, doc) in &wiring.inbound {
            for (name, spec) in routes(doc) {
                let (aggregate, command) = route_command(model, &spec)?;
                let module = format!("crate::{}::{}", ident(&aggregate.bounded_context), ident(&aggregate.name));
                let bare = ident(&command.name).trim_start_matches("r#").to_owned();
                let token = spec.get("token").cloned().unwrap_or(Value::Null);
                let kind = text(&token, "kind");
                let header = if kind == "bearer" { "Authorization".to_owned() } else { text(&token, "header").to_owned() };
                let status = spec.pointer("/answer/status").and_then(Value::as_u64).unwrap_or(200);
                let idempotent = spec.pointer("/answer/idempotent").and_then(Value::as_bool).unwrap_or(false);
                let path = text(&spec, "path");
                let f = format!("route_{}_{}", snake(system), snake(&name));
                let scope = |n: &str| -> Option<Binding> { Some(Binding::new(format!("body[{}]", rust_string(n)), FeelType::Any, false)) };
                let entries: Vec<String> = payload(&spec)?
                    .iter()
                    .map(|(k, n)| Ok(format!("({}, {})", rust_string(&camel(k)), emitter.value(n, &scope).map_err(|e| e.to_string())?)))
                    .collect::<Result<_, String>>()?;
                out.blank();
                out.push(format!("/// Inbound route `{name}` of {system}: the token, then exactly one `{}`.", command.name));
                out.push(format!("async fn {f}(State(app): State<AppState>, CorrelationId(correlation_id): CorrelationId, headers: HeaderMap, raw: RawBody) -> Result<(StatusCode, Json<Value>), ApiError> {{"));
                out.push(format!(
                    "    let given = headers.get({}).and_then(|v| v.to_str().ok());",
                    rust_string(&header)
                ));
                out.push(format!("    if !ext::signature_ok({}, {}, given, &raw.bytes) {{", rust_string(kind), rust_string(text(&token, "env"))));
                out.push("        return Err(ApiError::unauthorized());");
                out.push("    }");
                out.push("    let body = raw.parsed()?;");
                out.push(format!("    let status = StatusCode::from_u16({status}).unwrap_or(StatusCode::OK);"));
                if idempotent {
                    out.push(format!("    let fingerprint = ext::fingerprint({}, &raw.bytes);", rust_string(path)));
                    out.push("    if let Some(answer) = ext::seen(&app, &fingerprint).await? {");
                    out.push("        return Ok((status, Json(answer)));");
                    out.push("    }");
                }
                out.push(format!("    let data: serde_json::Map<String, Value> = [{}].into_iter().map(|(k, v)| (k.to_owned(), v)).collect();", entries.join(", ")));
                out.push(format!("    let data = crate::reaction::stated(Value::Object(data), {});", optional_fields(&command.data)));
                let causation = if idempotent { "Some(&ext::inbound_causation(&fingerprint))" } else { "None" };
                out.push(format!("    let answer = {module}::accept_{bare}(&app, data, &correlation_id, {causation}).await?;"));
                if idempotent {
                    out.push("    ext::remember(&app, &fingerprint, &answer).await?;");
                }
                out.push("    Ok((status, Json(answer)))");
                out.push("}");
                router.push(format!("        .route({}, post({f}))", rust_string(path)));
            }
        }
        out.blank();
        out.push("pub fn router() -> Router<AppState> {");
        out.push("    Router::new()");
        for r in router {
            out.push(r);
        }
        out.push("}");
    }
    Ok(if_used(out.finish()))
}

/// The module without the import of a macro that no constant of the wiring needs.
fn if_used(module: String) -> String {
    if module.contains("json!(") { module } else { module.replacen("use serde_json::{Value, json};", "use serde_json::Value;", 1) }
}

/// The catalog listing of section 4: direction and wired state per system.
pub fn catalog(model: &Model, wiring: &Wiring) -> Value {
    let systems: Vec<Value> = model
        .external_systems
        .iter()
        .map(|s| {
            let capabilities: Vec<Value> = s
                .capabilities
                .iter()
                .map(|c| {
                    let call = wiring.outbound.get(&s.name).and_then(|d| calls(d).get(c).cloned());
                    let route = wiring.inbound.get(&s.name).and_then(|d| routes(d).values().find(|r| text(r, "capability") == c).cloned());
                    match (call, route) {
                        (Some(call), _) => json!({ "name": c, "wired": "call", "method": method(&call), "path": text(&call, "path") }),
                        (None, Some(route)) => json!({ "name": c, "wired": "route", "method": "POST", "path": text(&route, "path") }),
                        _ => json!({ "name": c, "wired": "stub" }),
                    }
                })
                .collect();
            let inbound = wiring.inbound.get(&s.name).map(routes).unwrap_or_default();
            let routes: Vec<Value> = inbound.values().map(|r| json!({ "capability": text(r, "capability"), "path": text(r, "path"), "command": r.pointer("/command/name") })).collect();
            json!({ "name": s.name, "direction": s.direction, "category": s.category, "capabilities": capabilities, "routes": routes })
        })
        .collect();
    Value::Array(systems)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_handler_runs_the_only_call_or_the_one_its_rule_names() {
        let mut wiring = Wiring::default();
        wiring.outbound.insert("mail".into(), json!({ "calls": { "send-template": {}, "send-raw": {} } }));
        // A generator that took the first call would send the raw mail for a template rule.
        assert_eq!(handler_call(&wiring, "mail", "send template to the user").as_deref(), Some("send-template"));
        assert_eq!(handler_call(&wiring, "mail", "send the welcome mail"), None);
        wiring.outbound.insert("one".into(), json!({ "calls": { "send-template": {} } }));
        assert_eq!(handler_call(&wiring, "one", "anything").as_deref(), Some("send-template"));
    }

    #[test]
    fn backoff_reads_seconds_milliseconds_and_minutes() {
        assert_eq!(seconds("2s"), 2.0);
        assert_eq!(seconds("250ms"), 0.25);
        assert_eq!(seconds("1m"), 60.0);
    }
}
