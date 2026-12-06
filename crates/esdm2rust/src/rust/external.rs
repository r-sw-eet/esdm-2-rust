//! External systems (proposal 0010): `src/external.rs` with one typed function per outbound call,
//! a stub per unwired capability, the event handlers that call them, and the inbound routes.

use std::collections::BTreeMap;
use std::path::Path;

use esdm_feel::{Binding, Emitter, FeelType, Node};
use esdm_model::names::{camel, snake, studly};
use esdm_model::{EventHandler, Model};
use serde_json::{Map, Value, json};

use super::Lines;
use super::types::{ident, rust_string};

/// The wiring files: system name to document, per side.
#[derive(Default, Debug, Clone)]
pub struct Wiring {
    pub outbound: BTreeMap<String, Value>,
    pub inbound: BTreeMap<String, Value>,
}

/// `external-systems/` next to the model or one level up.
pub fn wiring_dir(model_dir: &Path) -> Option<std::path::PathBuf> {
    [model_dir.join("external-systems"), model_dir.parent()?.join("external-systems")].into_iter().find(|d| d.is_dir())
}

/// Reads `outbound/*.yaml` and `inbound/*.yaml` (E5).
pub fn load(dir: Option<&Path>) -> Result<Wiring, String> {
    let mut wiring = Wiring::default();
    let Some(dir) = dir else { return Ok(wiring) };
    let mut files: Vec<_> = Vec::new();
    for side in std::fs::read_dir(dir).map_err(|e| e.to_string())?.flatten() {
        let side_path = side.path();
        if !side_path.is_dir() {
            continue;
        }
        let name = side.file_name().to_string_lossy().into_owned();
        for file in std::fs::read_dir(&side_path).map_err(|e| e.to_string())?.flatten() {
            files.push((name.clone(), file.path()));
        }
    }
    files.sort();
    for (side, path) in files {
        let file = path.file_name().map(|f| f.to_string_lossy().into_owned()).unwrap_or_default();
        if !(file.ends_with(".yaml") || file.ends_with(".yml")) || file.matches('.').count() > 1 {
            continue;
        }
        let target = match side.as_str() {
            "outbound" => &mut wiring.outbound,
            "inbound" => &mut wiring.inbound,
            other => return Err(format!("wiring {other}/{file} (E5): sits outside outbound/ or inbound/")),
        };
        let source = std::fs::read_to_string(&path).map_err(|e| e.to_string())?;
        let doc = esdm_model::yaml::parse_documents(&source)?.into_iter().next().unwrap_or(Value::Null);
        let stem = file.split('.').next().unwrap_or_default().to_owned();
        let system = doc.get("system").and_then(Value::as_str).map_or(stem, str::to_owned);
        if target.insert(system.clone(), doc).is_some() {
            return Err(format!("wiring {side}/{file} (E5): a second {side} file for {system}"));
        }
    }
    Ok(wiring)
}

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

fn looks_secret(name: &str) -> bool {
    name.contains('=') || name.len() > 40 || !name.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// E1 to E6 of section 6.
pub fn validate(model: &Model, wiring: &Wiring) -> Result<(), String> {
    let system = |name: &str| model.external_systems.iter().find(|s| s.name == name);
    for (name, doc) in &wiring.outbound {
        let Some(s) = system(name).filter(|s| s.allows_outbound()) else {
            return Err(format!("wiring outbound/{name} (E1): no outbound catalog system {name}"));
        };
        for capability in calls(doc).keys() {
            if !s.capabilities.contains(capability) {
                return Err(format!("wiring outbound/{name} (E2): {capability} is no capability of {name}"));
            }
        }
        let env = doc.pointer("/auth/env").and_then(Value::as_str).unwrap_or_default();
        if !env.is_empty() && looks_secret(env) {
            return Err(format!("wiring outbound/{name} (E3): auth.env must name a variable, not hold a value"));
        }
    }
    for (name, doc) in &wiring.inbound {
        let Some(s) = system(name).filter(|s| s.allows_inbound()) else {
            return Err(format!("wiring inbound/{name} (E1): no inbound catalog system {name}"));
        };
        for (route, spec) in routes(doc) {
            if !s.capabilities.iter().any(|c| c == text(&spec, "capability")) {
                return Err(format!("wiring inbound/{name} route {route} (E2): no capability {}", text(&spec, "capability")));
            }
            let env = spec.pointer("/token/env").and_then(Value::as_str).unwrap_or_default();
            if env.is_empty() || looks_secret(env) {
                return Err(format!("wiring inbound/{name} route {route} (E3): token.env must name a variable"));
            }
            route_command(model, &spec).map_err(|e| format!("wiring inbound/{name} route {route} {e}"))?;
            payload(&spec).map_err(|e| format!("wiring inbound/{name} route {route} (E4): {e}"))?;
        }
    }
    Ok(())
}

fn route_command<'a>(model: &'a Model, spec: &Value) -> Result<(&'a esdm_model::Aggregate, &'a esdm_model::Command), String> {
    let c = spec.get("command").cloned().unwrap_or(Value::Null);
    let aggregate = model.aggregate(text(&c, "boundedContext"), text(&c, "aggregate")).ok_or("(E4): no such aggregate")?;
    let command = aggregate.command(text(&c, "name")).ok_or_else(|| format!("(E6): {} is no command", text(&c, "name")))?;
    let Ok(entries) = payload(spec) else { return Ok((aggregate, command)) };
    for (field, _) in &entries {
        if !command.data.has(field) {
            return Err(format!("(E4): {field} is no field of {}", command.name));
        }
    }
    for field in command.data.fields.iter().filter(|f| f.required) {
        if !entries.iter().any(|(k, _)| *k == field.name) {
            return Err(format!("(E4): the payload misses {}", field.name));
        }
    }
    Ok((aggregate, command))
}

fn payload(spec: &Value) -> Result<Vec<(String, Node)>, String> {
    match esdm_feel::parse(text(spec, "payload")).map_err(|e| e.to_string())? {
        Node::Context(entries) => Ok(entries),
        _ => Err("the payload is a FEEL context { field: expression }".to_owned()),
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

/// The warnings of section 6 the generator prints.
pub fn warnings(model: &Model, wiring: &Wiring) -> Vec<String> {
    let mut out = Vec::new();
    for s in &model.external_systems {
        for capability in &s.capabilities {
            let called = wiring.outbound.get(&s.name).is_some_and(|d| calls(d).contains_key(capability));
            let routed = wiring.inbound.get(&s.name).is_some_and(|d| routes(d).values().any(|r| text(r, "capability") == capability));
            if !called && !routed {
                out.push(format!("{}: {capability} has no call and no route, so it is a stub (0010 W1)", s.name));
            }
        }
    }
    for (name, doc) in &wiring.outbound {
        for (capability, call) in calls(doc) {
            if call.get("retry").is_none() {
                out.push(format!("{name}: {capability} has no retry, one attempt only (0010 W2)"));
            }
        }
    }
    out
}

/// `src/external.rs`.
pub fn module(model: &Model, wiring: &Wiring) -> Result<String, String> {
    validate(model, wiring)?;
    let emitter = Emitter::default();
    let mut out = Lines::default();
    let has_routes = wiring.inbound.values().any(|d| !routes(d).is_empty());
    out.push("#![allow(dead_code, reason = \"a call no handler names still belongs to the system's typed surface\")]");
    out.blank();
    if has_routes {
        out.push("use axum::Json;");
        out.push("use axum::Router;");
        out.push("use axum::body::Bytes;");
        out.push("use axum::extract::State;");
        out.push("use axum::http::{HeaderMap, StatusCode};");
        out.push("use axum::routing::post;");
    }
    out.push("use serde_json::{Value, json};");
    out.blank();
    out.push("use crate::AppState;");
    if has_routes {
        out.push("use crate::error::ApiError;");
    }
    out.push("use crate::external_runtime::{self as ext, Auth};");
    out.push("use crate::failure::Failure;");
    out.push("use crate::projection::payload;");
    out.push("use crate::store::Event;");
    let mut wired: Vec<(String, String)> = Vec::new();
    for (system, doc) in &wiring.outbound {
        let literal = text(doc, "base-url");
        let base = match literal.strip_prefix("${").and_then(|r| r.strip_suffix('}')) {
            Some(env) => format!("ext::base({}, \"\")", rust_string(env)),
            None => format!("ext::base({}, {})", rust_string(&format!("{}_BASE_URL", snake(system).to_uppercase())), rust_string(literal)),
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
            let mut fields = Vec::new();
            for (field, spec) in call.get("body").and_then(Value::as_object).cloned().unwrap_or_default() {
                let ty = text(&spec, "type");
                let value = if let Some(constant) = spec.get("value") {
                    format!("json!({constant})")
                } else {
                    let node = esdm_feel::parse(text(&spec, "from")).map_err(|e| format!("{system}.{capability}.{field}: {e}"))?;
                    emitter.value(&node, &scope).map_err(|e| format!("{system}.{capability}.{field}: {e}"))?
                };
                fields.push(format!("({}, ext::cast({value}, {}))", rust_string(&field), rust_string(ty)));
            }
            let retry = call.get("retry").cloned().unwrap_or(Value::Null);
            let times = retry.get("times").and_then(Value::as_u64).unwrap_or(1);
            let backoff = seconds(retry.get("backoff").and_then(Value::as_str).unwrap_or("0"));
            let method = text(&call, "method").to_uppercase();
            let method = if method.is_empty() { "POST".to_owned() } else { method };
            let path = text(&call, "path");
            out.blank();
            out.push(format!("/// {system} {capability}: {method} {path}."));
            out.push(format!("pub async fn {}(event: &Value, command: &Value, key: Option<&str>) -> Result<u16, Failure> {{", call_fn(system, &capability)));
            out.push(format!("    let body: serde_json::Map<String, Value> = [{}].into_iter().map(|(k, v)| (k.to_owned(), v)).collect();", fields.join(", ")));
            out.push(format!("    let url = format!(\"{{}}{{}}\", {base}.trim_end_matches('/'), ext::fill({}, event, command));", rust_string(path)));
            out.push(format!(
                "    ext::send({}, {}, {}, url, Value::Object(body), &{auth}, {times}, std::time::Duration::from_secs_f64({backoff:?}), key).await",
                rust_string(system),
                rust_string(&capability),
                rust_string(&method)
            ));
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
        let types: Vec<String> = handler.handles.iter().filter_map(|r| model.event(r)).map(|e| rust_string(&e.r#type)).collect();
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
        out.push("    let data = payload(&event).clone();");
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
                "    ext::run_effects({}, || {}(&data, &Value::Null, Some(&key))).await?;",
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
                out.push(format!("async fn {f}(State(app): State<AppState>, headers: HeaderMap, raw: Bytes) -> Result<(StatusCode, Json<Value>), ApiError> {{"));
                out.push(format!(
                    "    let given = headers.get({}).and_then(|v| v.to_str().ok());",
                    rust_string(&header)
                ));
                out.push(format!("    if !ext::signature_ok({}, {}, given, &raw) {{", rust_string(kind), rust_string(text(&token, "env"))));
                out.push("        return Ok((StatusCode::UNAUTHORIZED, Json(ext::unauthorized())));");
                out.push("    }");
                // An empty body is `{}`, as in the reference; any other body that is not a JSON object is refused before the router.
                out.push("    let raw_body: &[u8] = if raw.is_empty() { b\"{}\" } else { &raw };");
                out.push("    let body: Value = serde_json::from_slice(raw_body).ok().filter(Value::is_object).ok_or_else(|| ApiError::invalid_body(\"the body must be a JSON object\"))?;");
                out.push("    let correlation_id = headers.get(\"x-correlation-id\").and_then(|v| v.to_str().ok()).map_or_else(|| uuid::Uuid::new_v4().to_string(), str::to_owned);");
                out.push(format!("    let status = StatusCode::from_u16({status}).unwrap_or(StatusCode::OK);"));
                if idempotent {
                    out.push(format!("    let fingerprint = ext::fingerprint({}, &raw);", rust_string(path)));
                    out.push("    if let Some(answer) = ext::seen(&app, &fingerprint).await? {");
                    out.push("        return Ok((status, Json(answer)));");
                    out.push("    }");
                }
                out.push(format!("    let data: serde_json::Map<String, Value> = [{}].into_iter().map(|(k, v)| (k.to_owned(), v)).collect();", entries.join(", ")));
                // The mapped data is decoded inside `router.route`, so a refused field is a router error.
                out.push(format!(
                    "    let run = async {{ {module}::execute_{bare}(&app, crate::http::decode::<{module}::{}>(Value::Object(data))?, &correlation_id, None).await }};",
                    studly(&command.name)
                ));
                let message_type = format!("{}.{}.{}", command.domain, command.aggregate, command.name);
                out.push(format!("    let answer = crate::otel::routed(\"commandRouter\", {}, &correlation_id, run).await?;", rust_string(&message_type)));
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
    Ok(out.finish())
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
                        (Some(call), _) => json!({ "name": c, "wired": "call", "method": text(&call, "method"), "path": text(&call, "path") }),
                        (None, Some(route)) => json!({ "name": c, "wired": "route", "method": "POST", "path": text(&route, "path") }),
                        _ => json!({ "name": c, "wired": "stub" }),
                    }
                })
                .collect();
            json!({ "name": s.name, "direction": s.direction, "category": s.category, "capabilities": capabilities })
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
    fn an_env_name_that_looks_like_a_value_is_refused() {
        assert!(!looks_secret("PSP_WEBHOOK_SECRET"));
        assert!(looks_secret("sk_live_abc"));
        assert!(looks_secret("A=B"));
        assert!(looks_secret(&"A".repeat(41)));
    }

    #[test]
    fn backoff_reads_seconds_milliseconds_and_minutes() {
        assert_eq!(seconds("2s"), 2.0);
        assert_eq!(seconds("250ms"), 0.25);
        assert_eq!(seconds("1m"), 60.0);
    }
}
