//! The wiring files of the external systems (0010), and what is wrong about them.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::path::{Path, PathBuf};

use esdm_feel::{Names, Node, Type, Wanted, parse, read};
use esdm_model::{CommandRef, EventHandler, ExternalSystem, Findings, Model, parse_mappings};
use serde_json::{Map, Value};

use super::{names_of, rules, unique};

/// The wiring files: system name to document, per side.
#[derive(Default, Debug, Clone)]
pub struct Wiring {
    pub outbound: BTreeMap<String, Value>,
    pub inbound: BTreeMap<String, Value>,
    pub findings: Findings,
}

/// `external-systems/` next to the model or one level up.
pub fn wiring_dir(model_dir: &Path) -> Option<PathBuf> {
    [model_dir.join("external-systems"), model_dir.join("../external-systems")].into_iter().find(|d| d.is_dir())
}

/// Reads `outbound/<system>.yaml` and `inbound/<system>.yaml`; every other YAML file is a finding.
pub fn load(dir: Option<&Path>) -> Result<Wiring, String> {
    let mut wiring = Wiring::default();
    if let Some(dir) = dir {
        walk(dir, "", &mut wiring)?;
    }
    Ok(wiring)
}

fn walk(dir: &Path, above: &str, wiring: &mut Wiring) -> Result<(), String> {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))?.flatten().map(|e| e.path()).collect();
    entries.sort();
    for path in entries {
        let file = path.file_name().map(|f| f.to_string_lossy().into_owned()).unwrap_or_default();
        let relative = if above.is_empty() { file.clone() } else { format!("{above}/{file}") };
        if path.is_dir() {
            walk(&path, &relative, wiring)?;
            continue;
        }
        let Some(stem) = file.strip_suffix(".yaml").or_else(|| file.strip_suffix(".yml")) else { continue };
        let side = match above {
            "outbound" => &mut wiring.outbound,
            "inbound" => &mut wiring.inbound,
            _ => {
                wiring.findings.errors.push(format!("0010 E5: wiring {relative} sits outside outbound/ or inbound/"));
                continue;
            }
        };
        if stem.contains('.') {
            wiring.findings.warnings.push(format!("0010 W6: wiring {relative}: not named <system>.yaml, the file is not read"));
            continue;
        }
        let source = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let document = parse_mappings(&source, &format!("external-systems/{relative}")).map_err(|e| e.to_string())?.into_iter().next().unwrap_or_default();
        let system = document.get("system").and_then(Value::as_str).unwrap_or(stem).to_owned();
        match side.entry(system) {
            Entry::Vacant(free) => drop(free.insert(Value::Object(document))),
            Entry::Occupied(taken) => wiring.findings.errors.push(format!("0010 E5: a second {above} file for {}", taken.key())),
        }
    }
    Ok(())
}

const VALUE_KEYS: [&str; 3] = ["type", "from", "value"];
const METHODS: [&str; 6] = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE"];

fn fits(value: &Value, ty: &str) -> bool {
    match ty {
        "string" => value.is_string(),
        "integer" => value.as_f64().is_some_and(|n| n.fract() == 0.0),
        "number" => value.is_number(),
        "boolean" => value.is_boolean(),
        "array" => value.is_array(),
        "object" => value.is_object(),
        _ => false,
    }
}

/// What stands between braces in a path.
fn holes(path: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut rest = path;
    while let Some((_, after)) = rest.split_once('{') {
        let Some(end) = after.find(['{', '}']) else { break };
        if after[end..].starts_with('}') {
            out.push(&after[..end]);
            rest = &after[end + 1..];
        } else {
            rest = &after[end..];
        }
    }
    unique(out)
}

/// `2s`, `500ms`, `1m` or a number of seconds.
fn is_backoff(text: &str) -> bool {
    let text = text.trim();
    let number = text.strip_suffix("ms").or_else(|| text.strip_suffix('s')).or_else(|| text.strip_suffix('m')).unwrap_or(text).trim_end();
    let digits = |t: &str| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit());
    number.split_once('.').map_or_else(|| digits(number), |(a, b)| digits(a) && digits(b))
}

fn is_env_name(text: &str) -> bool {
    text.starts_with(|c: char| c.is_ascii_uppercase()) && text.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
}

/// A key or a token that somebody put where its variable should be named.
fn looks_secret(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    let marked = ["sk", "pk", "rk", "xkey", "key", "tok"].iter().any(|p| lower.strip_prefix(p).is_some_and(|rest| rest.starts_with(['-', '_'])));
    let body = text.trim_end_matches('=');
    marked || text.len() - body.len() <= 2 && body.len() >= 32 && body.chars().all(|c| c.is_ascii_alphanumeric() || c == '+' || c == '/')
}

/// The value as a text, the word itself for a text.
fn plain(value: Option<&Value>) -> String {
    value.map_or_else(String::new, |v| v.as_str().map_or_else(|| v.to_string(), str::to_owned))
}

fn mapping(value: Option<&Value>) -> Map<String, Value> {
    value.and_then(Value::as_object).cloned().unwrap_or_default()
}

fn given<'a>(of: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    of.get(key).filter(|v| !v.is_null())
}

struct Judge<'a> {
    model: &'a Model,
    wiring: &'a Wiring,
    found: Findings,
}

impl<'a> Judge<'a> {
    fn fail(&mut self, code: &str, at: &str, message: impl std::fmt::Display) {
        self.found.errors.push(format!("0010 {code}: {at}: {message}"));
    }

    fn warn(&mut self, code: &str, at: &str, message: impl std::fmt::Display) {
        self.found.warnings.push(format!("0010 {code}: {at}: {message}"));
    }

    fn keys(&mut self, at: &str, of: &Map<String, Value>, known: &[&str]) {
        for key in of.keys().filter(|k| !known.contains(&k.as_str())) {
            self.fail("E10", at, format!("unknown key \"{key}\""));
        }
    }

    fn env(&mut self, at: &str, name: Option<&Value>) {
        let Some(name) = name else { return self.fail("E7", at, "env is missing") };
        let text = plain(Some(name));
        if text.len() > 40 || looks_secret(&text) || !is_env_name(&text) {
            let start: String = text.chars().take(6).collect();
            self.fail("E3", at, format!("env holds {start}..., which looks like a value, not an env var name"));
        }
    }

    fn catalog(&self, name: &str) -> Option<&'a ExternalSystem> {
        self.model.external_systems.iter().find(|s| s.name == name)
    }

    /// The system of a file, when the catalog has it.
    fn system(&mut self, side: &str, name: &str) -> Option<&'a ExternalSystem> {
        let at = format!("{side}/{name}.yaml");
        let Some(system) = self.catalog(name) else {
            self.fail("E1", &at, format!("\"{name}\" is not an external-system of the catalog"));
            return None;
        };
        if system.direction != side && system.direction != "bidirectional" {
            self.fail("E1", &at, format!("\"{name}\" is {}, so it has no {side} side", system.direction));
        }
        Some(system)
    }

    fn values(&mut self, at: &str, raw: &Map<String, Value>, names: &Names) {
        for (name, spec) in raw {
            let at = format!("{at}.{name}");
            let spec = mapping(Some(spec));
            self.keys(&at, &spec, &VALUE_KEYS);
            let ty = given(&spec, "type").map_or_else(|| "string".to_owned(), |t| plain(Some(t)));
            if !["string", "integer", "number", "boolean", "array", "object"].contains(&ty.as_str()) {
                self.fail("E7", &at, format!("the type \"{ty}\" is not known"));
            }
            match (spec.get("from"), spec.get("value")) {
                (None, Some(value)) if !value.is_null() && !fits(value, &ty) => self.fail("E8", &at, format!("the value {value} is not of the type \"{ty}\"")),
                (None, Some(_)) => {}
                (Some(from), None) => {
                    for error in read(&plain(Some(from)), names, Wanted::Value).1 {
                        self.fail("E8", &at, error);
                    }
                }
                _ => self.fail("E8", &at, "it needs either from or value"),
            }
        }
    }

    fn outbound(&mut self, name: &str, document: &Value, uses: &BTreeMap<(String, String), Vec<Names>>) {
        let at = format!("outbound/{name}.yaml");
        let Some(system) = self.system("outbound", name) else { return };
        let document = mapping(Some(document));
        self.keys(&at, &document, &["system", "description", "base-url", "auth", "calls"]);
        if let Some(auth) = given(&document, "auth").filter(|a| *a != "none") {
            let at = format!("{at} auth");
            let auth = mapping(Some(auth));
            self.keys(&at, &auth, &["kind", "env", "header"]);
            let kind = plain(given(&auth, "kind"));
            if !["bearer", "basic", "header"].contains(&kind.as_str()) {
                self.fail("E7", &at, format!("the kind \"{kind}\" is not bearer, basic or header"));
            }
            if kind == "header" && given(&auth, "header").is_none() {
                self.fail("E7", &at, "the kind header needs the name of the header");
            }
            self.env(&at, given(&auth, "env"));
        }
        let base = plain(given(&document, "base-url"));
        let from_env = base.strip_prefix("${").and_then(|b| b.strip_suffix('}')).is_some_and(is_env_name);
        if !base.starts_with("http://") && !base.starts_with("https://") && !from_env {
            self.fail("E7", &at, format!("the base-url \"{base}\" is neither an absolute URL nor ${{ENV_NAME}}"));
        }
        for (capability, call) in &mapping(document.get("calls")) {
            let at = format!("{at} {capability}");
            if !system.capabilities.contains(capability) {
                self.fail("E2", &at, format!("\"{capability}\" is no capability of \"{name}\""));
            }
            let names = match uses.get(&(name.to_owned(), capability.clone())) {
                Some(scopes) => Names::default().and("event", Type::Object(Some(Names::common(scopes)))),
                None => {
                    self.warn("W5", &at, "no event handler makes this call");
                    Names::default().and("event", Type::Any).and("command", Type::Any)
                }
            };
            self.call(&at, &mapping(Some(call)), &names);
        }
    }

    fn call(&mut self, at: &str, call: &Map<String, Value>, names: &Names) {
        self.keys(at, call, &["description", "method", "path", "params", "body", "retry", "response"]);
        let method = given(call, "method").map_or_else(|| "POST".to_owned(), |m| plain(Some(m)).to_uppercase());
        if !METHODS.contains(&method.as_str()) {
            self.fail("E7", at, format!("the method \"{method}\" is not known"));
        }
        let path = given(call, "path").map_or_else(|| "/".to_owned(), |p| plain(Some(p)));
        if !path.starts_with('/') {
            self.fail("E7", at, format!("the path \"{path}\" does not begin with a slash"));
        }
        let params = mapping(call.get("params"));
        self.values(&format!("{at} params"), &params, names);
        let holes = holes(&path);
        for hole in holes.iter().filter(|h| !params.contains_key(**h)) {
            self.fail("E8", at, format!("the path has the hole \"{{{hole}}}\" without an entry in params"));
        }
        for param in params.keys().filter(|p| !holes.contains(&p.as_str())) {
            self.fail("E8", at, format!("params has \"{param}\", the path has no such hole"));
        }
        let body = mapping(call.get("body"));
        self.values(&format!("{at} body"), &body, names);
        if !body.is_empty() && ["GET", "HEAD"].contains(&method.as_str()) {
            self.fail("E7", at, format!("{method} has no body"));
        }
        if given(call, "retry").is_none() {
            self.warn("W2", at, "no retry, one attempt only");
        }
        let retry = mapping(call.get("retry"));
        let at_retry = format!("{at} retry");
        self.keys(&at_retry, &retry, &["times", "backoff"]);
        if let Some(times) = given(&retry, "times").filter(|t| !t.as_f64().is_some_and(|n| n.fract() == 0.0 && n >= 1.0)) {
            self.fail("E7", &at_retry, format!("times is \"{}\", not a whole number from 1", plain(Some(times))));
        }
        if let Some(backoff) = given(&retry, "backoff").map(|b| plain(Some(b))).filter(|b| !is_backoff(b)) {
            self.fail("E7", &at_retry, format!("the backoff \"{backoff}\" is not like 500ms, 2s or 1m"));
        }
        let response = mapping(call.get("response"));
        self.keys(&format!("{at} response"), &response, &["log"]);
        if let Some(log) = given(&response, "log").filter(|l| !l.is_boolean()) {
            self.fail("E7", &format!("{at} response"), format!("log is \"{}\", not true or false", plain(Some(log))));
        }
    }

    fn inbound(&mut self, name: &str, document: &Value) {
        let Some(system) = self.system("inbound", name) else { return };
        let document = mapping(Some(document));
        self.keys(&format!("inbound/{name}.yaml"), &document, &["system", "description", "routes"]);
        for (route, raw) in &mapping(document.get("routes")) {
            self.route(system, &format!("inbound/{name}.yaml {route}"), &mapping(Some(raw)));
        }
    }

    fn route(&mut self, system: &ExternalSystem, at: &str, route: &Map<String, Value>) {
        let name = &system.name;
        self.keys(at, route, &["description", "capability", "path", "token", "payload", "command", "answer"]);
        let capability = plain(given(route, "capability"));
        if !system.capabilities.contains(&capability) {
            self.fail("E2", at, format!("\"{capability}\" is no capability of \"{name}\""));
        }
        let token = mapping(route.get("token"));
        self.keys(&format!("{at} token"), &token, &["kind", "env", "header"]);
        let kind = plain(given(&token, "kind"));
        if kind != "hmac" && kind != "bearer" {
            self.fail("E7", at, format!("the token kind \"{kind}\" is not hmac or bearer"));
        }
        self.env(&format!("{at} token"), given(&token, "env"));
        if kind == "hmac" && given(&token, "header").is_none() {
            self.fail("E7", at, "an hmac token needs the name of its header");
        }
        let path = plain(given(route, "path"));
        if !path.starts_with(&format!("/hooks/{name}/")) {
            self.fail("E7", at, format!("the path \"{path}\" does not sit under /hooks/{name}/"));
        }
        let answer = mapping(route.get("answer"));
        self.keys(&format!("{at} answer"), &answer, &["status", "idempotent"]);
        if let Some(status) = given(&answer, "status").filter(|s| !s.as_f64().is_some_and(|n| n.fract() == 0.0 && (200.0..=299.0).contains(&n))) {
            self.fail("E7", at, format!("the answer status \"{}\" is not from 200 to 299", plain(Some(status))));
        }
        let idempotent = given(&answer, "idempotent");
        if let Some(other) = idempotent.filter(|i| !i.is_boolean()) {
            self.fail("E7", at, format!("idempotent is \"{}\", not true or false", plain(Some(other))));
        }
        if idempotent != Some(&Value::Bool(true)) {
            self.warn("W3", at, "it answers idempotent: false, so a repeated call sends the command again");
        }
        self.command(at, route);
    }

    fn command(&mut self, at: &str, route: &Map<String, Value>) {
        let target = mapping(route.get("command"));
        self.keys(&format!("{at} command"), &target, &["boundedContext", "aggregate", "dynamicConsistencyBoundary", "name"]);
        let (context, name) = (plain(given(&target, "boundedContext")), plain(given(&target, "name")));
        if self.model.bounded_context(&context).is_some_and(|c| c.queries.iter().any(|q| q.name == name)) {
            return self.fail("E6", at, format!("\"{name}\" is a query, not a command"));
        }
        let aggregate = given(&target, "aggregate").map_or_else(|| context.clone(), |a| plain(Some(a)));
        let boundary = given(&target, "dynamicConsistencyBoundary").map(|b| plain(Some(b)));
        let Some(command) = self.model.command(&CommandRef { bounded_context: context, aggregate, command: name.clone(), boundary }) else {
            return self.fail("E4", at, format!("\"{name}\" is no command of the model"));
        };
        let entries = match parse(&plain(given(route, "payload"))) {
            Ok(Node::Context(entries)) => entries,
            Ok(_) => return self.fail("E4", at, "payload: not a FEEL context literal"),
            Err(e) => return self.fail("E4", at, format!("payload: {}", e.message)),
        };
        // The body of a foreign system has no schema, so every name of it is open.
        let (types, open) = (names_of(&command.data), Names::default().and("*", Type::Any));
        for (key, mut node) in entries.iter().cloned() {
            if !command.data.has(&key) {
                self.fail("E4", at, format!("the payload has \"{key}\", which \"{}\" does not declare", command.name));
            }
            if node.has_context() {
                self.fail("E4", at, format!("payload {key}: a context literal is no value inside an expression"));
                continue;
            }
            for error in esdm_feel::check(&mut node, &open, types.get(&key).map_or(Wanted::Value, Wanted::Field)) {
                self.fail("E4", at, format!("payload {key}: {error}"));
            }
        }
        for field in command.data.iter().filter(|f| f.required && !f.has_default && !entries.iter().any(|(key, _)| *key == f.name)) {
            self.fail("E4", at, format!("the payload misses \"{}\", which \"{}\" requires", field.name, command.name));
        }
    }

    /// The call of every external-call side effect of a handler, with the names of the events it handles.
    fn handler(&mut self, handler: &EventHandler, uses: &mut BTreeMap<(String, String), Vec<Names>>) {
        let at = format!("event handler \"{}\"", handler.name);
        let mut scopes = Vec::new();
        for r in &handler.handles {
            match self.model.event(r) {
                Some(event) => scopes.push(names_of(&event.data)),
                None => self.fail("E9", &at, format!("the event \"{}\" does not exist", r.event)),
            }
        }
        for effect in &handler.side_effects {
            let rule = effect.rule.as_deref().unwrap_or_default();
            if effect.kind != "external-call" {
                self.warn("W4", &at, format!("the side effect \"{rule}\" of type other is not compiled"));
                continue;
            }
            let system = effect.external_system.as_deref().unwrap_or_default();
            let Some(catalog) = self.catalog(system) else {
                self.fail("E9", &at, format!("\"{system}\" is not an external-system of the catalog"));
                continue;
            };
            match effect_call(self.wiring, catalog, rule) {
                Some(call) => uses.entry((system.to_owned(), call)).or_default().push(Names::common(&scopes)),
                None => self.fail("E9", &at, format!("its rule does not tell which call of \"{system}\" it makes")),
            }
        }
        self.found.extend(rules(&at, "constraint", &handler.constraints, &scopes).0);
    }
}

/// What an external-call side effect runs: the only call of the system, else the one its rule names.
pub fn effect_call(wiring: &Wiring, system: &ExternalSystem, rule: &str) -> Option<String> {
    let wired: Vec<String> = mapping(wiring.outbound.get(&system.name).and_then(|d| d.get("calls"))).keys().cloned().collect();
    let calls = if wired.is_empty() { system.capabilities.clone() } else { wired };
    if let [only] = &calls[..] {
        return Some(only.clone());
    }
    let named: Vec<&String> = calls.iter().filter(|c| rule.contains(*c) || rule.contains(&c.replace('-', " "))).collect();
    if let [only] = named[..] { Some(only.clone()) } else { None }
}

pub fn findings(model: &Model, wiring: &Wiring) -> Findings {
    let mut judge = Judge { model, wiring, found: wiring.findings.clone() };
    let mut uses = BTreeMap::new();
    model.event_handlers.iter().for_each(|handler| judge.handler(handler, &mut uses));
    wiring.outbound.iter().for_each(|(name, document)| judge.outbound(name, document, &uses));
    wiring.inbound.iter().for_each(|(name, document)| judge.inbound(name, document));
    for system in &model.external_systems {
        let calls = mapping(wiring.outbound.get(&system.name).and_then(|d| d.get("calls")));
        let routes = mapping(wiring.inbound.get(&system.name).and_then(|d| d.get("routes")));
        let is_wired = |c: &str| calls.contains_key(c) || routes.values().any(|r| r.get("capability").is_some_and(|given| given == c));
        for capability in system.capabilities.iter().filter(|c| !is_wired(c)) {
            judge.warn("W1", &format!("external system \"{}\"", system.name), format!("\"{capability}\" has no call and no route, so it is a stub"));
        }
    }
    judge.found
}
