mod boundary;
mod catalog;
pub mod external;
mod process;
mod feel;
mod modules;
mod policies;
mod query;
mod read;
#[cfg(test)]
mod runtime_tests;
mod types;
mod write;

use esdm_model::{BoundedContext, Model};
use serde_json::{Map, Value};

use crate::adapter::Adapter;
use crate::project::GeneratedProject;
use types::{ident, rust_string};

const CARGO_TOML: &str = include_str!("../../runtime/Cargo.toml.txt");
const CARGO_LOCK: &str = include_str!("../../runtime/Cargo.lock.txt");
const DOCKERFILE: &str = include_str!("../../runtime/Dockerfile");
const DOCKERIGNORE: &str = include_str!("../../runtime/.dockerignore");
const RUNTIME: &[(&str, &str)] = &[
    ("src/app.rs", include_str!("../../runtime/app.rs")),
    ("src/cursor.rs", include_str!("../../runtime/cursor.rs")),
    ("src/dev.rs", include_str!("../../runtime/dev.rs")),
    ("src/error.rs", include_str!("../../runtime/error.rs")),
    ("src/failure.rs", include_str!("../../runtime/failure.rs")),
    ("src/health.rs", include_str!("../../runtime/health.rs")),
    ("src/http.rs", include_str!("../../runtime/http.rs")),
    ("src/ops.rs", include_str!("../../runtime/ops.rs")),
    ("src/process.rs", include_str!("../../runtime/process.rs")),
    ("src/process_core.rs", include_str!("../../runtime/process_core.rs")),
    ("src/projection.rs", include_str!("../../runtime/projection.rs")),
    ("src/reaction.rs", include_str!("../../runtime/reaction.rs")),
    ("src/rows.rs", include_str!("../../runtime/rows.rs")),
    ("src/registry.rs", include_str!("../../runtime/registry.rs")),
    ("src/subscription.rs", include_str!("../../runtime/subscription.rs")),
];
/// The modules every app carries, beside its contexts and the optional ones of `Features`.
const ALWAYS: &[&str] = &[
    "app", "cursor", "dev", "error", "failure", "health", "http", "ops", "otel", "process", "process_core", "projection", "reaction", "registry", "rows", "store",
    "subscription", "write",
];
const WRITE: &str = include_str!("../../runtime/write.rs");
const WRITE_CHECKED: &str = include_str!("../../runtime/write_checked.rs");
const STORE_DOMAIN: &str = include_str!("../../runtime/store_domain.rs");
const EXTERNAL: &str = include_str!("../../runtime/external.rs");
const LISTING: &str = include_str!("../../runtime/listing.rs");
const SEARCH: &str = include_str!("../../runtime/search.rs");
const TEXT: &str = include_str!("../../runtime/text.rs");
const OTEL: &str = include_str!("../../runtime/otel.rs");

/// Source text built line by line.
#[derive(Default)]
pub struct Lines(Vec<String>);

impl Lines {
    pub fn push(&mut self, line: impl Into<String>) {
        self.0.push(line.into());
    }

    pub fn blank(&mut self) {
        if self.0.last().is_some_and(|l| !l.is_empty()) {
            self.0.push(String::new());
        }
    }

    pub fn finish(mut self) -> String {
        while self.0.last().is_some_and(String::is_empty) {
            self.0.pop();
        }
        self.0.join("\n") + "\n"
    }
}

/// The event store an app is built on. Everything outside the store, its feed and the
/// consistency-boundary check is emitted the same for both.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Backend {
    EventSourcingDb,
    Postgres,
}

impl Backend {
    fn store(self) -> &'static str {
        match self {
            Self::EventSourcingDb => include_str!("../../runtime/store.rs"),
            Self::Postgres => include_str!("../../runtime/store_postgres.rs"),
        }
    }

    fn dcb(self) -> &'static str {
        match self {
            Self::EventSourcingDb => include_str!("../../runtime/dcb.rs"),
            Self::Postgres => include_str!("../../runtime/dcb_postgres.rs"),
        }
    }

    /// The store's own spans and metrics, appended to `otel.rs`.
    fn otel(self) -> &'static str {
        match self {
            Self::EventSourcingDb => include_str!("../../runtime/otel_esdb.rs"),
            Self::Postgres => include_str!("../../runtime/otel_postgres.rs"),
        }
    }

    fn compose(self) -> &'static str {
        match self {
            Self::EventSourcingDb => include_str!("../../runtime/compose.yaml"),
            Self::Postgres => include_str!("../../runtime/compose_postgres.yaml"),
        }
    }

    /// The api's last store variable in the compose file; wiring variables follow it.
    fn compose_anchor(self) -> &'static str {
        match self {
            Self::EventSourcingDb => "      ESDB_API_TOKEN: dev-insecure-token-do-not-use-in-production\n",
            Self::Postgres => "      DATABASE_URL: \"postgres://app:app@eventstore:5432/app\"\n",
        }
    }

    /// The crate only the other store needs.
    fn foreign_crate(self) -> &'static str {
        match self {
            Self::EventSourcingDb => "sqlx",
            Self::Postgres => "eventsourcingdb",
        }
    }
}

pub struct RustAdapter(pub Backend);

impl Adapter for RustAdapter {
    fn name(&self) -> &'static str {
        match self.0 {
            Backend::EventSourcingDb => "rust-eventsourcingdb",
            Backend::Postgres => "rust-postgres",
        }
    }

    fn description(&self) -> &'static str {
        match self.0 {
            Backend::EventSourcingDb => {
                "Rust app: axum HTTP, EventSourcingDB event store (official eventsourcingdb crate), MongoDB read models"
            }
            Backend::Postgres => "Rust app: axum HTTP, PostgreSQL event store (eventstore table via sqlx), MongoDB read models",
        }
    }

    fn slug(&self) -> &'static str {
        match self.0 {
            Backend::EventSourcingDb => "rust",
            Backend::Postgres => "rust-postgres",
        }
    }

    fn generate(&self, model: &Model, options: &Map<String, Value>) -> Result<GeneratedProject, String> {
        let app_name = options.get("appName").and_then(Value::as_str).unwrap_or(&model.domain).to_owned();
        let source = options
            .get("source")
            .and_then(Value::as_str)
            .map_or_else(|| format!("https://esdm-extensions.io/{}", model.domain), str::to_owned);
        let mut project = GeneratedProject::default();
        let wiring = external::load(options.get("wiringDir").and_then(Value::as_str).map(std::path::Path::new))?;
        let backend = self.0;
        let mut features = Features::of(model, backend);
        features.external = external::active(model, &wiring);
        features.routes = wiring.inbound.values().any(|d| d.get("routes").and_then(Value::as_object).is_some_and(|r| !r.is_empty()));
        project.add("Cargo.toml", features.cargo_toml());
        project.add("Cargo.lock", CARGO_LOCK);
        project.add("Dockerfile", DOCKERFILE);
        project.add(".dockerignore", DOCKERIGNORE);
        project.add("compose.yaml", compose(&app_name, backend, &wiring));
        project.add(".env.example", env_example(backend));
        project.add("README.md", readme(&app_name, model, backend));
        project.add("catalog.json", with_external(catalog::catalog(model), model, &wiring, features.external));
        project.add("bpmn.xml", options.get("bpmnSource").and_then(Value::as_str).unwrap_or_default());
        for (path, contents) in RUNTIME {
            project.add(*path, *contents);
        }
        project.add("src/store.rs", format!("{}\n{STORE_DOMAIN}", backend.store()));
        project.add("src/otel.rs", OTEL.replacen("#[cfg(test)]\nmod tests {", &format!("{}\n#[cfg(test)]\nmod tests {{", backend.otel()), 1));
        // The checked writes go before the tests, which close the file.
        let write = if features.boundaries { WRITE.replacen("\n#[cfg(test)]\n", &format!("{WRITE_CHECKED}\n#[cfg(test)]\n"), 1) } else { WRITE.to_owned() };
        project.add("src/write.rs", write);
        project.add("src/feel_runtime.rs", feel::RUNTIME);
        for context in &model.bounded_contexts {
            let dir = format!("src/{}", module_name(&context.name));
            for aggregate in &context.aggregates {
                project.add(format!("{dir}/{}.rs", module_name(&aggregate.name)), write::aggregate_module(model, aggregate)?);
            }
            if has_read_side(context) {
                project.add(format!("{dir}/{}.rs", read_module_name(context)), read::read_module(context)?);
            }
            project.add(format!("{dir}/mod.rs"), context_module(context));
        }
        // M14 is in every app (1001 section 5.2), whether or not a query lists pages.
        project.add("src/query_runtime.rs", LISTING);
        project.add("src/text_runtime.rs", TEXT);
        if features.search {
            project.add("src/search_runtime.rs", SEARCH);
        }
        for name in boundary::skipped(model) {
            eprintln!("  warning boundary {name}: its strings are prose, so no write is checked (0007 section 7)");
        }
        if features.boundaries {
            project.add("src/dcb.rs", backend.dcb());
            project.add("src/boundaries.rs", boundary::module(model)?);
        }
        for name in process::skipped(model) {
            eprintln!("  warning process manager {name}: its rules are prose, so it is not compiled (0006 section 9)");
        }
        if features.external {
            for warning in external::warnings(model, &wiring) {
                eprintln!("  warning {warning}");
            }
            project.add("src/external_runtime.rs", EXTERNAL);
            project.add("src/external.rs", external::module(model, &wiring)?);
        }
        if features.processes {
            project.add("src/processes.rs", process::module(model)?);
        }
        let policies = policies::resolved(model);
        if !policies.is_empty() {
            project.add("src/policies.rs", policies::policies_module(model)?);
        }
        project.add("src/main.rs", main_rs(model, &app_name, &source, !policies.is_empty(), &features)?);
        project.add("modules.json", modules::modules_json(model, &features, &app_name, self.name()));
        Ok(project)
    }
}

/// Which optional runtime modules an app carries.
pub struct Features {
    pub backend: Backend,
    pub search: bool,
    pub boundaries: bool,
    pub processes: bool,
    pub external: bool,
    pub routes: bool,
}

impl Features {
    /// The app's manifest without the crates only an unused feature needs.
    pub fn cargo_toml(&self) -> String {
        let unused = |line: &str| {
            let name = line.split(' ').next().unwrap_or_default();
            match name {
                "hex" | "hmac" | "sha2" => !self.external,
                // The EventSourcingDB store reads the token answer itself (its client already links reqwest).
                "reqwest" => !self.external && self.backend != Backend::EventSourcingDb,
                // Only the EventSourcingDB store tells an HTTP protocol violation from a broken connection.
                "hyper" => self.backend != Backend::EventSourcingDb,
                other => other == self.backend.foreign_crate(),
            }
        };
        CARGO_TOML.lines().filter(|l| !unused(l)).map(|l| format!("{l}\n")).collect()
    }

    fn of(model: &Model, backend: Backend) -> Self {
        let search = model.bounded_contexts.iter().any(read::needs_search);
        let boundaries = !boundary::active(model).is_empty();
        let processes = !process::active(model).is_empty();
        Self { backend, search, boundaries, processes, external: false, routes: false }
    }

    fn modules(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        out.extend(["query_runtime", "text_runtime"]);
        if self.search {
            out.push("search_runtime");
        }
        if self.boundaries {
            out.extend(["boundaries", "dcb"]);
        }
        if self.processes {
            out.push("processes");
        }
        if self.external {
            out.extend(["external", "external_runtime"]);
        }
        out
    }
}

/// A file-safe module name; raw identifiers cannot name a file, so keywords get a trailing `_`.
fn module_name(name: &str) -> String {
    let id = ident(name);
    match id.strip_prefix("r#") {
        Some(bare) => format!("{bare}_"),
        None => id,
    }
}

fn has_read_side(context: &BoundedContext) -> bool {
    !context.read_models.is_empty()
}

/// `read`, unless an aggregate already took that name.
fn read_module_name(context: &BoundedContext) -> &'static str {
    if context.aggregates.iter().any(|a| module_name(&a.name) == "read") { "read_side" } else { "read" }
}

fn context_module(context: &BoundedContext) -> String {
    let mut out = Lines::default();
    let mut modules: Vec<String> = context.aggregates.iter().map(|a| module_name(&a.name)).collect();
    if has_read_side(context) {
        modules.push(read_module_name(context).to_owned());
    }
    modules.sort();
    modules.dedup();
    for module in &modules {
        out.push(format!("pub mod {module};"));
    }
    out.blank();
    out.push("use axum::Router;");
    let commands: Vec<_> = context.aggregates.iter().flat_map(|a| write::runnable_commands(a).into_iter().map(move |c| (a, c.0))).collect();
    let queries = read::resolvable_queries(context);
    let mut routing = Vec::new();
    if !commands.is_empty() {
        routing.push("post");
    }
    if !queries.is_empty() {
        routing.push("get");
    }
    if !routing.is_empty() {
        out.push(format!("use axum::routing::{{{}}};", routing.join(", ")));
    }
    out.blank();
    out.push("use crate::AppState;");
    out.blank();
    out.push("pub fn router() -> Router<AppState> {");
    out.push("    Router::new()");
    for (aggregate, command) in commands {
        out.push(format!(
            "        .route({}, post({}::post_{}))",
            rust_string(&format!("/{}/{}", context.name, command.name)),
            module_name(&aggregate.name),
            ident(&command.name).trim_start_matches("r#")
        ));
    }
    for (query, _) in queries {
        out.push(format!(
            "        .route({}, get({}::{}))",
            rust_string(&format!("/{}/{}", context.name, query.name)),
            read_module_name(context),
            read::query_fn(query)
        ));
    }
    out.push("}");
    out.finish()
}

/// The catalog plus the systems of 0010 section 4, when the model has any.
fn with_external(catalog: String, model: &Model, wiring: &external::Wiring, active: bool) -> String {
    if !active {
        return catalog;
    }
    let mut value: Value = serde_json::from_str(&catalog).unwrap_or_default();
    value["externalSystems"] = external::catalog(model, wiring);
    serde_json::to_string_pretty(&value).unwrap_or(catalog) + "\n"
}

/// The stack file; an app with wiring passes each variable its wiring names through to `api`.
fn compose(app_name: &str, backend: Backend, wiring: &external::Wiring) -> String {
    let mut names = std::collections::BTreeSet::new();
    for doc in wiring.outbound.values() {
        let base = doc.get("base-url").and_then(Value::as_str).unwrap_or_default();
        match base.strip_prefix("${").and_then(|r| r.strip_suffix('}')) {
            Some(env) => names.insert(env.to_owned()),
            None => names.insert(format!("{}_BASE_URL", esdm_model::names::snake(doc.get("system").and_then(Value::as_str).unwrap_or_default()).to_uppercase())),
        };
        if let Some(env) = doc.pointer("/auth/env").and_then(Value::as_str) {
            names.insert(env.to_owned());
        }
    }
    for doc in wiring.inbound.values() {
        for route in doc.get("routes").and_then(Value::as_object).into_iter().flat_map(|r| r.values()) {
            if let Some(env) = route.pointer("/token/env").and_then(Value::as_str) {
                names.insert(env.to_owned());
            }
        }
    }
    let lines: String = names.iter().map(|n| format!("      {n}: \"${{{n}:-}}\"\n")).collect();
    let anchor = backend.compose_anchor();
    // The api answers inbound routes and the worker makes the outbound calls, so both get the wiring.
    let image = esdm_model::names::snake(app_name).replace('_', "-");
    backend.compose().replace(anchor, &format!("{anchor}{lines}")).replace("{APP}", &image)
}

/// The 1001 section 4 name part of a model name.
pub fn snake(name: &str) -> String {
    name.replace('-', "_")
}

/// One subscription the app runs: its 1001 id, the id its cursor had before, where it starts,
/// its kind and model item, and the call that runs it.
pub struct Declared {
    pub id: String,
    pub legacy: String,
    pub start: &'static str,
    pub kind: &'static str,
    pub item: String,
    run: String,
}

/// Every subscription the model implies, in the order the worker starts them.
pub fn subscriptions(model: &Model, features: &Features) -> Vec<Declared> {
    let mut out = Vec::new();
    for context in &model.bounded_contexts {
        for read_model in &context.read_models {
            let id = format!("{}_1", snake(&read_model.name));
            let run = format!(
                "projection::run(app.clone(), {}, {module}::{read}::{}, {module}::{read}::{})",
                rust_string(&id),
                read::projector_fn(read_model),
                read::row_key_fn(read_model),
                module = module_name(&context.name),
                read = read_module_name(context),
            );
            out.push(Declared { legacy: format!("{}.{}", context.name, read_model.name), id, start: "Beginning", kind: "projection", item: read_model.name.clone(), run });
        }
    }
    for resolved in policies::resolved(model) {
        let id = policies::group(resolved.policy);
        let run = format!("projection::run(app.clone(), {}, policies::{}, policies::{})", rust_string(&id), policies::handler_fn(resolved.policy), policies::key_fn(resolved.policy));
        out.push(Declared { legacy: format!("policy.{}", resolved.policy.name), id, start: "End", kind: "policy", item: resolved.policy.name.clone(), run });
    }
    if features.external {
        for handler in external::handlers(model) {
            let id = format!("handler_{}_1", snake(&handler.name));
            let run = format!("projection::run(app.clone(), {}, external::{}, external::{})", rust_string(&id), external::handler_fn(handler), external::handler_key_fn(handler));
            out.push(Declared { legacy: format!("handler.{}", handler.name), id, start: "End", kind: "handler", item: handler.name.clone(), run });
        }
    }
    for pm in process::active(model) {
        let run = format!("process::run(app.clone(), processes::{})", process::type_name(pm));
        out.push(Declared { id: format!("pm_{}_1", snake(&pm.name)), legacy: format!("process.{}", pm.name), start: "End", kind: "process", item: pm.name.clone(), run });
    }
    out
}

fn main_rs(model: &Model, app_name: &str, source: &str, has_policies: bool, features: &Features) -> Result<String, String> {
    let mut out = Lines::default();
    let mut modules: Vec<String> = ALWAYS.iter().map(|m| (*m).to_owned()).collect();
    modules.extend(features.modules().into_iter().map(str::to_owned));
    if has_policies {
        modules.push("policies".to_owned());
    }
    modules.extend(model.bounded_contexts.iter().map(|c| module_name(&c.name)));
    modules.sort();
    modules.dedup();
    for module in &modules {
        out.push(format!("mod {module};"));
    }
    out.push("mod feel_runtime;");
    let head = match features.backend {
        Backend::EventSourcingDb => MAIN_HEAD,
        Backend::Postgres => MAIN_HEAD_POSTGRES,
    };
    out.push(head.trim_end().replace("{SOURCE}", &rust_string(source)));
    out.push(format!("const APP_NAME: &str = {};", rust_string(app_name)));
    out.blank();
    let declared = subscriptions(model, features);
    out.push("/// Every subscription of the app (1001 section 4): its id, the id its cursor had before, where it starts.");
    out.push("const SUBSCRIPTIONS: &[(&str, &str, Start)] = &[");
    for d in &declared {
        out.push(format!("    ({}, {}, Start::{}),", rust_string(&d.id), rust_string(&d.legacy), d.start));
    }
    out.push("];");
    let processes: Vec<String> = process::active(model).iter().map(|pm| rust_string(&pm.name)).collect();
    out.push("/// The process managers, by model name.");
    out.push(format!("const PROCESSES: &[&str] = &[{}];", processes.join(", ")));
    out.blank();
    out.push("/// D7: whether a stored payload fits the schema of its type; a type no aggregate here emits passes.");
    out.push("pub fn conforms(ty: &str, payload: &serde_json::Value) -> Result<(), String> {");
    out.push("    let wire = serde_json::json!({ \"type\": ty, \"payload\": payload });");
    out.push("    let decoded = match ty {");
    for context in &model.bounded_contexts {
        for aggregate in context.aggregates.iter().filter(|a| !a.events.is_empty()) {
            let types: Vec<String> = aggregate.events.iter().map(|e| rust_string(&e.r#type)).collect();
            out.push(format!(
                "        {} => serde_json::from_value::<{}::{}::{}>(wire).map(|_| ()),",
                types.join(" | "),
                module_name(&context.name),
                module_name(&aggregate.name),
                write::event_enum(aggregate)
            ));
        }
    }
    out.push("        _ => Ok(()),");
    out.push("    };");
    out.push("    decoded.map_err(|e| format!(\"{ty} does not fit its schema: {e}\"))");
    out.push("}");
    out.push("/// The read store's indexes; both roles create them before they start.");
    let mut index_lines = Vec::new();
    for context in &model.bounded_contexts {
        for read_model in context.read_models.iter().filter(|r| query::is_search(r)) {
            index_lines.push(format!(
                "    search_runtime::ensure_indexes(&app.db, {}, &{}::{}::{}).await.map_err(failure::Failure::from)?;",
                rust_string(&read::collection(read_model)),
                module_name(&context.name),
                read_module_name(context),
                read::spec_name(read_model)
            ));
            // The vocabulary equals the rows' words before any projection writes.
            index_lines.push(format!(
                "    search_runtime::reconcile_words(&app.db, {}, &{}::{}::{}).await.map_err(failure::Failure::from)?;",
                rust_string(&read::collection(read_model)),
                module_name(&context.name),
                read_module_name(context),
                read::spec_name(read_model)
            ));
        }
    }
    for context in &model.bounded_contexts {
        for read_model in &context.read_models {
            let fields = read::indexed_fields(context, read_model)?;
            if !fields.is_empty() {
                let fields: Vec<String> = fields.iter().map(|f| rust_string(f)).collect();
                index_lines.push(format!(
                    "    query_runtime::ensure_indexes(&app.db, {}, &[{}]).await.map_err(failure::Failure::from)?;",
                    rust_string(&read::collection(read_model)),
                    fields.join(", ")
                ));
            }
        }
    }
    let param = if index_lines.is_empty() { "_" } else { "app" };
    out.push(format!("async fn indexes({param}: &AppState) -> Result<(), failure::Failure> {{"));
    for line in index_lines {
        out.push(line);
    }
    out.push("    Ok(())");
    out.push("}");
    out.push(MAIN_BODY.trim_end());
    out.push("    // Both roles fix the cursors before they start, so a subscription that starts at the end");
    out.push("    // misses no event the api takes before the worker is up.");
    out.push("    for (id, legacy, start) in SUBSCRIPTIONS {");
    out.push("        cursor::ensure(&app, id, legacy, *start).await?;");
    out.push("    }");
    out.push("    if role.runs_worker() {");
    for pm in process::active(model) {
        out.push(format!("        process::prepare(&app, {}).await?;", rust_string(&pm.name)));
    }
    out.push("        let tasks = vec![");
    for d in &declared {
        out.push(format!("            tokio::spawn({}),", d.run));
    }
    out.push("        ];");
    out.push("        tokio::spawn(app::supervise(app.clone(), tasks));");
    out.push("    }");
    out.push("    if !role.serves_http() {");
    out.push("        shutdown().await;");
    out.push("        return Ok(());");
    out.push("    }");
    out.blank();
    out.push("    let router = Router::new()");
    for context in &model.bounded_contexts {
        out.push(format!("        .merge({}::router())", module_name(&context.name)));
    }
    if features.routes {
        out.push("        .merge(external::router())");
    }
    out.push(MAIN_TAIL.trim_end());
    conforms_test(&mut out, model);
    Ok(out.finish())
}

/// The model's first event with a field, its type and a payload that breaks that field's type.
fn broken_payload(model: &Model) -> Option<(String, Value)> {
    let event = model.bounded_contexts.iter().flat_map(|c| &c.aggregates).flat_map(|a| &a.events).find(|e| !e.data.fields.is_empty())?;
    let field = &event.data.fields[0];
    let wrong = if field.json_type == "string" { Value::from(12345) } else { Value::from("x") };
    Some((event.r#type.clone(), serde_json::json!({ field.name.clone(): wrong })))
}

fn conforms_test(out: &mut Lines, model: &Model) {
    let Some((ty, payload)) = broken_payload(model) else { return };
    out.blank();
    out.push("#[cfg(test)]");
    out.push("mod tests {");
    out.push("    #[test]");
    out.push("    fn a_stored_payload_that_breaks_its_schema_is_refused_not_coerced() {");
    out.push(format!("        let broken: serde_json::Value = serde_json::from_str({}).unwrap();", rust_string(&payload.to_string())));
    out.push(format!("        assert!(super::conforms({}, &broken).is_err());", rust_string(&ty)));
    out.push(format!("        assert!(super::conforms({}, &serde_json::json!(\"x\")).is_err());", rust_string(&ty)));
    out.push("        assert!(super::conforms(\"io.example.foreign\", &broken).is_ok(), \"a foreign type is not this app's to judge\");");
    out.push("    }");
    out.push("}");
}

const MAIN_HEAD: &str = r#"
use std::env;
use std::process::ExitCode;

use axum::Router;
use mongodb::Database;
use tower_http::cors::CorsLayer;

use crate::app::Role;
use crate::cursor::Start;
use crate::store::Store;

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub db: Database,
    pub subscriptions: registry::Registry,
}

fn var(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

/// The event store and the read store; nothing is called yet, `app::probe_stores` does that.
async fn stores() -> Result<AppState, String> {
    let url = var("ESDB_URL", "http://localhost:3000").parse().map_err(|e| format!("event store: {e}"))?;
    let store = Store::at(url, var("ESDB_API_TOKEN", "dev-insecure-token-do-not-use-in-production"), var("EVENT_SOURCE", {SOURCE}));
    let db = read_store().await.map_err(|e| format!("read store: {e}"))?;
    Ok(AppState { store, subscriptions: registry(&db), db })
}
"#;

const MAIN_HEAD_POSTGRES: &str = r#"
use std::env;
use std::process::ExitCode;

use axum::Router;
use mongodb::Database;
use tower_http::cors::CorsLayer;

use crate::app::Role;
use crate::cursor::Start;
use crate::store::Store;

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub db: Database,
    pub subscriptions: registry::Registry,
}

fn var(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

/// The event store (connected, its schema in place) and the read store.
async fn stores() -> Result<AppState, String> {
    let store = Store::connect(&var("DATABASE_URL", "postgres://app:app@localhost:5432/app"), var("EVENT_SOURCE", {SOURCE})).await.map_err(|e| format!("event store: {e}"))?;
    let db = read_store().await.map_err(|e| format!("read store: {e}"))?;
    Ok(AppState { store, subscriptions: registry(&db), db })
}
"#;

const MAIN_BODY: &str = r#"
/// Read-store connections per process, set explicitly rather than left to the driver's default.
const MONGO_POOL: u32 = 100;

async fn read_store() -> Result<Database, String> {
    let mut options = mongodb::options::ClientOptions::parse(var("MONGO_URL", "mongodb://localhost:27017")).await.map_err(|e| e.to_string())?;
    options.max_pool_size = Some(MONGO_POOL);
    let client = mongodb::Client::with_options(options).map_err(|e| e.to_string())?;
    Ok(client.database(&var("MONGO_DB", "app")))
}

fn registry(db: &Database) -> registry::Registry {
    let ids = SUBSCRIPTIONS.iter().map(|(id, _, _)| (*id).to_owned()).collect();
    registry::Registry::mongo(db.clone(), ids, PROCESSES.iter().map(|p| (*p).to_owned()).collect())
}

/// HTTP worker threads follow APP_CPUS (the container's cpus limit) when it is set.
fn main() -> ExitCode {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime.enable_all();
    if let Some(cpus) = env::var("APP_CPUS").ok().and_then(|c| c.parse::<usize>().ok()).filter(|c| *c > 0) {
        runtime.worker_threads(cpus);
    }
    match runtime.build() {
        Ok(runtime) => runtime.block_on(logged()),
        Err(error) => {
            eprintln!("cannot start the runtime: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Logs to stderr under RUST_LOG; with OTEL_EXPORTER_OTLP_ENDPOINT set, spans and metrics are exported too.
async fn logged() -> ExitCode {
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;
    let telemetry = otel::Telemetry::from_env(APP_NAME);
    let log = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()));
    tracing_subscriber::registry().with(log).with(telemetry.as_ref().map(otel::Telemetry::layer)).init();
    let code = start().await;
    if let Some(telemetry) = telemetry {
        let _ = tokio::task::spawn_blocking(move || telemetry.shutdown()).await;
    }
    code
}

/// M16 `main`: `ops <command>` (or the binary called as `ops`) is the repair CLI; otherwise the
/// process runs the role `APP_ROLE` names, after every store answered with the app's settings.
async fn start() -> ExitCode {
    let args: Vec<String> = env::args().collect();
    if args.get(1).map(String::as_str) == Some("health") {
        return ExitCode::from(app::health_probe(&var("HTTP_PORT", "8080")));
    }
    let called_as_ops = args.first().and_then(|a| std::path::Path::new(a).file_name()).is_some_and(|n| n == "ops");
    let ops_args = match args.get(1).map(String::as_str) {
        _ if called_as_ops => Some(&args[1..]),
        Some("ops") => Some(&args[2..]),
        _ => None,
    };
    if let Some(ops_args) = ops_args {
        return ExitCode::from(ops::main(ops_args, || async { read_store().await.map(|db| registry(&db)) }).await);
    }
    let role = match Role::from_env() {
        Ok(role) => role,
        Err(error) => {
            tracing::error!("{error}");
            return ExitCode::from(app::EXIT_USAGE);
        }
    };
    if role.runs_worker() {
        app::clear_heartbeat(&app::heartbeat_file());
    }
    let probed = match stores().await {
        Ok(app) => match app::probe_stores(&app, &var("MONGO_URL", "mongodb://localhost:27017")).await {
            // An index the store refuses (a stale one of the same name) is a setting to fix; anything else is waited out.
            Ok(()) => app::until_up("read store indexes", || indexes(&app)).await.map(|()| app),
            Err(error) => Err(error),
        },
        Err(error) => Err(error),
    };
    let app = match probed {
        Ok(app) => app,
        Err(error) => {
            tracing::error!("configuration error: {error}");
            return ExitCode::from(app::EXIT_MISCONFIGURED);
        }
    };
    match run(app, role).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "the app stopped");
            ExitCode::FAILURE
        }
    }
}

async fn run(app: AppState, role: Role) -> Result<(), Box<dyn std::error::Error>> {
"#;

const MAIN_TAIL: &str = r#"        .merge(health::router())
        .merge(dev::router())
        // A handler that panics answers the family's 500 body, like any error no route answers.
        .layer(tower_http::catch_panic::CatchPanicLayer::custom(error::panicked))
        .layer(axum::middleware::from_fn(otel::http))
        .layer(CorsLayer::very_permissive())
        .with_state(app);

    let address = format!("0.0.0.0:{}", var("HTTP_PORT", "8080"));
    let listener = tokio::net::TcpListener::bind(&address).await?;
    tracing::info!(%address, ?role, "listening");
    axum::serve(listener, router).with_graceful_shutdown(shutdown()).await?;
    Ok(())
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}
"#;

fn env_example(backend: Backend) -> &'static str {
    match backend {
        Backend::EventSourcingDb => "APP_ROLE=all
HTTP_PORT=8080

MONGO_DB=app
MONGO_URL=mongodb://readstore:27017

ESDB_URL=http://eventstore:3000
ESDB_API_TOKEN=dev-insecure-token-do-not-use-in-production
",
        Backend::Postgres => "APP_ROLE=all
HTTP_PORT=8080

MONGO_DB=app
MONGO_URL=mongodb://readstore:27017

DATABASE_URL=postgres://app:app@eventstore:5432/app
",
    }
}

fn readme(app_name: &str, model: &Model, backend: Backend) -> String {
    let mut out = Lines::default();
    out.push(format!("# {app_name}"));
    out.blank();
    out.push(format!(
        "Generated by esdm-2-rust from the `{}` ESDM model. Do not edit by hand: change the model and regenerate.",
        model.domain
    ));
    out.blank();
    out.push("```sh");
    out.push(match backend {
        Backend::EventSourcingDb => "docker compose up --build      # api on :8080, EventSourcingDB UI on :3000",
        Backend::Postgres => "docker compose up --build      # api on :8080, PostgreSQL (the eventstore table) on :5432",
    });
    out.push("cargo test                     # the model's given/when/then scenarios");
    out.push("```");
    out.blank();
    out.push("| Context | Commands (POST) | Queries (GET) |");
    out.push("|---------|-----------------|---------------|");
    for context in &model.bounded_contexts {
        let commands: Vec<_> = context.aggregates.iter().flat_map(|a| &a.commands).map(|c| format!("`{}`", c.name)).collect();
        let queries: Vec<_> = context.queries.iter().map(|q| format!("`{}`", q.name)).collect();
        out.push(format!("| `/{}` | {} | {} |", context.name, commands.join(", "), queries.join(", ")));
    }
    out.blank();
    out.push("`/_dev/catalog`, `/_dev/bpmn` and `/_dev/events` serve the 0004 domain-console contract. Never expose them in production.");
    out.blank();
    out.push("The `api` service serves HTTP, the `worker` service runs every subscription and process manager (`APP_ROLE=api|worker|all`, one image). A store setting no retry gets past ends the boot with exit code 78.");
    out.blank();
    out.push("`GET /health` reports the stores and `subscriptions: OK | DEGRADED | HALTED`; `GET /health/subscriptions` lists every projection, policy, process manager and handler with its state. A subscription retries an outage or a lost race until it passes and counts any other failure; the third at one event halts it there, with its cursor before the event. A process manager sends the commands of one instance in order; an instance whose reaction or command fails three times halts alone and shows under `haltedProcesses`. Halts and counts are stored, so a restart keeps them. After a fix, `docker compose exec worker ops retry <subscription>` (or `ops skip`, `ops retry-instance`, `ops skip-instance`) lifts the halt and the worker resumes within seconds; `ops status` prints the same report as JSON.");
    out.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn generate(app: &str, backend: Backend) -> GeneratedProject {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples").join(app).join("model");
        let model = esdm_model::load_model(&dir).expect("the example model loads");
        RustAdapter(backend).generate(&model, &Map::new()).expect("the example generates")
    }

    fn file<'a>(project: &'a GeneratedProject, path: &str) -> &'a str {
        project.files().get(path).unwrap_or_else(|| panic!("no {path}"))
    }

    /// The index of each needle in `text`, failing on a missing one.
    fn positions(text: &str, needles: &[&str]) -> Vec<usize> {
        needles.iter().map(|n| text.find(n).unwrap_or_else(|| panic!("missing {n}"))).collect()
    }

    #[test]
    fn both_targets_are_listed_and_the_esdb_output_path_stays() {
        let adapters = crate::adapter::registry();
        let listed: Vec<(&str, &str)> = adapters.iter().map(|a| (a.name(), a.slug())).collect();
        // Renaming the ESDB slug would move every existing generated/rust app.
        assert_eq!(listed, [("rust-eventsourcingdb", "rust"), ("rust-postgres", "rust-postgres")]);
    }

    #[test]
    fn neither_target_links_the_other_store_crate() {
        for app in ["todo", "users"] {
            for (backend, foreign) in [(Backend::EventSourcingDb, "sqlx"), (Backend::Postgres, "eventsourcingdb")] {
                let project = generate(app, backend);
                // A shared emitter that hard-codes one store's imports breaks the other target's build.
                assert!(!file(&project, "Cargo.toml").lines().any(|l| l.starts_with(foreign)), "{app} {backend:?} depends on {foreign}");
                for (path, text) in project.files().iter().filter(|(p, _)| p.ends_with(".rs")) {
                    assert!(!text.contains(&format!("{foreign}::")), "{app} {backend:?}: {path} uses {foreign}");
                }
            }
        }
    }

    #[test]
    fn a_postgres_append_checks_and_writes_under_one_lock_in_one_transaction() {
        let store = file(&generate("todo", Backend::Postgres), "src/store.rs").to_owned();
        let append = &store[store.find("pub async fn append").unwrap()..store.find("pub async fn observe").unwrap()];
        // A boundary check before `begin` or after `commit` lets a concurrent write slip in between.
        let guarded = &append[append.find("} else {").unwrap()..];
        let order = positions(guarded, &["pool.begin()", "pg_advisory_xact_lock", "Precondition::Guarded", "guard.judge", "self.insert(&mut *tx", "tx.commit()"]);
        assert!(order.windows(2).all(|w| w[0] < w[1]), "out of order: {order:?}");
        // Without the per-subject unique playhead two concurrent appends on one subject both succeed.
        assert!(store.contains("UNIQUE (subject, playhead)"));
        assert!(append.contains("Some(PRECONDITION_FAILED) || error.is_unique_violation()"));
        assert!(append.contains("OnPlayhead(on, expected) if playhead(&mut tx, on).await? != *expected"));
        // jsonb keeps 250.0 as written, where EventSourcingDB answers 250 (C4 orders, manufacturing).
        assert!(append.contains("\"payload\": whole_numbers(payload)"));
    }

    #[test]
    fn an_unguarded_postgres_append_is_one_statement_with_the_lock_taken_in_the_server() {
        let store = file(&generate("todo", Backend::Postgres), "src/store.rs").to_owned();
        let schema = &store[..store.find("const APPEND:").unwrap()];
        let function = &schema[schema.find("CREATE OR REPLACE FUNCTION eventstore_append").unwrap()..];
        // A client-driven transaction holds the lock over every round trip; one statement holds it in the server only.
        let order = positions(function, &["pg_advisory_xact_lock(p_lock)", "p_heads[i]", "WITH ORDINALITY", "pg_notify('eventstore', p_origin)"]);
        assert!(order.windows(2).all(|w| w[0] < w[1]), "out of order: {order:?}");
        // plpgsql, not one CTE: a CTE reads with a snapshot taken before the lock was granted.
        assert!(function.contains("LANGUAGE plpgsql VOLATILE") && !function.contains("WITH appended"));
        let append = &store[store.find("pub async fn append").unwrap()..store.find("pub async fn observe").unwrap()];
        let plain = &append[..append.find("} else {").unwrap()];
        assert!(plain.contains("self.appends.enqueue(item)") && !plain.contains("begin()"));
        // The group commit runs each queued append in its own subtransaction under the one lock.
        let batch = &schema[schema.find("CREATE OR REPLACE FUNCTION eventstore_append_batch").unwrap()..];
        let order = positions(batch, &["pg_advisory_xact_lock(lock_key)", "PERFORM eventstore_append(", "EXCEPTION WHEN OTHERS"]);
        assert!(order.windows(2).all(|w| w[0] < w[1]), "out of order: {order:?}");
    }

    #[test]
    fn a_postgres_boundary_travels_into_the_append_instead_of_reading_a_position() {
        let (esdb, pg) = (generate("users", Backend::EventSourcingDb), generate("users", Backend::Postgres));
        // One emitter: a copied per-target boundary module drifts from the other one.
        assert_eq!(file(&esdb, "src/boundaries.rs"), file(&pg, "src/boundaries.rs"));
        assert!(file(&pg, "src/boundaries.rs").contains("dcb::guard(store, selector, judge)"));
        let dcb = file(&pg, "src/dcb.rs");
        assert!(dcb.contains("Precondition::Guarded(Box::new(Instance"));
        // A Postgres check that judged here, outside the append's transaction, would race.
        let instance = &dcb[dcb.find("pub async fn guard").unwrap()..dcb.find("impl Guard for Instance").unwrap()];
        assert!(!instance.contains("judge("), "the check must run in the store's append, not here");
        // Key values go in as bind parameters, never spliced into the SQL text.
        assert!(!dcb.contains("async fn position") && dcb.contains("push_bind(Json(value.clone()))"));
    }

    #[test]
    fn a_postgres_feed_follows_the_global_id_order_and_wakes_after_commit() {
        let store = file(&generate("todo", Backend::Postgres), "src/store.rs").to_owned();
        // A feed in recorded_on or playhead order would replay subjects out of their global order.
        assert!(store.contains("WHERE id > $1 ORDER BY id LIMIT $2"));
        let append = &store[store.find("pub async fn append").unwrap()..store.find("pub async fn observe").unwrap()];
        let order = positions(append, &["self.appends.enqueue(item)", "tx.commit()", "self.wake.send_modify"]);
        assert!(order.windows(2).all(|w| w[0] < w[1]), "a wake before the commit reads nothing new: {order:?}");
        // A listener from the shared pool keeps one request connection; one that wakes on its own appends reads twice.
        assert!(store.contains("PgListener::connect(&url)") && !store.contains("connect_with(&pool)"));
        assert!(store.contains("if notification.payload() != &*origin"));
        assert!(store.contains("let state = (self.feeds.clone(), cursor,"));
    }

    #[test]
    fn a_mutate_on_an_unknown_id_is_an_illegal_transition_from_undefined() {
        // rename-company has no state machine and runs the shared mutate; remove-user is boundary checked (0007).
        for (app, path, run, helper_in, helper, decide) in [
            ("directory", "src/listing/company.rs", "async fn execute_rename_company", "src/write.rs", "pub async fn mutate<E: DomainEvent>(", "decide(&loaded.events)"),
            ("users", "src/identity/user.rs", "async fn execute_remove_user", "src/write.rs", "pub async fn mutate_checked<E: DomainEvent>(", "decide(&loaded.events)"),
        ] {
            for backend in [Backend::EventSourcingDb, Backend::Postgres] {
                let project = generate(app, backend);
                let text = file(&project, path);
                let helper_text = file(&project, helper_in);
                let body = &helper_text[helper_text.find(helper).unwrap()..];
                let body = &body[..body.find("\n}\n").unwrap()];
                // Deciding first lets a decider guard answer, and a lone 404 SUBJECT_NOT_FOUND breaks the family contract.
                let order = positions(body, &["let Some(token)", "DomainError::illegal_transition(name, None)", decide]);
                assert!(order.windows(2).all(|w| w[0] < w[1]), "{app} {backend:?}: {order:?}");
                assert!(!text.contains("subject_not_found"));
                let run = &text[text.find(run).unwrap()..];
                assert!(run[..run.find("\n}\n").unwrap()].contains(if app == "users" { "\"remove-user\"" } else { "\"rename-company\"" }));
            }
        }
    }

    #[test]
    fn an_at_timer_reads_the_new_state_before_it_moves_into_the_outcome() {
        let processes = file(&generate("library", Backend::EventSourcingDb), "src/processes.rs").to_owned();
        // Reading `next` inside the Outcome literal after `state: next` is a use after move.
        assert!(!processes.lines().any(|l| l.contains("state: next") && l.contains("&next[")));
        assert!(processes.contains("let arm = vec![(\"remind\", process::at(&next[\"reminder\"]))];"));
        // A reaction without `set` keeps `next` immutable, or clippy's unused_mut fails the app.
        let blocks: Vec<&str> = processes.split("Trigger::").skip(1).collect();
        assert!(blocks.iter().all(|b| !b.contains("let mut next") || b.contains("next[property] = value")));
    }

    #[test]
    fn the_postgres_stack_has_no_eventsourcingdb_and_waits_for_the_database() {
        let project = generate("todo", Backend::Postgres);
        let compose = file(&project, "compose.yaml");
        assert!(!compose.contains("esdb") && compose.contains("condition: service_healthy"));
        assert!(file(&project, "src/main.rs").contains("Store::connect(&var(\"DATABASE_URL\""));
        // The ESDB target keeps its stack unchanged.
        assert!(file(&generate("todo", Backend::EventSourcingDb), "compose.yaml").contains("thenativeweb/eventsourcingdb"));
    }

    #[test]
    fn the_eventsourcingdb_image_is_pinned_at_1_3_0_or_newer() {
        // 1.2.x fsyncs about 11 times per write request, and `latest` drifts under a fixed generator.
        let compose = file(&generate("todo", Backend::EventSourcingDb), "compose.yaml").to_owned();
        let tags: Vec<&str> = compose.lines().filter_map(|l| l.trim().strip_prefix("image: thenativeweb/eventsourcingdb:")).collect();
        assert_eq!(tags.len(), 1, "expected one EventSourcingDB image: {tags:?}");
        let version: Vec<u32> = tags[0].split('.').map(|p| p.parse().unwrap_or_else(|_| panic!("unpinned tag {}", tags[0]))).collect();
        assert_eq!(version.len(), 3, "the tag must be x.y.z, got {}", tags[0]);
        assert!(version >= vec![1, 3, 0], "thenativeweb/eventsourcingdb:{} is older than 1.3.0", tags[0]);
    }

    #[test]
    fn the_health_lists_every_subscription_of_the_model_process_feeds_included() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/library/model");
        let model = esdm_model::load_model(&dir).unwrap();
        let main = file(&generate("library", Backend::EventSourcingDb), "src/main.rs").to_owned();
        let declared = subscriptions(&model, &Features::of(&model, Backend::EventSourcingDb));
        assert!(declared.iter().any(|d| d.id == "pm_loan_watch_1"), "the process feed is a subscription too");
        for d in &declared {
            assert!(main.contains(&format!("({}, ", rust_string(&d.id))), "{} is not in SUBSCRIPTIONS", d.id);
        }
        // The registry of either role starts from that list, so `/health/subscriptions` names each before it ever ran.
        assert!(main.contains("let ids = SUBSCRIPTIONS.iter().map(|(id, _, _)| (*id).to_owned()).collect();"));
    }

    #[test]
    fn an_index_the_read_store_refuses_at_boot_exits_as_a_setting_to_fix() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let main = file(&generate("library", backend), "src/main.rs").to_owned();
            // Index errors once ended `run` with exit 1, so the container restarted for ever.
            let order = positions(&main, &["Ok(()) => app::until_up(\"read store indexes\", || indexes(&app)).await.map(|()| app)", "return ExitCode::from(app::EXIT_MISCONFIGURED)", "match run(app, role)"]);
            assert!(order[0] < order[1] && order[1] < order[2], "{backend:?}");
        }
    }

    #[test]
    fn every_field_a_query_constraint_filters_on_is_indexed_before_the_projections_start() {
        let line = |rm: &str, fields: &str| format!("query_runtime::ensure_indexes(&app.db, \"{rm}\", &[{fields}]).await.map_err(");
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let main = file(&generate("directory", backend), "src/main.rs").to_owned();
            // Without these, districts=XX, branch=... and a slug lookup scan the whole collection.
            let index = line("rm_companies", r#""district", "branchCodes", "slug""#);
            let order = positions(&main, &[index.as_str(), "tokio::spawn(projection::run"]);
            assert!(order[0] < order[1], "{backend:?}: an index created after the projections races the first queries");
            let main = file(&generate("library", backend), "src/main.rs").to_owned();
            for (rm, fields) in [
                ("rm_titles", r#""genre", "authors", "isbn""#),
                ("rm_catalog", r#""genre", "branch", "status""#),
                ("rm_loans", r#""readerId", "copyId", "status""#),
                ("rm_readers", r#""status", "cardNumber""#),
                ("rm_fines", r#""readerId", "status""#),
            ] {
                assert!(main.contains(&line(rm, fields)), "{backend:?}: no index line for {rm} {fields}");
            }
            // A key lookup filters on _id, which Mongo indexes already; a second index would only cost writes.
            assert!(!file(&generate("todo", backend), "src/main.rs").contains("ensure_indexes"));
        }
    }

    #[test]
    fn every_subscription_halts_instead_of_skipping_and_keeps_a_durable_cursor() {
        let spawned = |backend| {
            let main = file(&generate("library", backend), "src/main.rs").to_owned();
            main.lines().filter(|l| l.contains("tokio::spawn(")).map(str::to_owned).collect::<Vec<_>>()
        };
        let lines = spawned(Backend::EventSourcingDb);
        // Ids that differed per store would make /health/subscriptions disagree between the targets.
        assert_eq!(lines, spawned(Backend::Postgres));
        // A policy or handler spawned on its own loop would skip the cursor and the halt rule.
        assert!(lines.iter().all(|l| l.contains("projection::run(app.clone(), \"") || l.contains("process::run(app.clone(), processes::") || l.contains("app::supervise(")), "{lines:?}");
        let ids: Vec<&str> = lines.iter().filter_map(|l| l.split('"').nth(1)).collect();
        let unique: std::collections::BTreeSet<&&str> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len(), "two subscriptions on one cursor: {ids:?}");
        assert!(ids.iter().any(|i| i.starts_with("policy_")) && ids.iter().any(|i| i.starts_with("handler_")));
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let project = generate("library", backend);
            let projection = file(&project, "src/projection.rs");
            // The old runner retried every error at a fixed 1 s, forever, and never halted.
            assert!(projection.contains("subscription::run(registry, id.to_owned(), Pace::DEFAULT"));
            assert!(!projection.contains("from_secs(1)"));
            // The cursor lives in the read store, beside the halt and the counts.
            assert!(projection.contains("crate::cursor::save(&self.app.db, self.id, position)"));
            let process = file(&project, "src/process.rs");
            // The process feed must not advance past an event whose step threw.
            assert!(process.contains("subscription::run(app.subscriptions.clone(), id, Pace::DEFAULT, lanes, Arc::new(Manager"));
            let subscription = file(&project, "src/subscription.rs");
            assert!(subscription.contains("failure::handle_or_halt(&registry, &id, pace, &slot, troubled, || subscription.handle(&event))"));
            // A panic that only ended the task left the lane's cursor in place for good, with nothing halted.
            assert!(subscription.contains("catch_unwind()") && !subscription.contains("joined.unwrap_or(false)"));
            // The lane key is part of the step: computed outside the rule, its panic took the whole feed down.
            assert!(subscription.contains("let key = failure::value_or_halt(registry, id, pace, &slot, false, false, || {"));
            assert!(!process.contains("feed stopped, retrying"));
            let policies = file(&project, "src/policies.rs");
            // Logging every failed command and returning Ok dropped lost races for good.
            assert!(policies.contains("-> Result<(), Failure>") && policies.contains("Err(error) if error.is_refusal() => {"));
            assert!(policies.contains("Err(error) => Err(error.into()),"));
            // A handled event whose command does not decode is a failed attempt, never a silent pass.
            assert!(policies.contains(".map_err(|e| Failure::fatal(format!(\"{} does not decode: {e}\", event.ty())))?;"));
            assert!(!policies.contains("policy built an invalid command"));
        }
    }

    #[test]
    fn a_feed_that_breaks_tells_an_outage_from_a_failure_no_later_try_gets_past() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let project = generate("todo", backend);
            let projection = file(&project, "src/projection.rs");
            // Every feed error once counted as a lost connection, so an event that never decodes reconnected forever.
            assert!(!projection.contains("map_err(Failure::transient)"));
            let store = file(&project, "src/store.rs");
            assert!(store.contains("pub fn classify(") && store.contains("pub async fn observe(&self, after: Option<String>) -> Result<Feed, Failure>"));
            let subscription = file(&project, "src/subscription.rs");
            // A lost read counts at the cursor (`read-after`), an outage retries without a count.
            assert!(subscription.contains("failure::read_or_halt(registry, id, pace, &slot, &failure, self.tries)"));
        }
    }

    #[test]
    fn the_read_store_pool_is_set_explicitly_to_100_on_both_targets() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let main = file(&generate("todo", backend), "src/main.rs").to_owned();
            assert!(main.contains("const MONGO_POOL: u32 = 100;") && main.contains("options.max_pool_size = Some(MONGO_POOL);"), "{backend:?}");
        }
    }

    /// The example's model with one text replaced, generated from a copy in the temp dir.
    pub(crate) fn generate_edited(app: &str, file_name: &str, from: &str, to: &str, backend: Backend) -> Result<GeneratedProject, String> {
        let source = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples").join(app).join("model");
        let dir = std::env::temp_dir().join(format!("esdm-gate-{app}-{}-{}", std::process::id(), from.len() * 31 + to.len()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        for entry in std::fs::read_dir(&source).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file() {
                let text = std::fs::read_to_string(&path).unwrap();
                let name = path.file_name().unwrap();
                let text = if name == file_name {
                    assert!(text.contains(from), "the fixture text {from} is not in {file_name}");
                    text.replacen(from, to, 1)
                } else {
                    text
                };
                std::fs::write(dir.join(name), text).unwrap();
            }
        }
        let generated = esdm_model::load_model(&dir).map_err(|e| e.to_string()).and_then(|model| RustAdapter(backend).generate(&model, &Map::new()));
        let _ = std::fs::remove_dir_all(&dir);
        generated
    }

    #[test]
    fn a_command_bound_to_a_boundary_must_carry_its_payload_keys() {
        // Named like the aggregate, the boundary binds remove-user, whose payload has no email (E6).
        let Err(error) = generate_edited("users", "users.esdm.yaml", "name: one-user-per-email", "name: user", Backend::EventSourcingDb) else {
            panic!("generation aborts");
        };
        assert!(error.contains("boundary user (E6): command \"remove-user\" lacks \"email\""), "{error}");
        // The guarded commands alone are never checked for the key: remove-user is guarded, not bound.
        assert!(generate_edited("users", "users.esdm.yaml", "name: one-user-per-email", "name: one-email", Backend::EventSourcingDb).is_ok());
    }

    #[test]
    fn a_reaction_reads_only_declared_state_and_event_properties() {
        for (from, to, expected) in [
            ("reminder: event.remindAt, deadline", "reminder: event.remindsAt, deadline", "reaction on event:library.loan.loan-renewed: \"loan-renewed\" has no \"remindsAt\""),
            ("set: { reminder: event.remindAt", "set: { reminder: state.remindedAt", "no state property \"remindedAt\""),
            ("{ set: { copyId: event.copyId,", "{ set: { copyId: state.copyId + 1,", "arithmetic on the string field \"state.copyId\""),
        ] {
            let error = generate_edited("library", "circulation.esdm.yaml", from, to, Backend::EventSourcingDb).expect_err("generation aborts");
            assert!(error.contains(expected), "{to}: {error}");
        }
    }

    #[test]
    fn the_emitted_app_carries_the_family_telemetry_on_both_targets() {
        for (backend, system) in [(Backend::EventSourcingDb, "eventsourcingdb"), (Backend::Postgres, "postgresql")] {
            let project = generate("library", backend);
            let otel = file(&project, "src/otel.rs");
            for needle in [
                "\"router.route\"", "\"HTTP {} {}\"", "\"router_messages_routed_total\"", "\"router_routing_duration_seconds\"",
                "EXPORT_INTERVAL_MS: u64 = 10_000", "OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_SERVICE_NAME", "/v1/traces", "/v1/metrics",
                "format!(\"{STORE_SYSTEM}.{operation}\")", "format!(\"{STORE_SYSTEM}_operation_total\")", "format!(\"{STORE_SYSTEM}_operation_duration_seconds\")",
                "format!(\"{STORE_SYSTEM}_event_size_bytes\")", &format!("const STORE_SYSTEM: &str = \"{system}\";"),
            ] {
                assert!(otel.contains(needle), "{backend:?} otel.rs lacks {needle}");
            }
            // The scope name is not part of the contract, and this generator does not report another's.
            assert!(!otel.contains("\"nimbus\")"), "{backend:?}");
            let main = file(&project, "src/main.rs");
            assert!(main.contains("mod otel;") && main.contains("otel::Telemetry::from_env(") && main.contains("axum::middleware::from_fn(otel::http)"), "{backend:?}");
            let loan = file(&project, "src/circulation/loan.rs");
            assert!(loan.contains("crate::otel::routed(\"commandRouter\", \"library.loan.renew-loan\", correlation_id,"), "{backend:?}");
            let read = file(&project, "src/circulation/read.rs");
            assert!(read.contains("crate::otel::routed(\"queryRouter\", \"library.circulation.list-loans\", &correlation_id,"), "{backend:?}");
            let store = file(&project, "src/store.rs");
            assert!(store.contains("crate::otel::store_call(\"writeEvents\", "), "{backend:?}: every append is one store span");
            let cargo = file(&project, "Cargo.toml");
            assert!(cargo.contains("opentelemetry-otlp") && cargo.contains("tracing-opentelemetry"), "{backend:?}");
        }
        let project = generate("library", Backend::EventSourcingDb);
        let store = file(&project, "src/store.rs");
        assert!(store.contains("crate::otel::store_call(\"writeEvents\", self.client.write_events(") && store.contains("crate::otel::traceparent()"));
    }

    // A command body that parses as JSON reaches `router.route`, whose schema check refuses it: a router error.
    #[test]
    fn an_http_command_decodes_its_body_inside_the_router() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let project = generate("library", backend);
            let loan = file(&project, "src/circulation/loan.rs");
            assert!(!loan.contains("Input<"), "{backend:?}: a typed body is refused before the router");
            let handler = &loan[loan.find("pub async fn post_renew_loan(").expect("the HTTP handler")..];
            let handler = &handler[..handler.find("\n}\n").unwrap()];
            assert!(handler.contains("    CommandBody(body): CommandBody,"), "{handler}");
            assert!(handler.contains("let run = async { execute_renew_loan(&app, crate::http::decode(body)?, &correlation_id, None).await };"), "{handler}");
            assert!(handler.contains("crate::otel::routed(\"commandRouter\", \"library.loan.renew-loan\", &correlation_id, run).await.map(Json)"), "{handler}");
            // An inbound webhook's mapped data is decoded inside the router too.
            let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/external-systems/model");
            let mut options = Map::new();
            options.insert("wiringDir".to_owned(), Value::from(external::wiring_dir(&dir).expect("the example has wiring").to_string_lossy().into_owned()));
            let project = RustAdapter(backend).generate(&esdm_model::load_model(&dir).unwrap(), &options).unwrap();
            let webhooks = file(&project, "src/external.rs");
            assert!(webhooks.contains("crate::http::decode::<") && webhooks.contains("let answer = crate::otel::routed(\"commandRouter\", "), "{backend:?}");
            assert!(!webhooks.contains("ApiError::bad_request(e.to_string())"), "{backend:?}: a mapped field refused before the router");
        }
    }

    #[test]
    fn health_reports_halted_subscriptions_on_both_targets() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let project = generate("todo", backend);
            // Without the routes an operator cannot tell a halted subscription from a quiet one.
            assert!(file(&project, "src/main.rs").contains(".merge(health::router())"));
            let health = file(&project, "src/health.rs");
            assert!(health.contains("\"haltedSubscriptions\"") && health.contains("\"haltedProcesses\"") && health.contains("\"readStore\""));
            // The api reads every status from the store: the worker that halted is another process.
            assert!(health.contains("within(registry.halted())") && health.contains("within(registry.halted_processes(Some(HALTED_LIST_CAP)))"));
        }
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let registry = file(&generate("library", backend), "src/registry.rs").to_owned();
            // A halt kept in memory only would be gone from /health after the next restart.
            assert!(registry.contains("crate::process::halted_instances("));
        }
    }

    #[test]
    fn typed_array_items_are_checked_on_every_command_and_event_decode() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let project = generate("search", backend);
            let listing = project.files().iter().find(|(_, t)| t.contains("pub struct ListCompany {")).map(|(_, t)| t.clone()).expect("list-company");
            // A plain Vec of JSON values let `branchCodes: ["CT-1", 7]` in on input and on a stored event.
            for function in ["shape_list_company_branch_codes", "shape_listed_branch_codes"] {
                assert!(listing.contains(&format!("deserialize_with = \"{function}\"")), "{backend:?}: {function} not used");
                assert!(listing.contains(&format!("fn {function}<'de, D: serde::Deserializer<'de>>")), "{backend:?}: {function} not emitted");
            }
            assert!(listing.contains(r#"\"items\":{\"type\":\"string\"}"#) && listing.contains("crate::store::shaped(deserializer, "), "{backend:?}");
            // Every store appends through the write check, whatever path built the event.
            assert!(file(&project, "src/store.rs").contains("event.written().map_err(AppendError::Refused)?"), "{backend:?}");
        }
    }

    #[test]
    fn a_create_on_a_used_subject_is_not_pristine_on_both_targets() {
        for app in ["todo", "users"] {
            for backend in [Backend::EventSourcingDb, Backend::Postgres] {
                let project = generate(app, backend);
                for (path, text) in project.files().iter().filter(|(p, _)| p.ends_with(".rs")) {
                    // SUBJECT_EXISTS "subject already exists" was this generator's own answer, not the family's.
                    assert!(!text.contains("subject_exists(") && !text.contains("\"SUBJECT_EXISTS\""), "{app} {backend:?}: {path}");
                }
                let creates = project.files().values().filter(|t| t.contains("crate::write::create_checked(&app.store, &subject, ") || t.contains("crate::write::create(&app.store, &subject, ")).count();
                assert!(creates > 0, "{app} {backend:?} has no create that answers SUBJECT_NOT_PRISTINE");
                let write = file(&project, "src/write.rs");
                let create = &write[write.find("pub async fn create<E: DomainEvent>(").unwrap()..];
                // Only the replay of the same reaction is done; any other create on a used subject is refused.
                let order = positions(&create[..create.find("\n}\n").unwrap()], &["unchanged_since(subject, None)", "Err(AppendError::PreconditionFailed) => match replayed::<E>(store, subject, causation)", "false => Err(ApiError::subject_not_pristine(subject))"]);
                assert!(order.windows(2).all(|w| w[0] < w[1]), "{app} {backend:?}: {order:?}");
            }
        }
    }

    #[test]
    fn a_create_refuses_a_caller_assigned_id_no_subject_can_hold_before_it_decides() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let project = generate("external-systems", backend);
            for path in ["src/listing/company.rs", "src/billing/payment.rs"] {
                let text = file(&project, path);
                let order = positions(text, &["    let id = command.id.clone();\n    crate::write::assert_safe_id(&id)?;\n", "    let subject = subject(&id);"]);
                assert!(order.windows(2).all(|w| w[0] < w[1]), "{backend:?} {path}: {order:?}");
            }
            let library = generate("library", backend);
            let minted = file(&library, "src/circulation/copy.rs");
            assert!(!minted.contains("assert_safe_id"), "{backend:?}: a minted id needs no check");
        }
    }

    #[test]
    fn a_mutate_that_loses_a_race_reads_again_and_decides_again() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let project = generate("directory", backend);
            let text = file(&project, "src/write.rs");
            let body = &text[text.find("pub async fn mutate<E: DomainEvent>(").unwrap()..];
            let body = &body[..body.find("\n}\n").unwrap()];
            // One load and one append answered the first lost race with 409 at once.
            let order = positions(
                body,
                &[
                    "for attempt in 1..=ATTEMPTS {",
                    "backoff(attempt - 1).await",
                    "store.load::<E>(subject)",
                    "decide(&loaded.events)?",
                    "unchanged_since(subject, Some(token))",
                    "Err(AppendError::PreconditionFailed) => {}",
                    "Err(ApiError::concurrency_conflict(name))",
                ],
            );
            assert!(order.windows(2).all(|w| w[0] < w[1]), "{backend:?}: {order:?}");
            assert!(!body.contains("ApiError::concurrency)"));
            // One copy of the loop per aggregate drifted; every plain mutate goes through the shared one.
            let company = file(&project, "src/listing/company.rs");
            assert!(company.contains("crate::write::mutate(&app.store, &subject(&id), \"rename-company\", correlation_id, causation, decide)"));
            assert!(!company.contains("async fn mutate<C>("));
        }
        // 0007 writes run the same loop: a pause before each re-decision, CONCURRENT_WRITE after the last.
        let users = generate("users", Backend::EventSourcingDb);
        assert!(file(&users, "src/identity/user.rs").contains("crate::write::mutate_checked(&app.store, &subject(&id), "));
        let write = file(&users, "src/write.rs");
        let checked = &write[write.find("pub async fn mutate_checked<E: DomainEvent>(").unwrap()..];
        positions(checked, &["backoff(attempt - 1).await", "store.load::<E>(subject)", "ApiError::concurrent_write(name"]);
    }

    #[test]
    fn a_process_manager_keeps_a_lost_race_in_its_outbox() {
        let project = generate("library", Backend::Postgres);
        let processes = file(&project, "src/processes.rs");
        // One place decides what an answer means for the outbox; a copy per command drifted.
        assert!(processes.contains("=> Dispatch::of(") && !processes.contains("Dispatch::Failed"));
        let error = file(&project, "src/error.rs");
        // Every 4xx counted as a rejection once, so a lost race or a malformed command left the outbox unseen.
        assert!(error.contains(r#"matches!(self.code(), "ILLEGAL_TRANSITION" | "GUARD_VIOLATION" | "INVARIANT_VIOLATION")"#));
        let process = file(&project, "src/process.rs");
        let core = file(&project, "src/process_core.rs");
        assert!(core.contains("Err(error) if error.is_refusal() => Self::Rejected("));
        assert!(core.contains("Err(error) => Self::Failed { transient: error.is_transient(), why: error.halt_text() },"));
        let deliver = &process[process.find("async fn deliver(&self").unwrap()..process.find("struct Manager<P").unwrap()];
        assert!(deliver.contains("Ok(Dispatch::Failed { why, transient }) => (why, transient),") && deliver.contains("self.pace.delay(attempt)"));
        assert!(!deliver.contains("from_millis(500)"));
        assert!(process.contains("Engine::new(process.clone(), host, Pace::DEFAULT, TICK)"));
    }

    #[test]
    fn a_process_manager_sends_in_order_stops_at_a_command_it_cannot_send_and_halts_on_three_real_failures() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let process = file(&generate("library", backend), "src/process.rs").to_owned();
            let deliver = &process[process.find("async fn deliver(&self").unwrap()..process.find("struct Manager<P").unwrap()];
            // An outage must never use up the tries, and a panic must not end the sender without a trace.
            // The strikes are stored with the instance, so a restart neither forgets nor repeats them.
            let order = positions(deliver, &["catch_unwind()", "if !transient {", "self.host.strike(key, &out.id).await", "strikes >= DETERMINISTIC_ATTEMPTS as i64", "self.host.halt(key, &halt)", "return false;"]);
            assert!(order.windows(2).all(|w| w[0] < w[1]), "{backend:?}: {order:?}");
            let send = &process[process.find("async fn send(&self, key: &str)").unwrap()..process.find("async fn deliver(&self").unwrap()];
            // Going on to the next command after one that failed would send an instance's commands out of order.
            assert!(send.contains("self.deliver(key, "));
        }
    }

    /// `(event type, row key expression)` of every arm in a generated projector or key fn body.
    fn row_writes(body: &str, key_fn: bool) -> Vec<(String, String)> {
        let mut out = Vec::new();
        let mut current: Vec<String> = Vec::new();
        for line in body.lines().map(str::trim) {
            if key_fn {
                if let Some((types, expr)) = line.split_once(" => crate::projection::row_key(&") {
                    let expr = expr.trim_end_matches("),");
                    out.extend(types.split(" | ").map(|t| (t.trim_matches('"').to_owned(), expr.to_owned())));
                }
                continue;
            }
            if let Some(ty) = line.strip_prefix("if event.ty() == ").and_then(|l| l.strip_suffix(" {")) {
                current = vec![ty.trim_matches('"').to_owned()];
            } else if let Some(ty) = line.strip_suffix(" => {").filter(|l| l.starts_with('"')) {
                current = vec![ty.trim_matches('"').to_owned()];
            } else if let Some(rest) = line.split_once("(&rows, bson(&").map(|(_, r)| r).filter(|_| !line.contains("hidden_of(")) {
                let expr = &rest[..rest.find("), ").unwrap()];
                out.extend(current.iter().map(|t| (t.clone(), expr.to_owned())));
            }
        }
        out.sort();
        out.dedup();
        out
    }

    #[test]
    fn every_projection_runs_keyed_by_the_row_its_event_writes() {
        // One event after the other, with a cursor write each, cannot keep up with writers that run side by side.
        let apps = ["commerce", "directory", "external-systems", "factory", "library", "manufacturing", "orders", "search", "todo", "trials", "users"];
        let mut checked = 0;
        for app in apps {
            for backend in [Backend::EventSourcingDb, Backend::Postgres] {
                let project = generate(app, backend);
                let main = file(&project, "src/main.rs");
                assert!(main.lines().filter(|l| l.contains("::read::project_")).all(|l| l.contains("::read::key_")), "{app}: a projection runs one event at a time");
                for (path, code) in project.files().iter().filter(|(p, _)| p.ends_with("/read.rs")) {
                    for start in code.match_indices("pub async fn project_").map(|(i, _)| i) {
                        let name = &code[start + "pub async fn project_".len()..];
                        let name = &name[..name.find('(').unwrap()];
                        let body = &code[start..code[start..].find("\n}\n").unwrap() + start];
                        let key_start = code.find(&format!("pub fn key_{name}(event: &Event) -> Option<String> {{")).unwrap_or_else(|| panic!("{path}: no key_{name}"));
                        let key_body = &code[key_start..code[key_start..].find("\n}\n").unwrap() + key_start];
                        // A key fn naming another row than the write would let two events of one row race.
                        assert_eq!(row_writes(key_body, true), row_writes(body, false), "{app} {path} {name}");
                        assert!(main.contains(&format!("::read::project_{name}, ")) && main.contains(&format!("::read::key_{name})),")), "{app}: {name} not keyed");
                        checked += 1;
                    }
                }
                // Every row write carries its event's position, so a replay never puts an older row back.
                for (path, code) in project.files().iter().filter(|(p, _)| p.ends_with("/read.rs")) {
                    assert!(!code.contains(".replace_one(") && !code.contains(".update_one(") && !code.contains(".delete_one("), "{app} {path}");
                }
                if let Some(external) = project.files().get("src/external.rs") {
                    for start in external.match_indices("pub async fn on_").map(|(i, _)| i) {
                        let name = &external[start + "pub async fn on_".len()..];
                        let name = &name[..name.find('(').unwrap()];
                        let body = &external[start..];
                        let types = body.lines().find_map(|l| l.trim().strip_prefix("if !matches!(event.ty(), ")).unwrap().trim_end_matches(") {");
                        // A key fn passing other types would mark events the handler never acted on, and skipping one would drop a call.
                        assert!(external.contains(&format!("pub fn key_{name}(event: &Event) -> Option<String> {{\n    matches!(event.ty(), {types}).then(|| event.subject().to_owned())")), "{app}: {name}");
                    }
                }
            }
        }
        assert!(checked > 20, "only {checked} projections seen");
        let directory = file(&generate("directory", Backend::EventSourcingDb), "src/listing/read.rs").to_owned();
        assert!(directory.contains(r#""directory.company.listed" | "directory.company.renamed" => crate::projection::row_key(&p["id"]),"#));
    }

    /// The body of a generated `key_<name>` in `policies.rs`.
    fn key_body<'a>(policies: &'a str, name: &str) -> &'a str {
        let head = format!("pub fn key_{name}(event: &Event) -> Option<String> {{\n");
        let start = policies.find(&head).unwrap_or_else(|| panic!("no key_{name}")) + head.len();
        &policies[start..policies[start..].find("\n}\n").unwrap() + start]
    }

    #[test]
    fn every_policy_runs_keyed_with_done_markers_names_its_cause_and_tests_its_lane_and_its_replay_in_the_app() {
        let mut checked = 0;
        for app in ["commerce", "directory", "external-systems", "factory", "library", "manufacturing", "orders", "search", "todo", "trials", "users"] {
            for backend in [Backend::EventSourcingDb, Backend::Postgres] {
                let project = generate(app, backend);
                let main = file(&project, "src/main.rs");

                let Some(policies) = project.files().get("src/policies.rs") else { continue };
                for start in policies.match_indices("pub async fn on_").map(|(i, _)| i) {
                    let name = &policies[start + "pub async fn on_".len()..];
                    let name = &name[..name.find('(').unwrap()];
                    let ty = policies[start..].lines().find_map(|l| l.trim().strip_prefix("if event.ty() != ")).unwrap().trim_end_matches(" {");
                    let key = key_body(policies, name);
                    // A key for other types would mark events the policy never acted on; no key would skip the handled one.
                    assert!(key.contains(&format!("event.ty() != {ty}")) || key.contains(&format!("event.ty() == {ty}")), "{app}: {name}");
                    // The lane is a subject: the one the command's handler appends to, or the source of a minted create.
                    assert!(key.contains("::subject(") != key.contains(".then(|| event.subject().to_owned())"), "{app}: {name}: {key}");
                    assert!(main.contains(&format!(", policies::on_{name}, policies::key_{name})),")), "{app} {backend:?}: {name}");
                    let body = &policies[start..policies[start..].find("\n}\n").unwrap() + start];
                    // A crash after the command and before the cursor sends the command again, so the command
                    // names its cause (subscription id, source event, command index) for the write side.
                    let id = main.lines().find(|l| l.contains(&format!(", policies::on_{name}, "))).and_then(|l| l.split('"').nth(1)).unwrap();
                    assert_eq!(id, format!("policy_{name}_1"));
                    assert!(body.contains(&format!("let causation = crate::reaction::causation_id(\"{id}\", event.id(), 0);")), "{app}: {name}: {body}");
                    assert!(body.contains("(&app, command, &correlation_id, Some(&causation)).await {"), "{app}: {name}");
                    assert!(policies.contains(&format!("async fn {name}_replayed_after_a_crash_writes_nothing_more()")), "{app}: {name}");
                    let tested = if key.contains("::subject(") { "keeps_log_order_on_one_target_fed_by_two_source_subjects" } else { "runs_two_source_subjects_side_by_side_and_keeps_each_in_log_order" };
                    assert!(policies.contains(&format!("async fn {name}_{tested}()")), "{app}: {name}");
                    checked += 1;
                }
            }
        }
        assert!(checked >= 10, "only {checked} policies seen");
    }

    #[test]
    fn a_policy_lane_is_the_subject_its_command_acts_on_or_the_source_of_a_minted_create() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let library = generate("library", backend);
            let policies = file(&library, "src/policies.rs");
            // block-reader carries the reader's id, mapped from the fine's readerId: two fines of one reader share a lane.
            let block = key_body(policies, "block_on_fee");
            assert!(block.contains(r#"let id = json!(crate::feel_runtime::val(&p["readerId"]));"#), "{block}");
            assert!(block.contains("Some(crate::members::reader::subject(id.as_str().unwrap_or_default()))"), "{block}");
            let data = policies.lines().find(|l| l.contains("let data = json!({ \"id\": ") && l.contains("unpaid fee")).expect("the block-reader command");
            // The lane must read the id exactly as the command gets it, or the lane is not the subject.
            assert!(data.contains(r#""id": crate::feel_runtime::val(&p["readerId"])"#), "{data}");
            let reader = file(&library, "src/members/reader.rs");
            assert!(reader.contains("pub fn subject(id: &str) -> String {\n    format!(\"/reader/{id}\")") && reader.contains("let id = command.id.clone();"));
            // add-copy carries no copy id: each create mints a fresh subject, so only the source subject orders them.
            let stock = key_body(policies, "stock_first_copy");
            assert_eq!(stock.trim(), r#"(event.ty() == "library.title.title-cataloged").then(|| event.subject().to_owned())"#);
            // One lane for every minted create would hold the policy to one event at a time.
            let copy = file(&library, "src/circulation/copy.rs");
            // A random id per run made the replay of a reaction a second copy; only a request from outside gets one.
            assert!(!policies.contains("\"/copy\"") && copy.contains("let id = crate::write::minted_id(causation);"));
            assert!(!copy.contains("new_v4()") && file(&library, "src/write.rs").contains("uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, causation.as_bytes())"));
        }
    }

    #[test]
    fn a_replayed_reaction_is_told_by_its_causation_on_every_write_path() {
        // commerce and users hold boundary-checked creates and mutates (0007); library the plain ones and a process manager.
        for app in ["commerce", "directory", "external-systems", "factory", "library", "manufacturing", "orders", "search", "todo", "trials", "users"] {
            for backend in [Backend::EventSourcingDb, Backend::Postgres] {
                let project = generate(app, backend);
                for (path, text) in project.files().iter().filter(|(p, t)| p.ends_with(".rs") && t.contains("pub async fn post_")) {
                    for start in text.match_indices("pub async fn run_").map(|(i, _)| i) {
                        let body = &text[start..text[start..].find("\n}\n").unwrap() + start];
                        let head = body.lines().next().unwrap();
                        assert!(head.contains("correlation_id: &str, causation: Option<&str>) -> Result<Value, ApiError> {"), "{app} {path}: {head}");
                        // Each path that appends hands the causation on; one that dropped it would write twice on a replay.
                        assert!(body.contains("correlation_id, causation"), "{app} {backend:?} {path}: {head}");
                    }
                    // A request from outside names no cause.
                    assert!(!text.lines().any(|l| l.contains("&correlation_id).await.map(Json)")), "{app} {path}");
                }
                let write = file(&project, "src/write.rs");
                let mutate = &write[write.find("pub async fn mutate<E: DomainEvent>(").unwrap()..];
                let order = positions(&mutate[..mutate.find("\n}\n").unwrap()], &["let Some(token)", "if loaded.caused_by(causation) {", "decide(&loaded.events)?", "correlation_id, causation).await"]);
                assert!(order.windows(2).all(|w| w[0] < w[1]), "{app} {backend:?}: {order:?}");
                if let Some(start) = write.find("pub async fn create_checked<E: DomainEvent>(") {
                    let body = &write[start..write[start..].find("\n}\n").unwrap() + start];
                    let order = positions(body, &["replayed::<E>(", "crate::boundaries::check("]);
                    assert!(order[0] < order[1], "{app}: a replayed create must answer before its boundary refuses its own event");
                    let start = write.find("pub async fn mutate_checked<E: DomainEvent>(").unwrap();
                    let body = &write[start..write[start..].find("\n}\n").unwrap() + start];
                    let order = positions(body, &["let Some(token)", "if loaded.caused_by(causation) {", "decide(&loaded.events)?", "crate::boundaries::check("]);
                    assert!(order.windows(2).all(|w| w[0] < w[1]), "{app}: {order:?}");
                }
                if let Some(processes) = project.files().get("src/processes.rs") {
                    // The outbox id is the command's cause: the same on every retry and after every restart.
                    assert!(!processes.lines().any(|l| l.contains("::run_") && !l.contains("(app, command, id, Some(id)).await")), "{app}");
                }
            }
        }
    }

    /// Every service of a parsed compose file, by name.
    fn services(compose: &str) -> Vec<(String, yaml_rust2::Yaml)> {
        let compose = yaml_rust2::YamlLoader::load_from_str(compose).expect("compose parses").remove(0);
        let services = compose["services"].as_hash().expect("services");
        services.iter().map(|(k, v)| (k.as_str().unwrap().to_owned(), v.clone())).collect()
    }

    /// Every compose file this repo writes: each example on both targets, and the reference app.
    fn compose_files() -> Vec<(String, String)> {
        let mut files = vec![("reference/todo".to_owned(), include_str!("../../../../reference/todo/compose.yaml").to_owned())];
        for app in ["commerce", "directory", "external-systems", "factory", "library", "manufacturing", "orders", "search", "todo", "trials", "users"] {
            for backend in [Backend::EventSourcingDb, Backend::Postgres] {
                files.push((format!("{app} {backend:?}"), file(&generate(app, backend), "compose.yaml").to_owned()));
            }
        }
        files
    }

    #[test]
    fn the_api_and_the_worker_run_one_image_built_once() {
        for (label, compose) in compose_files().into_iter().filter(|(l, _)| !l.starts_with("reference")) {
            let services = services(&compose);
            let image = |name: &str| services.iter().find(|(n, _)| n == name).map(|(_, s)| (s["image"].as_str().map(str::to_owned), s["build"].as_str().map(str::to_owned)));
            let (api, worker) = (image("api").expect("an api"), image("worker").expect("a worker"));
            // Two images built apart can drift: the worker would run other code than the api.
            assert_eq!(api, worker, "{label}");
            assert!(api.0.is_some_and(|i| i.starts_with("${COMPOSE_PROJECT_NAME:-") && i.ends_with("}-app")), "{label}");
        }
    }

    #[test]
    fn every_service_comes_back_after_a_crash_or_a_reboot() {
        for (label, compose) in compose_files() {
            let services = services(&compose);
            assert!(services.len() >= 3, "{label}");
            for (name, service) in services {
                // Without it a crashed api or store stays down until someone starts it by hand.
                assert_eq!(service["restart"].as_str(), Some("unless-stopped"), "{label}: {name}");
            }
        }
    }

    #[test]
    fn every_healthcheck_probes_each_second_while_starting_and_every_thirty_after() {
        for (label, compose) in compose_files() {
            let mut checked = 0;
            for (name, service) in services(&compose) {
                let check = &service["healthcheck"];
                if check.is_badvalue() {
                    continue;
                }
                let read = |key: &str| check[key].as_str().map(str::to_owned).or_else(|| check[key].as_i64().map(|n| n.to_string()));
                let cadence = ["interval", "timeout", "retries", "start_period", "start_interval"].map(|key| read(key).unwrap_or_default());
                assert_eq!(cadence, ["30s", "5s", "3", "120s", "1s"], "{label}: {name}");
                checked += 1;
            }
            assert!(checked >= 2, "{label}: only {checked} healthchecks");
        }
    }

    #[test]
    fn every_store_keeps_its_data_in_a_named_volume() {
        for (label, compose) in compose_files() {
            let named = yaml_rust2::YamlLoader::load_from_str(&compose).unwrap().remove(0);
            let mut stores = 0;
            for (name, service) in services(&compose).into_iter().filter(|(_, s)| s["build"].is_badvalue()) {
                let mounts: Vec<&str> = service["volumes"].as_vec().map(|v| v.iter().filter_map(|m| m.as_str()).collect()).unwrap_or_default();
                // A store without one loses every event or row when its container is made anew.
                let volume = mounts.iter().find_map(|m| m.split_once(':')).unwrap_or_else(|| panic!("{label}: {name} mounts no volume"));
                assert!(!named["volumes"][volume.0].is_badvalue(), "{label}: {name} mounts {}, which is no named volume", volume.0);
                let command: Vec<&str> = service["command"].as_vec().map(|c| c.iter().filter_map(|a| a.as_str()).collect()).unwrap_or_default();
                assert!(!command.iter().any(|a| a.contains("temporary")), "{label}: {name} keeps its data in a temporary directory");
                if name == "esdb" {
                    // The event store writes where its volume is mounted, or the volume holds nothing.
                    assert!(command.contains(&format!("--data-directory={}", volume.1).as_str()), "{label}: {command:?}");
                    let token = command.iter().find_map(|a| a.strip_prefix("--api-token=")).expect("a token");
                    // The event store refuses to start on a kept data directory with a shorter token.
                    assert!(token.len() >= 32, "{label}: the token has {} characters", token.len());
                    // The api and the healthcheck must present the token the store was started with.
                    assert!(compose.contains(&format!("ESDB_API_TOKEN: {token}\n")) && compose.contains(&format!("\"--api-token\", \"{token}\"]")), "{label}");
                }
                stores += 1;
            }
            assert!(stores >= 2, "{label}: only {stores} stores");
        }
    }

    /// A plain depends_on list started the api while mongo still refused connections.
    fn assert_waits_for_healthy_stores(compose: &str, label: &str) {
        use yaml_rust2::{Yaml, YamlLoader};
        let compose = YamlLoader::load_from_str(compose).expect("compose parses").remove(0);
        let services = compose["services"].as_hash().expect("services");
        let name = |k: &Yaml| k.as_str().unwrap().to_owned();
        let stores: Vec<String> = services.iter().filter(|(_, s)| s["build"].is_badvalue()).map(|(k, _)| name(k)).collect();
        assert!(!stores.is_empty(), "{label}");
        for store in &stores {
            let service = &compose["services"][store.as_str()];
            assert!(service["healthcheck"]["test"].as_vec().is_some_and(|t| !t.is_empty()), "{label}: {store} has no healthcheck");
        }
        for (key, service) in services.iter().filter(|(_, s)| !s["build"].is_badvalue()) {
            for store in &stores {
                let condition = service["depends_on"][store.as_str()]["condition"].as_str();
                assert_eq!(condition, Some("service_healthy"), "{label}: {} does not wait for {store}", name(key));
            }
        }
    }

    #[test]
    fn both_roles_run_one_image_with_the_family_limits_and_healthchecks() {
        use yaml_rust2::YamlLoader;
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let project = generate("library", backend);
            let compose = YamlLoader::load_from_str(file(&project, "compose.yaml")).expect("compose parses").remove(0);
            let (api, worker) = (&compose["services"]["api"], &compose["services"]["worker"]);
            assert_eq!(api["image"].as_str(), worker["image"].as_str(), "{backend:?}: one image for both roles");
            for (role, service) in [("api", api), ("worker", worker)] {
                assert_eq!(service["cpus"].as_str(), Some("2"), "{backend:?} {role}");
                assert_eq!(service["mem_limit"].as_str(), Some("1g"), "{backend:?} {role}");
                let check = &service["healthcheck"];
                let timing = [check["interval"].as_str(), check["timeout"].as_str(), check["start_period"].as_str(), check["start_interval"].as_str()];
                assert_eq!(timing, [Some("30s"), Some("5s"), Some("120s"), Some("1s")], "{backend:?} {role}");
                assert_eq!(check["retries"].as_i64(), Some(3), "{backend:?} {role}");
            }
            let probe: Vec<&str> = api["healthcheck"]["test"].as_vec().expect("api healthcheck").iter().filter_map(|t| t.as_str()).collect();
            assert_eq!(probe, ["CMD", "app", "health"], "{backend:?}: the api is healthy when GET /health answers 200");
            assert_eq!(api["environment"]["APP_CPUS"].as_str(), Some("2"), "{backend:?}");
            let main = file(&project, "src/main.rs");
            assert!(main.contains("worker_threads(cpus)") && main.contains("\"APP_CPUS\""), "{backend:?}: HTTP threads follow APP_CPUS");
            assert!(file(&project, "src/app.rs").contains("pub fn health_probe("), "{backend:?}");
        }
    }

    #[test]
    fn modules_json_is_byte_stable_across_runs() {
        for app in ["library", "search", "external-systems"] {
            for backend in [Backend::EventSourcingDb, Backend::Postgres] {
                let (first, second) = (generate(app, backend), generate(app, backend));
                assert_eq!(file(&first, "modules.json"), file(&second, "modules.json"), "{app} {backend:?}");
                assert_eq!(first.files(), second.files(), "{app} {backend:?}: every emitted file is the same twice");
            }
        }
    }

    #[test]
    fn r6_5_modules_json_names_the_generator_version_and_the_blueprint_right_after_the_generator() {
        for backend in [Backend::EventSourcingDb, Backend::Postgres] {
            let document: serde_json::Value = serde_json::from_str(file(&generate("todo", backend), "modules.json")).expect("modules.json is JSON");
            let keys: Vec<&str> = document.as_object().expect("an object").keys().map(String::as_str).take(4).collect();
            assert_eq!(keys, ["format", "generator", "generatorVersion", "blueprint"], "{backend:?}");
            assert_eq!(document["generatorVersion"].as_str(), Some(env!("CARGO_PKG_VERSION")), "{backend:?}");
            assert_eq!(document["blueprint"].as_str(), Some(modules::BLUEPRINT), "{backend:?}");
            let minor = |v: &str| v.rsplit_once('.').map(|(head, _)| head.to_owned());
            assert_eq!(minor(env!("CARGO_PKG_VERSION")), minor(modules::BLUEPRINT), "change rule 7: major.minor follow the blueprint");
        }
    }

    #[test]
    fn every_app_service_waits_for_healthy_stores() {
        for app in ["todo", "external-systems"] {
            assert_waits_for_healthy_stores(file(&generate(app, Backend::EventSourcingDb), "compose.yaml"), &format!("{app} esdb"));
        }
    }

    #[test]
    fn every_postgres_app_service_waits_for_healthy_stores() {
        for app in ["todo", "external-systems"] {
            assert_waits_for_healthy_stores(file(&generate(app, Backend::Postgres), "compose.yaml"), &format!("{app} postgres"));
        }
    }

    #[test]
    fn the_reference_app_waits_the_same_way() {
        assert_waits_for_healthy_stores(include_str!("../../../../reference/todo/compose.yaml"), "reference/todo");
    }

    #[test]
    fn a_process_manager_removes_exactly_the_sent_command_and_never_rewrites_its_outbox() {
        // `$set: { outbox: [] }` after a send was safe only under one global lock, and lost appends.
        let process = file(&generate("library", Backend::EventSourcingDb), "src/process.rs").to_owned();
        assert!(process.contains(r#"doc! { "$pull": { "outbox": { "id": id } }, "$unset": { "failures": "" } }"#));
        assert!(process.contains(r#"update.insert("$push", doc! { "outbox": { "$each": bson_of(&stored)? } });"#));
        assert!(!process.contains(r#""$set": { "outbox": [] }"#) && !process.contains("replace_one(doc! { \"_id\": &instance.key }"));
        // A global mutex around the feed and every timer let one failing dispatch stall them all.
        assert!(!process.contains("Arc<Mutex<()>>") && !process.contains("lock.lock().await"));
    }
}
