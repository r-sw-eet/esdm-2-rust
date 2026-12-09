mod boundary;
mod catalog;
pub mod external;
pub mod process;
mod feel;
mod modules;
mod policies;
mod query;
mod read;
#[cfg(test)]
mod runtime_tests;
pub mod types;
pub mod write;

use esdm_model::{BoundedContext, Model, ReadModel};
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
    ("src/values.rs", include_str!("../../runtime/values.rs")),
];
/// The modules every app carries, beside its contexts and the optional ones of `Features`.
const ALWAYS: &[&str] = &[
    "app", "cursor", "dev", "error", "failure", "health", "http", "ops", "otel", "process", "process_core", "projection", "reaction", "registry", "rows", "store",
    "subscription", "values", "write",
];
const WRITE: &str = include_str!("../../runtime/write.rs");
const WRITE_CHECKED: &str = include_str!("../../runtime/write_checked.rs");
const DCB_DOMAIN: &str = include_str!("../../runtime/dcb_domain.rs");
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

    /// What the local stack changes of it.
    fn compose_override(self) -> &'static str {
        match self {
            Self::EventSourcingDb => include_str!("../../runtime/compose_override.yaml"),
            Self::Postgres => include_str!("../../runtime/compose_override_postgres.yaml"),
        }
    }

    /// The variable of the event store's secret.
    fn secret(self) -> &'static str {
        match self {
            Self::EventSourcingDb => "ESDB_API_TOKEN",
            Self::Postgres => "POSTGRES_PASSWORD",
        }
    }

    /// What an operator has to know about this event store.
    fn deploy_notes(self) -> &'static str {
        match self {
            Self::EventSourcingDb => "- `ESDB_API_TOKEN` has at least 32 characters and no spaces, else EventSourcingDB does not start.",
            Self::Postgres => {
                "- `POSTGRES_PASSWORD` has letters and digits only, since it is part of a URL. PostgreSQL takes it when the volume is new: to change it \
later, change it in the database as well (`ALTER USER app PASSWORD '...'`).\n- Upgrade from an app that was generated before 0.3: stop it before the \
new one starts, once. The new one adds columns to `eventstore`, and the older one misreads rows at that moment."
            }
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
        project.add("compose.override.yaml", backend.compose_override());
        project.add(".env.example", env_example(backend));
        project.add("README.md", readme(&app_name, model, backend));
        project.add("catalog.json", with_external(catalog::catalog(model), model, &wiring, features.external));
        project.add("bpmn.xml", options.get("bpmnSource").and_then(Value::as_str).unwrap_or_default());
        for (path, contents) in RUNTIME {
            project.add(*path, *contents);
        }
        project.add("src/store.rs", format!("{}\n{STORE_DOMAIN}", backend.store()));
        project.add("src/otel.rs", format!("{OTEL}\n{}", backend.otel()));
        let write = if features.boundaries { format!("{WRITE}{WRITE_CHECKED}") } else { WRITE.to_owned() };
        project.add("src/write.rs", write);
        project.add("src/feel_runtime.rs", feel::RUNTIME);
        for context in &model.bounded_contexts {
            let dir = format!("src/{}", module_name(&context.name));
            for aggregate in &context.aggregates {
                project.add(format!("{dir}/{}.rs", module_name(&aggregate.name)), write::aggregate_module(model, aggregate)?);
            }
            if has_read_side(context) {
                project.add(format!("{dir}/{}.rs", read_module_name(context)), read::read_module(model, context)?);
            }
            project.add(format!("{dir}/mod.rs"), context_module(context));
        }
        // M14 is in every app (1001 section 5.2), whether or not a query lists pages.
        project.add("src/query_runtime.rs", LISTING);
        project.add("src/text_runtime.rs", TEXT);
        if features.search {
            project.add("src/search_runtime.rs", SEARCH);
        }
        if features.boundaries {
            project.add("src/dcb.rs", format!("{}{DCB_DOMAIN}", backend.dcb()));
            project.add("src/boundaries.rs", boundary::module(model)?);
        }
        if features.external {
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
        // The free-standing events of a context have its name.
        if *module == module_name(&context.name) {
            out.push("#[allow(clippy::module_inception)]");
        }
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
    // The api answers inbound routes and the worker makes the outbound calls, so both get the wiring.
    let image = esdm_model::names::snake(app_name).replace('_', "-");
    backend.compose().replace("{WIRING}", &lines).replace("{APP}", &image)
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
    out.push("/// The JSON schema of every event type an aggregate here emits.");
    out.push("static EVENT_SCHEMAS: std::sync::LazyLock<std::collections::HashMap<&str, serde_json::Value>> = std::sync::LazyLock::new(|| {");
    out.push("    let schema = |text| serde_json::from_str(text).expect(\"a schema of the model\");");
    out.push("    std::collections::HashMap::from([");
    for event in model.bounded_contexts.iter().flat_map(|c| &c.aggregates).flat_map(|a| &a.events) {
        out.push(format!("        ({}, schema({})),", rust_string(&event.r#type), rust_string(&write::wire_schema(&event.data).to_string())));
    }
    out.push("    ])");
    out.push("});");
    out.blank();
    out.push("pub fn event_schema(ty: &str) -> Option<&'static serde_json::Value> {");
    out.push("    EVENT_SCHEMAS.get(ty)");
    out.push("}");
    out.blank();
    let read_models: Vec<(String, &ReadModel)> = model
        .bounded_contexts
        .iter()
        .flat_map(|context| context.read_models.iter().map(move |rm| (format!("{}::{}", module_name(&context.name), read_module_name(context)), rm)))
        .collect();
    out.push("/// Every read model the worker keeps.");
    out.push("pub static READ_MODELS: &[&rows::ReadModel] = &[");
    for (module, read_model) in &read_models {
        out.push(format!("    &{module}::{},", read::model_name(read_model)));
    }
    out.push("];");
    out.blank();
    let searches: Vec<String> = read_models
        .iter()
        .filter(|(_, rm)| query::is_search(rm))
        .map(|(module, rm)| format!("        {} => search_runtime::word_paths(&{module}::{}),", rust_string(&read::collection(rm)), read::spec_name(rm)))
        .collect();
    out.push("/// The read store's indexes; both roles create them before they start.");
    out.push("async fn indexes(app: &AppState) -> Result<(), failure::Failure> {");
    out.push("    for model in READ_MODELS {");
    if searches.is_empty() {
        out.push("        rows::ensure_indexes(&app.db, model, &[]).await?;");
    } else {
        out.push("        let words = match model.collection {");
        for line in searches {
            out.push(format!("    {line}"));
        }
        out.push("            _ => Vec::new(),");
        out.push("        };");
        out.push("        rows::ensure_indexes(&app.db, model, &words).await?;");
    }
    out.push("    }");
    out.push("    Ok(())");
    out.push("}");
    let verify = match features.backend {
        Backend::EventSourcingDb => "None",
        Backend::Postgres => "Some(Box::pin(verified()))",
    };
    out.push(MAIN_BODY.trim_end().replace("{VERIFY}", verify));
    out.push("/// What the worker does to the read store before it reads its feeds.");
    out.push("pub async fn prepare(app: &AppState) -> Result<(), app::Refused> {");
    out.push("    for model in READ_MODELS {");
    out.push("        app::until_up(\"rows\", || async { rows::upgrade(&app.db, model).await.map_err(failure::Failure::from) }).await?;");
    out.push("    }");
    out.push("    // The worker alone stores the start positions; the api takes no command before they are there.");
    out.push("    for (id, legacy, start) in SUBSCRIPTIONS {");
    out.push("        app::until_up(\"subscriptions\", || cursor::ensure(app, id, legacy, *start)).await?;");
    out.push("        app::until_up(\"subscriptions\", || cursor::check_store(app, id)).await?;");
    out.push("    }");
    for pm in process::active(model) {
        out.push(format!("    app::until_up(\"process managers\", || process::prepare(app, {})).await?;", rust_string(&pm.name)));
    }
    out.push("    Ok(())");
    out.push("}");
    out.blank();
    out.push("/// What the worker runs: one task for each subscription, after every one has its start position.");
    out.push("pub async fn worker(app: &AppState) -> Result<Vec<tokio::task::JoinHandle<()>>, app::Refused> {");
    out.push("    prepare(app).await?;");
    out.push("    Ok(vec![");
    for d in &declared {
        out.push(format!("        tokio::spawn({}),", d.run));
    }
    if model.bounded_contexts.iter().any(|c| c.read_models.iter().any(|rm| read::deletes(model, c, rm))) {
        out.push("        tokio::spawn(rows::forgetting(app.db.clone(), READ_MODELS, app.subscriptions.stopping().clone())),");
    }
    out.push("    ])");
    out.push("}");
    out.blank();
    out.push("/// Every route of the app, as each request passes it.");
    out.push("pub fn router(app: AppState) -> Router {");
    out.push("    let routes = Router::new()");
    for context in &model.bounded_contexts {
        out.push(format!("        .merge({}::router())", module_name(&context.name)));
    }
    if features.routes {
        out.push("        .merge(external::router())");
    }
    out.push(MAIN_TAIL.trim_end());
    Ok(out.finish())
}

const MAIN_HEAD: &str = r#"
use std::env;
use std::process::ExitCode;

use axum::Router;
use mongodb::Database;

use crate::app::Role;
use crate::cursor::Start;
use crate::store::Store;

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub db: Database,
    pub subscriptions: registry::Registry,
    /// Closed until the worker has prepared the read store.
    pub gate: app::Gate,
}

fn var(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

/// The stores the app works on, as the environment names them.
#[derive(Debug, Clone)]
pub struct Settings {
    pub esdb_url: String,
    pub esdb_token: String,
    pub source: String,
    pub mongo_url: String,
    pub mongo_db: String,
}

impl Settings {
    pub fn from_env() -> Self {
        Self {
            esdb_url: var("ESDB_URL", "http://localhost:3000"),
            esdb_token: var("ESDB_API_TOKEN", ""),
            source: var("EVENT_SOURCE", {SOURCE}),
            mongo_url: var("MONGO_URL", "mongodb://localhost:27017"),
            mongo_db: var("MONGO_DB", "app"),
        }
    }
}

/// The event store and the read store; nothing is called yet, `app::probe_stores` does that.
pub async fn stores(settings: &Settings) -> Result<AppState, String> {
    let url = settings.esdb_url.parse().map_err(|e| format!("eventStore: {e}"))?;
    let store = Store::at(url, &settings.esdb_token, &settings.source);
    let db = app::read_store(settings).await?;
    Ok(AppState { store, subscriptions: registry(&db), db, gate: app::Gate::default() })
}
"#;

const MAIN_HEAD_POSTGRES: &str = r#"
use std::env;
use std::process::ExitCode;

use axum::Router;
use mongodb::Database;

use crate::app::Role;
use crate::cursor::Start;
use crate::store::Store;

#[derive(Clone)]
pub struct AppState {
    pub store: Store,
    pub db: Database,
    pub subscriptions: registry::Registry,
    /// Closed until the worker has prepared the read store.
    pub gate: app::Gate,
}

fn var(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

/// The stores the app works on, as the environment names them.
#[derive(Debug, Clone)]
pub struct Settings {
    pub database_url: String,
    pub source: String,
    pub mongo_url: String,
    pub mongo_db: String,
}

impl Settings {
    pub fn from_env() -> Self {
        Self {
            database_url: var("DATABASE_URL", "postgres://app@localhost:5432/app"),
            source: var("EVENT_SOURCE", {SOURCE}),
            mongo_url: var("MONGO_URL", "mongodb://localhost:27017"),
            mongo_db: var("MONGO_DB", "app"),
        }
    }
}

/// The event store and the read store; nothing is called yet, `app::probe_stores` does that.
pub async fn stores(settings: &Settings) -> Result<AppState, String> {
    let store = Store::at(&settings.database_url, &settings.source).map_err(|e| format!("eventStore: {e}"))?;
    let db = app::read_store(settings).await?;
    Ok(AppState { store, subscriptions: registry(&db), db, gate: app::Gate::default() })
}

/// What `ops verify` prints; it needs no read store.
async fn verified() -> Result<serde_json::Value, failure::Failure> {
    let settings = Settings::from_env();
    let store = Store::at(&settings.database_url, &settings.source).map_err(failure::Failure::fatal)?;
    Ok(serde_json::json!(store.verify().await?))
}
"#;

const MAIN_BODY: &str = r#"
fn registry(db: &Database) -> registry::Registry {
    let ids = SUBSCRIPTIONS.iter().map(|(id, _, _)| (*id).to_owned()).collect();
    registry::Registry::new(db.clone(), ids, PROCESSES.iter().map(|p| (*p).to_owned()).collect())
}

/// HTTP worker threads follow APP_CPUS (the container's cpus limit) when it is set.
fn main() -> ExitCode {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime.enable_all();
    if let Some(cpus) = env::var("APP_CPUS").ok().and_then(|c| c.parse::<usize>().ok()).filter(|c| *c > 0) {
        runtime.worker_threads(cpus);
    }
    match runtime.build() {
        Ok(runtime) => {
            let code = runtime.block_on(logged());
            // What was given up at the deadline does not hold the end of the process.
            runtime.shutdown_background();
            code
        }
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
        return ExitCode::from(ops::main(ops_args, || async { app::read_store(&Settings::from_env()).await.map(|db| registry(&db)) }, {VERIFY}).await);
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
    match run(role, &Settings::from_env()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(refused) if refused.exit == app::EXIT_MISCONFIGURED => {
            tracing::error!("configuration error: {refused}");
            ExitCode::from(refused.exit)
        }
        Err(refused) => {
            tracing::error!(critical = true, error = %refused, "the app stopped");
            ExitCode::from(refused.exit)
        }
    }
}

async fn run(role: Role, settings: &Settings) -> Result<(), app::Refused> {
    let mut told = std::pin::pin!(app::shutdown());
    let (app, tasks, _beats) = tokio::select! {
        booted = boot(role, settings) => booted?,
        () = &mut told => return Ok(()),
    };
    let stopping = app.subscriptions.stopping();
    let served = async {
        if role.serves_http() {
            app::serve(router(app.clone()), &format!("0.0.0.0:{}", var("HTTP_PORT", "8080")), stopping).await?;
        }
        Ok(())
    };
    let parts = async { tokio::try_join!(served, app::work(tasks, stopping)).map(|_| ()) };
    app::run(&app.db, stopping, told, parts).await.map_err(|message| app::Refused { exit: 1, message })
}

type Booted = (AppState, Vec<tokio::task::JoinHandle<()>>, Option<app::Beats>);

/// Every store answered with the app's settings, and the worker's tasks run.
async fn boot(role: Role, settings: &Settings) -> Result<Booted, app::Refused> {
    let app = stores(settings).await?;
    app::probe_stores(&app, &settings.mongo_url).await?;
    let beats = role.runs_worker().then(|| app::Beats::start(&app.db, app::heartbeat_file()));
    // An index the store refuses (a stale one of the same name) is a setting to fix.
    app::until_up("readStore", || indexes(&app)).await?;
    let tasks = if role.runs_worker() { worker(&app).await? } else { Vec::new() };
    Ok((app, tasks, beats))
}
"#;

const MAIN_TAIL: &str = r#"        .merge(health::router());
    served(if dev::is_on() { routes.merge(dev::router()) } else { routes }, app)
}

/// What every request passes on its way to a route.
pub fn served(routes: Router<AppState>, app: AppState) -> Router {
    let routes = routes
        .fallback(http::nothing_here)
        .method_not_allowed_fallback(http::nothing_here)
        .layer(axum::middleware::from_fn_with_state(app.clone(), app::started))
        // A handler that panics answers the family's 500 body, like any error no route answers.
        .layer(tower_http::catch_panic::CatchPanicLayer::custom(error::panicked))
        .layer(axum::middleware::from_fn(otel::http))
        .layer(axum::middleware::from_fn(http::correlated));
    if dev::is_on() { routes.layer(http::cors()) } else { routes }.with_state(app)
}
"#;

fn env_example(backend: Backend) -> &'static str {
    match backend {
        Backend::EventSourcingDb => "# For local work: these secrets are known, never deploy them.
APP_ROLE=all
HTTP_PORT=8080
# The domain console surface (/_dev/* and CORS); leave it out in production.
DEV_CONSOLE=true

MONGO_DB=app
MONGO_URL=mongodb://readstore:27017

ESDB_URL=http://eventstore:3000
ESDB_API_TOKEN=dev-insecure-token-do-not-use-in-production
",
        Backend::Postgres => "# For local work: these secrets are known, never deploy them.
APP_ROLE=all
HTTP_PORT=8080
# The domain console surface (/_dev/* and CORS); leave it out in production.
DEV_CONSOLE=true

MONGO_DB=app
MONGO_URL=mongodb://readstore:27017

DATABASE_URL=postgres://app:app@eventstore:5432/app
",
    }
}

const DEPLOY: &str = r#"
## Deploy

`docker compose up` is for local work: it also reads `compose.override.yaml`, which has a known `{SECRET}`, opens the ports of both stores and of the api on 127.0.0.1 and switches the domain console on. To deploy, name the one file:

```sh
export {SECRET}=...   # or a line in a file .env
docker compose -f compose.yaml up -d --build
```

- Whoever deployed an older version with a plain `docker compose up` must name `-f compose.yaml` from now on and set `{SECRET}` to the value the store has. Without the variable compose refuses to start and names it.
{STORE}
- The `.env` you copied from `.env.example` is for local work, do not deploy it.
- Only the api has a port (8080). Put a proxy with TLS and a login in front of it: the app has neither.
- MongoDB has no login. It can be reached from the containers of this compose network only, so put nothing else in there.
- The `api` service serves HTTP, the `worker` service runs every subscription and process manager (`APP_ROLE=api|worker|all`, one image). A store setting that no retry gets past ends the boot with exit code 78.
- Run one worker. With several, every event still has its effect once, but an outbound call may go out once per worker, with the same `Idempotency-Key`.
- An outbound call whose key or address is not set is not sent: its handler stops and names the variable (`ops status`).
- On `docker compose stop` the api answers the requests it has before it ends, for up to 8 s, and the worker finishes the events it has and saves how far it is.

## Health and repair

- `GET /health/ready` answers 200 once the app takes traffic, and 503 before.
- `GET /health` reports the stores, the worker and `subscriptions: OK | DEGRADED | HALTED`. It answers 200 also when something is wrong, so read `status`; `worker` is `DEGRADED` when no worker has been heard of for 60 s.
- `GET /health/subscriptions` lists every projection, policy, process manager and handler with its state.
- The last two are for the operator: they name subscriptions, events and the error they stand at. A public proxy passes on only `/health/ready`.

A subscription retries an outage or a lost race until it passes and counts any other failure; the third at one event halts it there, with its cursor before the event. A process manager sends the commands of one instance in order; an instance whose reaction or command fails three times halts alone and shows under `haltedProcesses`. Halts and counts are stored, so a restart keeps them. After a fix, `docker compose exec worker ops retry <subscription>` (or `ops skip`, `ops retry-instance`, `ops skip-instance`) lifts the halt and the worker resumes within seconds; `ops status` prints the same report as JSON.

## Restore

Restore both stores from the same moment, or a read store that is older than the event store, never a newer one: the worker then ends with exit 78, since it would pass over new events it takes for read.

When only the newer read store is left, for example after a failover that lost the last events: stop api and worker, empty the read store (the database `app` of MongoDB), start again. The projections are built again from the first event. Policies, process managers and outbound handlers begin at the newest event, as on a first start: nothing is sent twice, but events they had not handled are passed over, and the instances of the process managers are gone with their timers.

## Domain console

With exactly `DEV_CONSOLE=true` the app serves `GET /_dev/catalog`, `GET /_dev/bpmn` and `GET /_dev/events` (the newest 50 events) and sends CORS headers, for a domain console such as esdm-vue-reader. `compose.override.yaml` and `.env.example` set it. Without it these paths answer 404 like any unknown path. It shows every event to everyone, so never set it in production.
"#;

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
    out.push(DEPLOY.trim_end().replace("{SECRET}", backend.secret()).replace("{STORE}", backend.deploy_notes()));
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
    fn the_eventsourcingdb_image_is_pinned_at_1_3_0_or_newer() {
        // 1.2.x fsyncs about 11 times per write request, and `latest` drifts under a fixed generator.
        let compose = file(&generate("todo", Backend::EventSourcingDb), "compose.yaml").to_owned();
        let tags: Vec<&str> = compose.lines().filter_map(|l| l.trim().strip_prefix("image: thenativeweb/eventsourcingdb:")).collect();
        assert_eq!(tags.len(), 1, "expected one EventSourcingDB image: {tags:?}");
        let version: Vec<u32> = tags[0].split('.').map(|p| p.parse().unwrap_or_else(|_| panic!("unpinned tag {}", tags[0]))).collect();
        assert_eq!(version.len(), 3, "the tag must be x.y.z, got {}", tags[0]);
        assert!(version >= vec![1, 3, 0], "thenativeweb/eventsourcingdb:{} is older than 1.3.0", tags[0]);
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
        for app in ["commerce", "courses", "directory", "external-systems", "factory", "library", "manufacturing", "orders", "search", "todo", "trials", "users"] {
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
    fn the_reference_app_waits_the_same_way() {
        assert_waits_for_healthy_stores(include_str!("../../../../reference/todo/compose.yaml"), "reference/todo");
    }
}
