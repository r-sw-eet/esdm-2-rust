//! The apps the family tests run in.

use std::fmt::Write as _;

use esdm_feel::{Binding, Emitter, FeelType, Node};
use esdm_model::Model;
use esdm2rust::rust::types::ident;
use serde_json::{Map, Value};

#[path = "models.rs"]
pub mod models;

/// A text edit of a model file: no `from` writes a new file, no `to` drops it.
#[derive(Clone)]
pub struct Edit {
    pub file: String,
    pub from: Option<String>,
    pub to: Option<String>,
}

/// Paths and texts of files.
type Made = Result<Vec<(String, String)>, String>;

pub struct Suite {
    pub name: String,
    pub example: String,
    pub folder: String,
    pub edits: Vec<Edit>,
    pub options: Map<String, Value>,
    /// Files of this folder, each a module of the app.
    pub modules: Vec<&'static str>,
    pub targets: Vec<&'static str>,
    /// Whether a test starts the app as a process.
    pub bin: bool,
    /// Files the suite adds to the app, made from its model.
    pub extra: fn(&Model) -> Made,
}

impl Suite {
    fn new(name: &str, example: &str, modules: &[&'static str]) -> Self {
        Self {
            name: name.to_owned(),
            example: example.to_owned(),
            folder: "model".to_owned(),
            edits: Vec::new(),
            options: Map::new(),
            modules: modules.to_vec(),
            targets: super::TARGETS.to_vec(),
            bin: false,
            extra: |_| Ok(Vec::new()),
        }
    }

    /// The modules of one target: `postgres_*` and `esdb_*` are tests of one event store.
    pub fn modules_on(&self, target: &str) -> impl Iterator<Item = &'static str> {
        let other = if target == "rust-postgres" { "esdb_" } else { "postgres_" };
        self.modules.iter().copied().filter(move |m| !m.starts_with(other))
    }

    fn on(mut self, targets: &[&'static str]) -> Self {
        self.targets = targets.to_vec();
        self
    }
}

pub fn all() -> Vec<Suite> {
    let mut expressions = Suite::new("expressions", "library", &["vectors_feel"]).on(&["rust-esdb"]);
    expressions.extra = feel_cases;
    let mut library = Suite::new("library", "library", &["vectors", "vectors_state", "constants", "runner", "stage", "reactions", "vectors_boundary", "process_steps", "process_repair", "process_sends", "schedule", "vectors_process", "process_faults", "process_feed", "store_moments", "boot", "postgres_lines", "failures", "worker", "esdb_store", "feeds", "postgres_chain", "postgres_schema", "postgres_store"]);
    library.bin = true;
    library.extra = |model| Ok([state_cases(model)?, payload_schema(model)?, process_case(model)?].concat());
    let company = "    id: { type: string }\n    name: { type: string }\n    email: { type: string }\n  required: [id, name, email]\npublishes: [listed]";
    let mut optional_id = Suite::new("optional-id", "0010-external-systems", &["http_optional_id"]);
    optional_id.edits = vec![edit("model/storefront.esdm.yaml", company, &company.replace("[id, name", "[name"))];
    let mut unwired = Suite::new("unwired", "0010-external-systems", &["http_unwired"]);
    unwired.edits = vec![Edit { file: "external-systems/outbound/postbox.yaml".to_owned(), from: None, to: None }];
    let create = "its stream.\nmetadata:\n  annotations:\n    esdm-extensions.io/lifecycle: create";
    let mut inbound_mutate = Suite::new("inbound-mutate", "0010-external-systems", &["mail", "http_inbound_mutate", "http_webhooks"]);
    inbound_mutate.edits = vec![edit("model/storefront.esdm.yaml", create, &create.replace(": create", ": mutate"))];
    let mut outbound = Suite::new("external-systems", "0010-external-systems", &["school", "mail", "http_commands", "http_bodies", "http_webhooks", "outbound", "esdb_bodies", "stops"]);
    outbound.bin = true;
    let mut guarded_create = Suite::new("guarded-create", "library", &["http_guarded_create"]);
    guarded_create.edits = vec![edit("model/fine.statemachine.yaml", "\nadmits:\n", "\nadmits:\n  - { command: charge-fine, from: [paid], when: \"amount > 1000000\" }\n")];
    let mut search = Suite::new("search", "0009-search-index", &["vectors_search", "searches", "search_outage", "catalog", "upgrades", "operations"]);
    search.bin = true;
    let product = &vectors("list-product")["data"]["models"]["directory"];
    let mut lists = Suite::new("lists", product["example"].as_str().expect("an example"), &["lists"]);
    lists.edits = edits(&product["edits"]);
    let mut email_change = Suite::new("email-change", "0007-dynamic-consistency-boundary", &["vectors_boundary", "vectors_boundary_log"]).on(&["rust-esdb"]);
    email_change.edits = edits(&vectors("boundary-log")["data"]["models"]["email-change"]["edits"]);
    let users = "model/users.esdm.yaml";
    let mut anchors = Suite::new("anchors", "0007-dynamic-consistency-boundary", &["anchors"]);
    let query = "---\napiVersion: schema.esdm.io/core/v1\nkind: query\nname: list-users\n";
    anchors.edits = vec![edit(users, query, &format!("{MORE_ROWS}{query}"))];
    let mapping = "metadata:\n  annotations:\n    esdm-extensions.io/mapping: '{ id: readerId, reason: \"unpaid fee\" }'\n";
    let reason = "    reason: { type: string }\n  required: [id, reason]\npublishes:\n  - reader-blocked";
    let mapped = |name: &str, to: &str| {
        let mut suite = Suite::new(name, "library", &["default_mapping"]);
        let with_default = reason.replace("type: string }", "type: string, default: \"unpaid fee\" }");
        suite.edits = vec![edit("model/members.esdm.yaml", mapping, to), edit("model/members.esdm.yaml", reason, &with_default)];
        suite
    };
    let mut omitted_fields = Suite::new("omitted-fields", "library", &["omitted_fields"]);
    let first = "properties:\n    titleId: { type: string }\n";
    let (added, add) = (format!("aggregate: copy\ndata:\n  type: object\n  {}", first.replace("    titleId", "    id: { type: string }\n    titleId")), format!("io/lifecycle: create\ndata:\n  type: object\n  {first}"));
    omitted_fields.edits = vec![
        edit("model/circulation.esdm.yaml", &added, &format!("{added}    isbn: {{ type: string }}\n")),
        edit("model/circulation.esdm.yaml", &add, &format!("{add}    id: {{ type: string }}\n    isbn: {{ type: string }}\n")),
    ];
    let same_names = mapped("same-names", "metadata:\n  annotations:\n    esdm-extensions.io/mapping: '{ id: id }'\n");
    let own = |name: &str, model: String, module: &'static str| {
        let mut suite = Suite::new(name, "", &[module]);
        suite.edits = vec![Edit { file: "model/model.esdm.yaml".to_owned(), from: None, to: Some(model) }];
        suite
    };
    let optional_fields = own("optional-fields", models::optional_fields(), "optional_fields");
    let mut only_a_policy = own("only-a-policy", models::only_a_policy(), "only_a_policy");
    only_a_policy.bin = true;
    let mut open_ends = own("open-ends", models::open_ends(&vectors("feel")).0.model(), "open_ends");
    open_ends.extra = |model| {
        let cases = format!("pub const CASES: &str = {:?};\n", models::open_ends(&vectors("feel")).1.to_string());
        Ok([state_cases(model)?, vec![("src/open_cases.rs".to_owned(), cases)]].concat())
    };
    let mut outbound_edited = Suite::new("outbound-edited", "0010-external-systems", &["mail", "outbound_edited"]);
    outbound_edited.bin = true;
    let (postbox, storefront) = ("external-systems/outbound/postbox.yaml", "model/storefront.esdm.yaml");
    let amount = "    amount: { type: integer }\n  required: [id, amount]\npublishes";
    outbound_edited.edits = vec![
        edit(postbox, "path: /smtp/email", "path: /smtp/{list}/mails"),
        edit(postbox, "    body:\n", "    params:\n      list: { type: string, from: event.name }\n    response: { log: true }\n    body:\n"),
        edit(storefront, "sideEffects:\n", "metadata: { annotations: { esdm-extensions.io/lang: feel } }\nconstraints: [{ name: reachable, rule: email != \"\" }]\nsideEffects:\n"),
        edit(storefront, amount, &amount.replace("integer }", "integer, minimum: 1 }")),
    ];
    let mut courses = Suite::new("courses", "courses", &["school", "courses", "esdb_courses", "vectors_boundary"]);
    courses.bin = true;
    let course = |name: &str, module: &'static str, pairs: Vec<(&str, String)>| {
        let mut suite = Suite::new(name, "courses", &["school", module]);
        suite.edits = pairs.into_iter().map(|(from, to)| edit("model/courses.esdm.yaml", from, &to)).collect();
        suite
    };
    let courses_delete = course("courses-delete", "courses_delete", models::deleting());
    let courses_null = course("courses-null", "courses_null", models::without_values());
    let mut courses_more = course("courses-more", "courses_more", models::more_rules());
    courses_more.edits.push(edit("model/course.statemachine.yaml", "{ command: change-minimum, from: [open] }", "{ command: change-minimum, from: [open], when: \"note = null\" }"));
    let mut two_targets = own("two-targets", models::two_targets(), "two_targets");
    let mut taken_subject = own("taken-subject", models::pair(), "taken_subject");
    taken_subject.modules.insert(0, "school");
    two_targets.modules.insert(0, "school");
    let console = Suite::new("console", "courses", &["console"]);
    let mut suites = vec![console, outbound_edited, courses, courses_delete, courses_null, courses_more, two_targets, taken_subject, library, search, lists, email_change, anchors, mapped("no-mapping", ""), same_names, optional_fields, omitted_fields, only_a_policy, open_ends, expressions, outbound, unwired, inbound_mutate, optional_id, guarded_create];
    for (name, model) in vectors("state-machine")["data"]["models"].as_object().expect("models") {
        if name != "library" {
            let mut suite = Suite::new(name, model["example"].as_str().expect("an example"), &["vectors_state"]).on(&["rust-esdb"]);
            suite.folder = model["folder"].as_str().expect("a folder").to_owned();
            suite.edits = edits(&model["edits"]);
            suite.extra = state_cases;
            let own: [(&str, &[&str]); 3] = [("orders", &["http_orders"]), ("directory", &["http_directory", "listings", "telemetry"]), ("users", &["deletes", "instances", "vectors_boundary"])];
            if let Some((_, modules)) = own.iter().find(|(n, _)| n == name) {
                suite.modules.extend(*modules);
                suite.targets = super::TARGETS.to_vec();
            }
            if name == "trials" {
                suite.modules.extend(["schedule", "vectors_process"]);
                suite.extra = |model| Ok([state_cases(model)?, process_case(model)?].concat());
            }
            suites.push(suite);
        }
    }
    for name in ["orders", "todo", "manufacturing"] {
        let mut suite = Suite::new(&format!("scenarios-{name}"), name, &["scenarios"]);
        if name == "todo" {
            suite.modules.push("postgres_blocked");
            suite.bin = true;
        }
        suite.extra = |model| {
            let of = |f: &esdm_model::Feature| format!("{}::{}::tests::", ident(&f.bounded_context), ident(&f.aggregate));
            let names: Vec<String> = model.features.iter().flat_map(|f| f.scenarios.iter().map(move |s| of(f) + &ident(&s.name))).collect();
            Ok(vec![("src/scenario_names.rs".to_owned(), format!("pub const NAMES: &[&str] = &{names:?};\n"))])
        };
        suites.push(suite);
    }
    suites
}

/// An event that changes a name, a read model of the deletes alone, and one that names the create last.
const MORE_ROWS: &str = "---
apiVersion: schema.esdm.io/core/v1
kind: event
name: renamed
scope: { domain: accounts, boundedContext: identity, aggregate: user }
data:
  type: object
  properties: { id: { type: string }, name: { type: string } }
  required: [id, name]
---
apiVersion: schema.esdm.io/core/v1
kind: command
name: rename-user
scope: { domain: accounts, boundedContext: identity, aggregate: user }
data:
  type: object
  properties: { id: { type: string }, name: { type: string } }
  required: [id, name]
publishes: [renamed]
---
apiVersion: schema.esdm.io/core/v1
kind: read-model
name: removals
scope: { domain: accounts, boundedContext: identity }
paradigm: tabular
schema:
  type: object
  properties: { id: { type: string }, email: { type: string } }
  required: [id, email]
projections:
  - { boundedContext: identity, aggregate: user, event: removed, rule: Insert a row with id and email. }
---
apiVersion: schema.esdm.io/core/v1
kind: read-model
name: names
scope: { domain: accounts, boundedContext: identity }
paradigm: tabular
schema:
  type: object
  properties: { id: { type: string }, name: { type: string } }
  required: [id, name]
projections:
  - { boundedContext: identity, aggregate: user, event: renamed, rule: Keep the row. }
  - { boundedContext: identity, aggregate: user, event: registered, rule: Keep the row. }
";

fn edit(file: &str, from: &str, to: &str) -> Edit {
    Edit { file: file.to_owned(), from: Some(from.to_owned()), to: Some(to.to_owned()) }
}

/// The edits of a model as a vector file states them.
fn edits(list: &Value) -> Vec<Edit> {
    let text = |edit: &Value, field: &str| edit[field].as_str().map(str::to_owned);
    list.as_array().expect("edits").iter().map(|e| Edit { file: text(e, "file").expect("a file"), from: text(e, "from"), to: text(e, "to") }).collect()
}

/// The schema of the payload vectors as the generator writes one of an event.
fn payload_schema(_: &Model) -> Made {
    let vectors = vectors("check-payload");
    let schema = esdm_model::Schema::from_raw(vectors["data"]["schema"].as_object().expect("a schema"));
    let text = esdm2rust::rust::write::wire_schema(&schema).to_string();
    Ok(vec![("src/payload_case.rs".to_owned(), format!("pub const SCHEMA: &str = {text:?};\n"))])
}

/// The process manager of the model under one name.
fn process_case(model: &Model) -> Made {
    let manager = esdm2rust::rust::process::type_name(&model.process_managers[0]);
    Ok(vec![("src/process_case.rs".to_owned(), format!("pub const MANAGER: crate::processes::{manager} = crate::processes::{manager};\n"))])
}

/// One function that runs any command of the model on a history of stored events.
fn state_cases(model: &Model) -> Made {
    use esdm2rust::rust::write;
    let mut out = "use serde_json::Value;\n\nuse crate::error::ApiError;\nuse crate::store::DomainEvent;\n\n\
        /// The type of the event the command publishes and the state after it.\n\
        pub fn decide(aggregate: &str, command: &str, history: &[(String, Value)], data: Value) -> Result<(String, Option<String>), ApiError> {\n    \
        match (aggregate, command) {\n"
        .to_owned();
    for context in &model.bounded_contexts {
        for aggregate in &context.aggregates {
            let module = format!("crate::{}::{}", ident(&context.name), ident(&aggregate.name));
            let (state, event) = (write::state_type(aggregate), write::event_enum(aggregate));
            let status = if aggregate.state_machine.is_some() { "after.status.map(str::to_owned)" } else { "None" };
            for (command, _) in write::runnable_commands(aggregate) {
                let _ = writeln!(
                    out,
                    "        ({:?}, {:?}) => {{\n            \
                    let events: Vec<{module}::{event}> = history.iter().map(|(ty, data)| DomainEvent::from_wire(ty, data).expect(\"a stored event\")).collect();\n            \
                    let state = {module}::{state}::fold(\"i1\", &events);\n            \
                    let decided = {module}::{}(&state, &serde_json::from_value(data).expect(\"a command\"))?;\n            \
                    let after = {module}::{state}::fold(\"i1\", events.iter().chain(&decided));\n            \
                    let _ = &after;\n            \
                    Ok((decided[0].to_wire().0, {status}))\n        }}",
                    aggregate.name,
                    command.name,
                    write::decide_fn(command)
                );
            }
        }
    }
    out.push_str("        other => panic!(\"no such command: {other:?}\"),\n    }\n}\n");
    Ok(vec![("src/state_cases.rs".to_owned(), out)])
}

pub fn vectors(name: &str) -> Value {
    let file = super::here("tests/family/vectors").join(format!("{name}.json"));
    serde_json::from_str(&std::fs::read_to_string(&file).unwrap_or_else(|e| panic!("{}: {e}", file.display()))).expect("a vector file")
}

fn error_class(text: &str) -> &'static str {
    let classes = [
        ("takes a literal of the form", "FEEL_DURATION"),
        ("is no existing day", "FEEL_DATE"),
        (", got ", "FEEL_ARITY"),
        ("unknown field", "FEEL_UNKNOWN_FIELD"),
        ("arithmetic on", "FEEL_ARITHMETIC_TYPE"),
        ("literal zero", "FEEL_ZERO_DIVISOR"),
    ];
    let types = ["has no order", "do not compare", "compared with a date", "none of the declared", "not a boolean", "needs a"];
    match classes.iter().find(|(part, _)| text.contains(part)) {
        Some((_, class)) => class,
        None if types.iter().any(|part| text.contains(part)) => "FEEL_TYPE",
        None => "no class",
    }
}

/// A field is a word of the vectors or a whole JSON Schema.
fn names(fields: &Value) -> esdm_feel::Names {
    let ty = |field: &Value| match field {
        Value::Object(schema) => esdm_feel::schema_type(schema),
        Value::String(word) if word == "any" => esdm_feel::Type::Any,
        word => esdm_feel::schema_type(serde_json::json!({ "type": word }).as_object().expect("a schema")),
    };
    fields.as_object().expect("fields").iter().map(|(name, field)| (name.as_str(), ty(field))).collect()
}

fn read(name: &str) -> Option<Binding> {
    Some(Binding::new(format!("p[{name:?}]"), FeelType::Any, true))
}

/// The expression as the generator compiles it for a value and for a predicate, or the class of its error.
fn compiled(node: Result<Node, esdm_feel::ParseError>, fields: &Value) -> Result<(String, String), &'static str> {
    let mut node = node.map_err(|_| "FEEL_SYNTAX")?;
    if let Some(error) = esdm_feel::check(&mut node, &names(fields), esdm_feel::Wanted::Value).first() {
        return Err(error_class(error));
    }
    let emitter = Emitter::default();
    let value = emitter.value(&node, &read).map_err(|e| error_class(&e.to_string()))?;
    let guard = emitter.guard(&node, &read).map_err(|e| error_class(&e.to_string()))?;
    Ok((value, guard))
}

/// Every expression of the FEEL vectors as Rust, so the app compiles and runs what the generator writes.
fn feel_cases(_: &Model) -> Made {
    let mut out = "use serde_json::Value;\n\npub enum Case {\n    Error(&'static str),\n    Value(fn(&Value) -> (Value, bool)),\n}\n".to_owned();
    for (suite, name) in [("feel", "feel"), ("feel-product", "feel_product")] {
        let mut body = String::new();
        for (n, case) in vectors(suite)["cases"].as_array().expect("cases").iter().enumerate() {
            let input = &case["input"];
            let line = match compiled(esdm_feel::parse(input["expression"].as_str().expect("text")), &input["fields"]) {
                Err(class) => format!("        Case::Error({class:?}),\n"),
                Ok((value, guard)) => {
                    let _ = writeln!(out, "\nfn {name}_{n}(p: &Value) -> (Value, bool) {{\n    ({value}, {guard})\n}}");
                    format!("        Case::Value({name}_{n}),\n")
                }
            };
            body.push_str(&line);
        }
        let _ = writeln!(out, "\npub fn {name}() -> Vec<Case> {{\n    vec![\n{body}    ]\n}}");
    }
    let mapping = vectors("mapping");
    let mut body = String::new();
    let fields = names(&mapping["data"]["fields"]);
    for (n, case) in mapping["cases"].as_array().expect("cases").iter().enumerate() {
        let error = match esdm_feel::parse_mapping(case["input"]["mapping"].as_str().expect("text")) {
            Err(_) => Some("MAPPING_SYNTAX"),
            Ok(mut parsed) => match esdm_feel::check_mapping(&mut parsed, &fields, &esdm_feel::Names::default()).first() {
                Some(error) => Some(error_class(error)),
                None => {
                    let entries: Result<Vec<String>, _> =
                        parsed.entries.iter().map(|(k, node)| Emitter::default().value(node, &read).map(|code| format!("serde_json::json!([{k:?}, {code}])"))).collect();
                    let _ = writeln!(out, "\nfn mapping_{n}(p: &Value) -> (Value, bool) {{\n    (Value::Array(vec![{}]), true)\n}}", entries.map_err(|e| e.to_string())?.join(", "));
                    None
                }
            },
        };
        body.push_str(&error.map_or_else(|| format!("        Case::Value(mapping_{n}),\n"), |class| format!("        Case::Error({class:?}),\n")));
    }
    let _ = writeln!(out, "\npub fn mapping() -> Vec<Case> {{\n    vec![\n{body}    ]\n}}");
    Ok(vec![("src/feel_cases.rs".to_owned(), out)])
}
