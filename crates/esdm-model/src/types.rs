//! The resolved, framework-agnostic ESDM model: a domain with its bounded contexts and the
//! aggregates, events, commands, read models and queries inside them, cross-references wired.

use std::fmt;

use serde_json::{Map, Value};

use crate::error::ModelError;
use crate::js;

/// What the checks of a model found: `<code>: <document>: <text>` each.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Findings {
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

impl Findings {
    pub fn extend(&mut self, other: Findings) {
        self.errors.extend(other.errors);
        self.warnings.extend(other.warnings);
    }
}

/// Aggregate-lifecycle role of a command or event, from an annotation or a verb heuristic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Lifecycle {
    Create,
    Mutate,
    Delete,
}

impl Lifecycle {
    /// The lowercase name as it appears in the annotation.
    pub fn as_str(self) -> &'static str {
        match self {
            Lifecycle::Create => "create",
            Lifecycle::Mutate => "mutate",
            Lifecycle::Delete => "delete",
        }
    }
}

impl fmt::Display for Lifecycle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// First kebab segment of a name that makes a command a create.
pub const CREATE_VERBS: &[&str] = &[
    "add", "create", "register", "open", "start", "new", "init", "submit", "draft", "place",
    "raise", "issue", "request",
    // "list a company" in a directory creates the listing.
    "list",
];
/// First kebab segment of a name that makes a command a delete.
pub const DELETE_VERBS: &[&str] = &[
    "delete", "remove", "archive", "close", "cancel", "discard", "withdraw",
];

/// The lifecycle of `name`: the annotation when present (validated), else the verb heuristic.
pub fn lifecycle_from_name(name: &str, annotation: Option<&str>) -> Result<Lifecycle, ModelError> {
    if let Some(annotation) = annotation {
        return match annotation {
            "create" => Ok(Lifecycle::Create),
            "mutate" => Ok(Lifecycle::Mutate),
            "delete" => Ok(Lifecycle::Delete),
            other => Err(ModelError::InvalidLifecycle { name: name.to_owned(), lifecycle: other.to_owned() }),
        };
    }

    let verb = name.split(['-', '_']).next().unwrap_or("");
    if CREATE_VERBS.contains(&verb) {
        Ok(Lifecycle::Create)
    } else if DELETE_VERBS.contains(&verb) {
        Ok(Lifecycle::Delete)
    } else {
        Ok(Lifecycle::Mutate)
    }
}

/// One JSON-Schema property: of aggregate state, command or event data, or a read-model row.
#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub name: String,
    /// The JSON-Schema `type` as a string, `mixed` when absent.
    pub json_type: String,
    pub required: bool,
    /// The schema `default`, `Null` when absent (see `has_default`).
    pub default: Value,
    pub has_default: bool,
    /// Whether this field is the owning aggregate's identity field.
    pub is_identity: bool,
    /// An object's own properties.
    pub nested: Vec<Field>,
    /// An array's element (`items`), named `item`.
    pub element: Option<Box<Field>>,
    /// The JSON-Schema `format` (`date`, `date-time`, ...), if any.
    pub format: Option<String>,
    /// The raw JSON-Schema definition, for keywords the typed fields do not carry (`enum`, `maximum`).
    pub schema: Map<String, Value>,
}

impl Field {
    pub(crate) fn build(name: &str, definition: Option<&Value>, required: bool) -> Field {
        let def = js::record(definition);
        let json_type = js::string_or(def.get("type"), "mixed");
        let mut nested = Vec::new();
        let mut element = None;

        if json_type == "object" {
            nested = Schema::from_raw(&def).fields;
        }
        if json_type == "array" && def.contains_key("items") {
            element = Some(Box::new(Field::build("item", def.get("items"), true)));
        }

        Field {
            name: name.to_string(),
            json_type,
            required,
            default: def.get("default").cloned().unwrap_or(Value::Null),
            has_default: def.contains_key("default"),
            is_identity: false,
            nested,
            element,
            format: js::string_or_none(def.get("format")),
            schema: def,
        }
    }

    /// A copy with the identity flag set as given.
    pub fn with_identity(&self, is_identity: bool) -> Field {
        Field {
            is_identity,
            ..self.clone()
        }
    }

    /// The nested field reached by `a.b`, if this field has that property.
    pub fn property(&self, property_name: &str) -> Option<&Field> {
        self.nested.iter().find(|field| field.name == property_name)
    }

    /// Whether this is an array.
    pub fn is_collection(&self) -> bool {
        self.json_type == "array"
    }
}

/// A parsed JSON-Schema `object` (`type`, `properties`, `required`), fields in declared order.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Schema {
    pub fields: Vec<Field>,
    /// The schema as the document has it.
    pub raw: Map<String, Value>,
}

impl Schema {
    /// Builds a schema from a raw `{type, properties, required}` mapping.
    pub fn from_raw(raw: &Map<String, Value>) -> Schema {
        let properties = js::record(raw.get("properties"));
        let required = js::list(raw.get("required").filter(|v| v.is_array()));
        let fields = properties
            .iter()
            .map(|(name, definition)| {
                let is_required = required.iter().any(|r| r.as_str() == Some(name.as_str()));
                Field::build(name, Some(definition), is_required)
            })
            .collect();

        Schema { fields, raw: raw.clone() }
    }

    pub fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|f| f.name == name)
    }

    pub fn has(&self, name: &str) -> bool {
        self.field(name).is_some()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, Field> {
        self.fields.iter()
    }

    pub(crate) fn with_identity(&self, identity_field: &str) -> Schema {
        Schema {
            fields: self
                .fields
                .iter()
                .map(|f| f.with_identity(f.name == identity_field))
                .collect(),
            raw: self.raw.clone(),
        }
    }
}

impl<'a> IntoIterator for &'a Schema {
    type Item = &'a Field;
    type IntoIter = std::slice::Iter<'a, Field>;

    fn into_iter(self) -> Self::IntoIter {
        self.fields.iter()
    }
}

/// A domain event of one aggregate.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub name: String,
    pub domain: String,
    pub bounded_context: String,
    pub aggregate: String,
    /// The payload schema, identity field flagged.
    pub data: Schema,
    pub lifecycle: Lifecycle,
    /// The wire type: the `cloudevents.type` annotation, else `<domain>.<aggregate>.<event>`.
    pub r#type: String,
}

/// A command handled by one aggregate.
#[derive(Debug, Clone, PartialEq)]
pub struct Command {
    pub name: String,
    pub domain: String,
    pub bounded_context: String,
    pub aggregate: String,
    pub data: Schema,
    /// Names of the events this command publishes, in declared order.
    pub publishes: Vec<String>,
    pub lifecycle: Lifecycle,
    /// The boundary the command is bound to (proposal 0007 section 8), `None` for one of an aggregate.
    pub boundary: Option<String>,
    /// The invariants that do not stop the command while they are broken already (proposal 0002).
    pub allowed_while_broken: Vec<String>,
}

impl Command {
    /// The first published event.
    pub fn primary_event(&self) -> Option<&str> {
        self.publishes.first().map(String::as_str)
    }
}

/// One state of a state machine.
#[derive(Debug, Clone, PartialEq)]
pub struct State {
    pub name: String,
    pub r#final: bool,
}

/// evolve: an event moves the machine to a state.
#[derive(Debug, Clone, PartialEq)]
pub struct Transition {
    pub event: String,
    pub to: String,
}

/// decide: a command is admissible from these states, optionally under a FEEL guard.
#[derive(Debug, Clone, PartialEq)]
pub struct Admit {
    pub command: String,
    pub from: Vec<String>,
    /// The FEEL predicate (proposal 0002), if any.
    pub when: Option<String>,
}

/// Aggregate lifecycle (proposal 0001): states, transitions (evolve) and admits (decide).
#[derive(Debug, Clone, PartialEq)]
pub struct StateMachine {
    pub name: String,
    pub bounded_context: String,
    pub aggregate: String,
    pub initial: String,
    pub states: Vec<State>,
    pub transitions: Vec<Transition>,
    pub admits: Vec<Admit>,
    /// Events that leave the machine where it is.
    pub neutral: Vec<String>,
}

impl StateMachine {
    /// Target state for an event, `None` when the event is state-neutral.
    pub fn transition_target(&self, event: &str) -> Option<&str> {
        self.transitions
            .iter()
            .find(|t| t.event == event)
            .map(|t| t.to.as_str())
    }

    pub fn admit_for(&self, command: &str) -> Option<&Admit> {
        self.admits.iter().find(|a| a.command == command)
    }

    /// The states a command is allowed in: its `from`, or every state that is not final.
    pub fn admitted_in(&self, command: &str) -> Vec<&str> {
        match self.admit_for(command) {
            Some(admit) if !admit.from.is_empty() => admit.from.iter().map(String::as_str).collect(),
            _ => self.states.iter().filter(|s| !s.r#final).map(|s| s.name.as_str()).collect(),
        }
    }

    pub fn state_names(&self) -> Vec<&str> {
        self.states.iter().map(|s| s.name.as_str()).collect()
    }
}

/// An event-sourced aggregate with its events, commands and optional state machine.
#[derive(Debug, Clone, PartialEq)]
pub struct Aggregate {
    pub name: String,
    pub domain: String,
    pub bounded_context: String,
    /// `identifiedBy.field`, `id` when absent.
    pub identity_field: String,
    pub state: Schema,
    pub events: Vec<Event>,
    pub commands: Vec<Command>,
    pub state_machine: Option<StateMachine>,
    pub invariants: Vec<NamedRule>,
    /// The free-standing events of a context and the commands bound to its boundaries (proposal 0007
    /// section 8). The unit has the name of the context, no state and no state machine.
    pub free: bool,
}

impl Aggregate {
    /// State fields excluding the identity field.
    pub fn non_identity_state(&self) -> Vec<&Field> {
        self.state
            .fields
            .iter()
            .filter(|f| f.name != self.identity_field)
            .collect()
    }

    pub fn event(&self, name: &str) -> Option<&Event> {
        self.events.iter().find(|e| e.name == name)
    }

    pub fn command(&self, name: &str) -> Option<&Command> {
        self.commands.iter().find(|c| c.name == name)
    }

    /// The first create event, else the first event.
    pub fn create_event(&self) -> Option<&Event> {
        self.events
            .iter()
            .find(|e| e.lifecycle == Lifecycle::Create)
            .or_else(|| self.events.first())
    }
}

/// One entry of a read model's `projections`: which event feeds it.
#[derive(Debug, Clone, PartialEq)]
pub struct Projection {
    /// The context of the event, the one of the read model when absent.
    pub bounded_context: String,
    /// The aggregate, or the name of the context for a free-standing event.
    pub aggregate: String,
    pub event: String,
    /// The prose rule, if any.
    pub rule: Option<String>,
}

/// A read model (projection target) of one bounded context.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadModel {
    pub name: String,
    pub domain: String,
    pub bounded_context: String,
    pub paradigm: Option<String>,
    /// The row schema (`schema`).
    pub columns: Schema,
    pub projections: Vec<Projection>,
    /// `metadata.annotations`.
    pub annotations: Map<String, Value>,
}

impl ReadModel {
    /// The column that addresses a row: the first one.
    pub fn key(&self) -> &str {
        self.columns.fields.first().map_or("id", |f| f.name.as_str())
    }

    pub fn projects_event(&self, event: &str) -> bool {
        self.projections.iter().any(|p| p.event == event)
    }

    pub fn annotation(&self, key: &str) -> Option<&str> {
        self.annotations.get(key).and_then(Value::as_str)
    }

    /// `paradigm: search-index` (proposal 0009).
    pub fn is_search_index(&self) -> bool {
        self.paradigm.as_deref() == Some("search-index")
    }
}

/// A named FEEL or prose rule: a query constraint, an invariant, an end condition.
#[derive(Debug, Clone, PartialEq)]
pub struct NamedRule {
    pub name: String,
    pub rule: String,
    /// Whether the rule is FEEL: by the config, the document or the prefix of the string. The others are prose.
    pub feel: bool,
}

/// A query over one read model.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    pub name: String,
    pub domain: String,
    pub bounded_context: String,
    pub read_model: String,
    pub parameters: Schema,
    /// `metadata.annotations`.
    pub annotations: Map<String, Value>,
    pub paradigm: Option<String>,
    /// `constraints[]` (proposal 0008 makes them FEEL selectors).
    pub constraints: Vec<NamedRule>,
    /// `result.type: array`: a list query (proposal 0008 section 1).
    pub is_list: bool,
    /// The raw `result`.
    pub result: Map<String, Value>,
    /// The rules of the document are FEEL, by the config or the annotation.
    pub feel: bool,
}

impl Query {
    pub fn annotation(&self, key: &str) -> Option<&str> {
        self.annotations.get(key).and_then(Value::as_str)
    }

    /// The query takes parameters, pages and answers `{ items, total }` as proposal 0008 says.
    pub fn is_feel(&self) -> bool {
        self.feel || self.constraints.iter().any(|c| c.feel)
    }
}

/// The document annotation that declares a document's rule strings FEEL (proposal 0002).
pub const LANG_ANNOTATION: &str = "esdm-extensions.io/lang";

/// One event a document points at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventRef {
    pub bounded_context: String,
    pub aggregate: String,
    pub event: String,
}

/// One command a document points at, of an aggregate or bound to a boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandRef {
    pub bounded_context: String,
    pub aggregate: String,
    pub command: String,
    pub boundary: Option<String>,
}

/// An `identifiedBy` entry of a dynamic consistency boundary.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundaryKey {
    pub name: String,
    /// `command-payload`, `static` or `generated`.
    pub source: String,
    pub field: Option<String>,
    pub value: Option<Value>,
    pub generator: Option<String>,
}

/// A `consults` entry: an event type and the FEEL selector of one instance (proposal 0007).
#[derive(Debug, Clone, PartialEq)]
pub struct Consult {
    pub event: EventRef,
    pub criteria: String,
}

/// A dynamic consistency boundary (proposal 0007).
#[derive(Debug, Clone, PartialEq)]
pub struct Boundary {
    pub name: String,
    pub bounded_context: String,
    /// The rule strings are FEEL (annotation or a `feel:` prefix).
    pub feel: bool,
    pub keys: Vec<BoundaryKey>,
    pub consults: Vec<Consult>,
    pub invariants: Vec<NamedRule>,
}

/// What starts a reaction of a process manager.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Trigger {
    Event(EventRef),
    Timer(String),
}

/// A process-manager timer: `after` a calendar delay, or `at` a state property.
#[derive(Debug, Clone, PartialEq)]
pub struct Timer {
    pub name: String,
    /// `(value, unit)`, the unit as the core spells it (`seconds`, `days`, `weeks`, ...).
    pub after: Option<(i64, String)>,
    pub at: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Reaction {
    pub when: Trigger,
    pub rule: String,
    pub set_timers: Vec<String>,
    pub cancel_timers: Vec<String>,
    pub emits: Vec<CommandRef>,
}

/// A process manager (proposal 0006).
#[derive(Debug, Clone, PartialEq)]
pub struct ProcessManager {
    pub name: String,
    pub feel: bool,
    pub delivery_guarantee: String,
    pub idempotency_owner: String,
    /// `correlatedBy.field` (source `event-field`).
    pub correlation_field: String,
    pub correlation_source: String,
    pub state: Schema,
    pub starts_when: Vec<EventRef>,
    pub ends_when: Vec<NamedRule>,
    pub timers: Vec<Timer>,
    pub reactions: Vec<Reaction>,
}

/// A catalog `external-system` (core, proposal 0010 section 1).
#[derive(Debug, Clone, PartialEq)]
pub struct ExternalSystem {
    pub name: String,
    /// `inbound`, `outbound` or `bidirectional`.
    pub direction: String,
    pub category: Option<String>,
    pub capabilities: Vec<String>,
}

impl ExternalSystem {
    pub fn allows_outbound(&self) -> bool {
        matches!(self.direction.as_str(), "outbound" | "bidirectional")
    }

    pub fn allows_inbound(&self) -> bool {
        matches!(self.direction.as_str(), "inbound" | "bidirectional")
    }
}

/// A side effect of an event handler.
#[derive(Debug, Clone, PartialEq)]
pub struct SideEffect {
    pub kind: String,
    pub external_system: Option<String>,
    pub rule: Option<String>,
}

/// An `event-handler`: events in, side effects out.
#[derive(Debug, Clone, PartialEq)]
pub struct EventHandler {
    pub name: String,
    pub delivery_guarantee: String,
    pub handles: Vec<EventRef>,
    pub side_effects: Vec<SideEffect>,
    pub constraints: Vec<NamedRule>,
}

/// A bounded context with its aggregates, read models and queries.
#[derive(Debug, Clone, PartialEq)]
pub struct BoundedContext {
    pub name: String,
    pub domain: String,
    pub aggregates: Vec<Aggregate>,
    pub read_models: Vec<ReadModel>,
    pub queries: Vec<Query>,
}

impl BoundedContext {
    pub(crate) fn new(name: &str, domain: &str) -> BoundedContext {
        BoundedContext {
            name: name.to_string(),
            domain: domain.to_string(),
            aggregates: Vec::new(),
            read_models: Vec::new(),
            queries: Vec::new(),
        }
    }

    pub fn read_model(&self, name: &str) -> Option<&ReadModel> {
        self.read_models.iter().find(|r| r.name == name)
    }

    pub fn aggregate(&self, name: &str) -> Option<&Aggregate> {
        self.aggregates.iter().find(|a| a.name == name)
    }
}

/// A policy: every event in `handles` sends every command in `emits` (proposal 0005).
#[derive(Debug, Clone, PartialEq)]
pub struct Policy {
    pub name: String,
    pub domain: String,
    pub handles: Vec<EventRef>,
    pub emits: Vec<CommandRef>,
    /// The raw mapping, from the config or the annotation; empty means the default convention.
    pub mapping: String,
    pub constraints: Vec<NamedRule>,
}

/// One event with concrete data, in a scenario's given or then.
#[derive(Debug, Clone, PartialEq)]
pub struct EventExample {
    pub event: String,
    pub data: Map<String, Value>,
}

/// A Given-When-Then scenario: replay `given`, run the `when` command, expect events or a rejection.
#[derive(Debug, Clone, PartialEq)]
pub struct Scenario {
    pub name: String,
    pub given: Vec<EventExample>,
    pub command_name: String,
    pub command_data: Map<String, Value>,
    pub then_events: Vec<EventExample>,
    /// The invariant the rejection names, or the reason of an older model, `rejected` without both.
    pub rejection_reason: Option<String>,
}

impl Scenario {
    pub fn is_rejection(&self) -> bool {
        self.rejection_reason.is_some()
    }
}

/// A GWT `feature` document (aggregate variant): scenarios about one aggregate, resolved by name.
#[derive(Debug, Clone, PartialEq)]
pub struct Feature {
    pub name: String,
    pub domain: String,
    pub bounded_context: String,
    pub aggregate: String,
    pub scenarios: Vec<Scenario>,
}

/// The whole resolved model.
#[derive(Debug, Clone, PartialEq)]
pub struct Model {
    pub domain: String,
    pub bounded_contexts: Vec<BoundedContext>,
    pub features: Vec<Feature>,
    pub policies: Vec<Policy>,
    pub boundaries: Vec<Boundary>,
    pub process_managers: Vec<ProcessManager>,
    pub external_systems: Vec<ExternalSystem>,
    pub event_handlers: Vec<EventHandler>,
    /// What the factory found while it resolved the documents.
    pub findings: Findings,
}

impl Model {
    pub fn aggregate(&self, bounded_context: &str, name: &str) -> Option<&Aggregate> {
        self.bounded_context(bounded_context)?.aggregate(name)
    }

    pub fn bounded_context(&self, name: &str) -> Option<&BoundedContext> {
        self.bounded_contexts.iter().find(|c| c.name == name)
    }

    pub fn event(&self, r: &EventRef) -> Option<&Event> {
        self.aggregate(&r.bounded_context, &r.aggregate)?.event(&r.event)
    }

    pub fn command(&self, r: &CommandRef) -> Option<&Command> {
        self.aggregate(&r.bounded_context, &r.aggregate)?.commands.iter().find(|c| c.name == r.command && c.boundary == r.boundary)
    }

    /// Every aggregate across all contexts, in context order.
    pub fn aggregates(&self) -> Vec<&Aggregate> {
        self.bounded_contexts
            .iter()
            .flat_map(|c| c.aggregates.iter())
            .collect()
    }
}
