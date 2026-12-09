use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value};

use crate::error::ModelError;
use crate::js::{self, list, record};
use crate::loader::RawDocument;
use crate::types::*;

const LIFECYCLE_ANNOTATION: &str = "esdm-extensions.io/lifecycle";
const MAPPING_ANNOTATION: &str = "esdm-extensions.io/mapping";
const TYPE_ANNOTATION: &str = "cloudevents.type";

/// Bounded contexts in first-seen order, looked up by name.
struct Contexts {
    domain: String,
    list: Vec<BoundedContext>,
    index: HashMap<String, usize>,
}

impl Contexts {
    fn declare(&mut self, name: &str) {
        let fresh = BoundedContext::new(name, &self.domain);
        match self.index.get(name) {
            Some(&i) => self.list[i] = fresh,
            None => {
                self.index.insert(name.to_string(), self.list.len());
                self.list.push(fresh);
            }
        }
    }

    fn get(&mut self, name: &str) -> usize {
        if let Some(&i) = self.index.get(name) {
            return i;
        }
        self.index.insert(name.to_string(), self.list.len());
        self.list.push(BoundedContext::new(name, &self.domain));
        self.list.len() - 1
    }
}

const ALLOWED_ANNOTATION: &str = "esdm-extensions.io/allowed-while-broken";
const NAMESPACE: &str = "esdm-extensions.io/";

/// Kinds that carry no behaviour a generated app could have.
const DESCRIPTIVE: &[&str] = &["subdomain", "context-mapping", "entity", "value-object", "domain-service", "actor", "story"];
const COMPILED: &[&str] = &[
    "domain",
    "bounded-context",
    "aggregate",
    "event",
    "command",
    "state-machine",
    "read-model",
    "query",
    "feature",
    "policy",
    "dynamic-consistency-boundary",
    "process-manager",
    "external-system",
    "event-handler",
];

/// Rules that no generator compiles (proposal 0002), by kind.
const NOT_COMPILED: &[(&str, &[&str])] = &[
    ("command", &["constraints"]),
    ("value-object", &["invariants", "constraints"]),
    ("entity", &["invariants", "constraints"]),
    ("domain-service", &["rules"]),
    ("process-manager", &["invariants", "constraints"]),
];

/// The kinds an annotation of the namespace is read on; an empty list is every kind.
fn annotated_kinds(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "lang" | "mapping" => &[],
        "lifecycle" => &["command", "event"],
        "allowed-while-broken" => &["command"],
        "facets" => &["query"],
        "search-fields" | "geo-point" | "search-prefix" | "search-typos" | "search-second-spelling" | "search-synonyms"
        | "search-stemming" | "search-prefixes" => &["read-model"],
        _ => return None,
    })
}

/// What the generator config adds to the documents.
#[derive(Debug, Clone, Default)]
pub struct ModelOptions {
    /// `options.rules.lang` (proposal 0002).
    pub lang: Option<Value>,
    /// `options.reactions` (proposal 0005): the mapping of a policy by its name.
    pub reactions: Map<String, Value>,
}

/// The documents by kind, each with the rules on it that the config and its annotation decide.
struct Reader {
    project_feel: bool,
}

impl Reader {
    /// Whether the whole document is FEEL: by the config of the project or by its annotation.
    fn declared(&self, document: &RawDocument) -> bool {
        self.project_feel || annotation(document, LANG_ANNOTATION).as_deref() == Some("feel")
    }

    fn rules(&self, document: &RawDocument, key: &str, field: &str) -> Vec<NamedRule> {
        let declared = self.declared(document);
        list(document.get(key))
            .iter()
            .map(|raw| {
                let raw = record(Some(raw));
                let rule = js::string_or(raw.get(field), "");
                NamedRule {
                    name: js::string_or(raw.get("name"), ""),
                    rule: without_prefix(&rule).to_owned(),
                    feel: declared || has_prefix(&rule),
                }
            })
            .collect()
    }

    /// Process managers and boundaries are compiled as a whole: half a rule set is none, so a mix is an error.
    fn is_compiled(&self, document: &RawDocument, strings: &[(&str, &str)], findings: &mut Findings) -> bool {
        if self.declared(document) {
            return true;
        }
        let marked: Vec<bool> = strings
            .iter()
            .flat_map(|(key, field)| {
                list(document.get(*key)).iter().map(|raw| has_prefix(&js::string_or(record(Some(raw)).get(*field), ""))).collect::<Vec<_>>()
            })
            .collect();
        if !marked.contains(&true) {
            return false;
        }
        if marked.contains(&false) {
            findings.errors.push(format!("0002 E6: {}: some rules have the prefix \"feel: \" and some have not", title(document)));
        }
        true
    }
}

/// `<kind> "<name>"`, as findings name a document.
fn title(document: &RawDocument) -> String {
    format!("{} \"{}\"", js::string_or(document.get("kind"), ""), js::string(document.get("name")))
}

/// Groups the documents by kind and judges what can be said of each alone.
fn by_kind<'a>(documents: &'a [RawDocument], reader: &Reader, findings: &mut Findings) -> HashMap<String, Vec<&'a RawDocument>> {
    let mut kinds: HashMap<String, Vec<&RawDocument>> = HashMap::new();
    let mut documented: HashSet<String> = HashSet::new();
    for document in documents {
        let kind = js::string_or(document.get("kind"), "");
        let scope = record(document.get("scope"));
        let at = title(document);
        let identity = serde_json::json!([kind, scope.get("boundedContext"), scope.get("aggregate"), document.get("name")]).to_string();
        // Two domains have an error of their own.
        if !documented.insert(identity) && !kind.is_empty() && kind != "domain" {
            findings.errors.push(format!("core: {at}: the model has this document twice"));
            continue;
        }
        if let Some(lang) = annotation(document, LANG_ANNOTATION).filter(|l| l != "feel") {
            findings.errors.push(format!("0002 E5: {at}: \"{lang}\" is not a known language, only \"feel\" is"));
        }
        for name in annotations(document).keys().filter(|n| n.starts_with(NAMESPACE)) {
            let read = annotated_kinds(&name[NAMESPACE.len()..]).is_some_and(|kinds| kinds.is_empty() || kinds.contains(&kind.as_str()));
            if !read {
                findings.warnings.push(format!("0002 W3: {at}: the annotation \"{name}\" means nothing here"));
            }
        }
        if !COMPILED.contains(&kind.as_str()) {
            if js::string_or(document.get("apiVersion"), "").contains("/state-machine/") {
                findings.errors.push(format!("0001 E10: {at}: the kind is not state-machine"));
            } else if !DESCRIPTIVE.contains(&kind.as_str()) {
                findings.warnings.push(format!("0002 W2: {at}: the kind is not known, the document is not compiled"));
            }
        }
        for key in NOT_COMPILED.iter().filter(|(on, _)| *on == kind).flat_map(|(_, keys)| *keys) {
            for rule in reader.rules(document, key, "rule").iter().filter(|r| r.feel) {
                findings.warnings.push(format!("0002 W2: {at}: {key} \"{}\" is FEEL and is not compiled", rule.name));
            }
        }
        kinds.entry(kind).or_default().push(document);
    }
    kinds
}

fn single_domain(documents: &[&RawDocument]) -> Result<String, ModelError> {
    match documents {
        [] => Err(ModelError::NoDomain),
        [one] => Ok(js::string(one.get("name"))),
        more => Err(ModelError::SeveralDomains(more.iter().map(|d| js::string(d.get("name"))).collect())),
    }
}

/// Aggregates by `context/aggregate`, with the free units of the contexts (proposal 0007 section 8).
struct Units<'a> {
    contexts: &'a mut Contexts,
    index: &'a mut Vec<(String, (usize, usize))>,
}

impl Units<'_> {
    fn find(&self, context: &str, name: &str) -> Option<(usize, usize)> {
        let key = format!("{context}/{name}");
        self.index.iter().find(|(k, _)| *k == key).map(|(_, at)| *at)
    }

    fn at(&self, (c, a): (usize, usize)) -> &Aggregate {
        &self.contexts.list[c].aggregates[a]
    }

    fn add(&mut self, context: &str, aggregate: Aggregate) -> (usize, usize) {
        let c = self.contexts.get(context);
        let aggregates = &mut self.contexts.list[c].aggregates;
        let key = format!("{context}/{}", aggregate.name);
        aggregates.push(aggregate);
        let at = (c, aggregates.len() - 1);
        self.index.push((key, at));
        at
    }

    /// The unit of the free-standing events and bound commands of a context.
    fn free(&mut self, context: &str, at: &str, domain: &str, findings: &mut Findings) -> Option<(usize, usize)> {
        let namesake = self.index.iter().map(|(_, at)| self.at(*at)).find(|a| !a.free && a.name == context);
        if let Some(namesake) = namesake {
            findings.errors.push(format!(
                "0007 E10: {at}: the context \"{context}\" has the name of an aggregate of \"{}\", so the streams would meet",
                namesake.bounded_context
            ));
            return None;
        }
        if let Some(found) = self.find(context, context) {
            return Some(found);
        }
        let unit = Aggregate {
            name: context.to_owned(),
            domain: domain.to_owned(),
            bounded_context: context.to_owned(),
            identity_field: "id".to_owned(),
            state: Schema::default(),
            events: Vec::new(),
            commands: Vec::new(),
            state_machine: None,
            invariants: Vec::new(),
            free: true,
        };
        Some(self.add(context, unit))
    }

    /// Where an event or a command belongs.
    fn of(&mut self, document: &RawDocument, command: bool, domain: &str, findings: &mut Findings) -> Option<(usize, usize)> {
        let scope = record(document.get("scope"));
        let (context, at) = (scope_context(document), title(document));
        let Some(name) = js::string_or_none(scope.get("aggregate")) else {
            if !command || scope.get("dynamicConsistencyBoundary").is_some_and(|b| !b.is_null()) {
                return self.free(&context, &at, domain, findings);
            }
            findings.errors.push(format!("0007 E7: {at}: the scope names neither an aggregate nor a boundary"));
            return None;
        };
        let found = self.find(&context, &name).filter(|at| !self.at(*at).free);
        if found.is_none() {
            findings.errors.push(format!("core: {at}: the aggregate \"{name}\" does not exist in \"{context}\""));
        }
        found
    }
}

/// Turns raw ESDM documents into a resolved [`Model`]: groups by kind, builds typed nodes and
/// wires every cross-reference. Knows nothing about any target framework.
///
/// A wrong reference is a finding of the model and the rest is resolved, so one error hides no other.
pub fn create_model(documents: &[RawDocument], options: &ModelOptions) -> Result<Model, ModelError> {
    let mut findings = Findings::default();
    let lang = options.lang.as_ref().filter(|l| !l.is_null());
    let reader = Reader { project_feel: lang.and_then(Value::as_str) == Some("feel") };
    if let Some(lang) = lang.filter(|_| !reader.project_feel) {
        findings.errors.push(format!("0002 E5: options.rules.lang: \"{}\" is not a known language, only \"feel\" is", js::string(Some(lang))));
    }
    let kinds = by_kind(documents, &reader, &mut findings);
    let kind = |name: &str| kinds.get(name).cloned().unwrap_or_default();
    let domain = single_domain(&kind("domain"))?;

    let mut contexts = Contexts {
        domain: domain.clone(),
        list: Vec::new(),
        index: HashMap::new(),
    };
    for document in kind("bounded-context") {
        contexts.declare(&js::string(document.get("name")));
    }

    let mut index = Vec::new();
    let mut units = Units { contexts: &mut contexts, index: &mut index };
    let rejected = rejected_by(&kind("feature"));
    for document in kind("aggregate") {
        let context_name = scope_context(document);
        let identity_field = js::string_or(record(document.get("identifiedBy")).get("field"), "id");
        let state = Schema::from_raw(&record(document.get("state"))).with_identity(&identity_field);
        let name = js::string(document.get("name"));
        if let Some(namesake) = units.index.iter().map(|(_, at)| units.at(*at)).find(|a| a.name == name) {
            findings.errors.push(format!(
                "core: aggregate \"{name}\": the contexts \"{}\" and \"{context_name}\" both have it, and event types and subjects name no context, so the streams would meet",
                namesake.bounded_context
            ));
        }
        // One in prose that a scenario proves is enforced elsewhere, such as by the state machine.
        let mut invariants = reader.rules(document, "invariants", "rule");
        invariants.retain(|rule| rule.feel || !rejected.contains(&(name.clone(), rule.name.clone())));
        let aggregate = Aggregate {
            name,
            domain: domain.clone(),
            bounded_context: context_name.clone(),
            identity_field,
            state,
            events: Vec::new(),
            commands: Vec::new(),
            state_machine: None,
            invariants,
            free: false,
        };
        units.add(&context_name, aggregate);
    }

    // Commands first: they tell which events are create or delete.
    let raw_commands = kind("command");
    let published = publishers(&raw_commands)?;
    for document in kind("event") {
        let Some(at) = units.of(document, false, &domain, &mut findings) else { continue };
        let unit = units.at(at);
        let name = js::string(document.get("name"));
        let key = format!("{}/{}/{name}", unit.bounded_context, unit.name);
        let published = published.get(&key).map_or(&[][..], Vec::as_slice);
        let lifecycle = match annotation(document, LIFECYCLE_ANNOTATION) {
            Some(annotated) => lifecycle_from_name(&name, Some(&annotated))?,
            None if unit.free => Lifecycle::Create,
            None => {
                let own = published.first().map_or(Lifecycle::Mutate, |(_, l)| *l);
                if let Some((other, differs)) = published.iter().find(|(_, l)| *l != own) {
                    findings.errors.push(format!(
                        "core: event \"{name}\": \"{}\" publishes it as {own}, \"{other}\" as {differs}; the annotation \"{LIFECYCLE_ANNOTATION}\" on the event decides",
                        published[0].0
                    ));
                }
                own
            }
        };
        let data = Schema::from_raw(&record(document.get("data")));
        let event = Event {
            r#type: annotation(document, TYPE_ANNOTATION).unwrap_or_else(|| format!("{domain}.{}.{name}", unit.name)),
            name,
            domain: domain.clone(),
            bounded_context: unit.bounded_context.clone(),
            aggregate: unit.name.clone(),
            data: if unit.free { data } else { data.with_identity(&unit.identity_field) },
            lifecycle,
        };
        units.contexts.list[at.0].aggregates[at.1].events.push(event);
    }
    event_types(&units, &mut findings);

    for document in &raw_commands {
        let Some(at) = units.of(document, true, &domain, &mut findings) else { continue };
        let command = command(document, units.at(at), &domain, &mut findings)?;
        let namesake = units.index.iter().map(|(_, at)| units.at(*at)).any(|a| a.bounded_context == command.bounded_context && a.command(&command.name).is_some());
        if namesake {
            findings.errors.push(format!("core: command \"{}\": \"{}\" has a second command of this name", command.name, command.bounded_context));
        }
        units.contexts.list[at.0].aggregates[at.1].commands.push(command);
    }

    for document in kind("state-machine") {
        attach_state_machine(document, &mut units, &mut findings);
    }

    let free: HashSet<String> = contexts.list.iter().filter(|c| c.aggregates.iter().any(|a| a.free)).map(|c| c.name.clone()).collect();

    for document in kind("read-model") {
        let context_name = scope_context(document);
        let name = js::string(document.get("name"));
        if let Some(other) = contexts.list.iter().find(|c| c.name != context_name && c.read_model(&name).is_some()) {
            findings.errors.push(format!("core: read model \"{name}\": the contexts \"{}\" and \"{context_name}\" both have it", other.name));
        }
        let projections = list(document.get("projections"))
            .iter()
            .map(|projection| {
                let raw = record(Some(projection));
                let producer = js::string_or(raw.get("boundedContext"), &context_name);
                Projection {
                    aggregate: js::string_or(raw.get("aggregate"), &producer),
                    bounded_context: producer,
                    event: js::string_or(raw.get("event"), ""),
                    rule: js::string_or_none(raw.get("rule")),
                }
            })
            .collect();
        let read_model = ReadModel {
            name,
            domain: domain.clone(),
            bounded_context: context_name.clone(),
            paradigm: js::string_or_none(document.get("paradigm")),
            columns: Schema::from_raw(&record(document.get("schema"))),
            projections,
            annotations: annotations(document),
        };
        let c = contexts.get(&context_name);
        contexts.list[c].read_models.push(read_model);
    }

    for document in kind("query") {
        let context_name = scope_context(document);
        let result = record(document.get("result"));
        let query = Query {
            name: js::string(document.get("name")),
            domain: domain.clone(),
            bounded_context: context_name.clone(),
            read_model: js::string_or(document.get("readModel"), ""),
            parameters: Schema::from_raw(&record(document.get("parameters"))),
            annotations: annotations(document),
            paradigm: js::string_or_none(document.get("paradigm")),
            constraints: reader.rules(document, "constraints", "rule"),
            is_list: result.get("type").and_then(Value::as_str) == Some("array"),
            result,
            feel: reader.declared(document),
        };
        let c = contexts.get(&context_name);
        contexts.list[c].queries.push(query);
    }

    let refs = Refs { free };
    misplaced_mappings(&kinds, documents, options, &mut findings);
    for document in kind("feature").iter().filter(|d| !record(d.get("scope")).contains_key("aggregate")) {
        findings.warnings.push(format!("core: {}: only a feature of an aggregate becomes a test, the document is not compiled", title(document)));
    }
    let boundary_documents = kind("dynamic-consistency-boundary");
    for (i, document) in boundary_documents.iter().enumerate() {
        let (name, context) = (js::string(document.get("name")), scope_context(document));
        if let Some(other) = boundary_documents[..i].iter().find(|d| js::string(d.get("name")) == name && scope_context(d) != context) {
            findings.errors.push(format!("core: boundary \"{name}\": the contexts \"{}\" and \"{context}\" both have it", scope_context(other)));
        }
    }

    Ok(Model {
        features: parse_features(&kind("feature"), &domain),
        policies: kind("policy").iter().map(|d| policy(d, &domain, &reader, &refs, options)).collect(),
        boundaries: boundary_documents.iter().map(|d| boundary(d, &reader, &refs, &mut findings)).collect(),
        process_managers: kind("process-manager").iter().map(|d| process_manager(d, &reader, &refs, &mut findings)).collect(),
        external_systems: kind("external-system").iter().map(|d| external_system(d)).collect(),
        event_handlers: kind("event-handler").iter().map(|d| event_handler(d, &reader, &refs)).collect(),
        domain,
        bounded_contexts: contexts.list,
        findings,
    })
}

/// Which commands publish an event, by `context/aggregate/event`, and the lifecycle each gives it.
fn publishers(commands: &[&RawDocument]) -> Result<HashMap<String, Vec<(String, Lifecycle)>>, ModelError> {
    let mut published: HashMap<String, Vec<(String, Lifecycle)>> = HashMap::new();
    for document in commands {
        let lifecycle = command_lifecycle(document)?;
        let names = strings(document.get("publishes"));
        for (i, name) in names.iter().enumerate() {
            // Of several events the first creates and the last deletes; the others change what is there.
            let own = match lifecycle {
                Lifecycle::Create if i > 0 => Lifecycle::Mutate,
                Lifecycle::Delete if i + 1 < names.len() => Lifecycle::Mutate,
                own => own,
            };
            let key = format!("{}/{}/{name}", scope_context(document), scope_aggregate(document));
            published.entry(key).or_default().push((js::string(document.get("name")), own));
        }
    }
    Ok(published)
}

/// Two events of one type would be one in the store.
fn event_types(units: &Units<'_>, findings: &mut Findings) {
    let mut typed: Vec<&Event> = Vec::new();
    for event in units.index.iter().flat_map(|(_, at)| &units.at(*at).events) {
        match typed.iter().find(|e| e.r#type == event.r#type) {
            // The same event of an aggregate that stands in two contexts has the error of the aggregate.
            Some(other) if other.aggregate == event.aggregate && other.name == event.name => {}
            Some(other) => findings.errors.push(format!("core: event \"{}\": \"{}\" has the type \"{}\" too", event.name, other.name, event.r#type)),
            None => typed.push(event),
        }
    }
}

fn command(document: &RawDocument, unit: &Aggregate, domain: &str, findings: &mut Findings) -> Result<Command, ModelError> {
    let name = js::string(document.get("name"));
    let publishes = strings(document.get("publishes"));
    for event in publishes.iter().filter(|e| unit.event(e).is_none()) {
        findings.errors.push(if unit.free {
            format!("0007 E7: command \"{name}\": \"{event}\" is not a free-standing event of \"{}\"", unit.name)
        } else {
            format!("core: command \"{name}\": \"{event}\" is not an event of the aggregate \"{}\"", unit.name)
        });
    }
    if publishes.is_empty() {
        findings.errors.push(format!("core: command \"{name}\": it publishes no event, so it would do nothing"));
    }
    let lifecycle = if unit.free { Lifecycle::Create } else { command_lifecycle(document)? };
    let data = Schema::from_raw(&record(document.get("data")));
    if lifecycle != Lifecycle::Create && !data.has(&unit.identity_field) {
        findings.errors.push(format!(
            "core: command \"{name}\": its lifecycle is {lifecycle} and it has no \"{}\", so it names no {}",
            unit.identity_field, unit.name
        ));
    }
    Ok(Command {
        name,
        domain: domain.to_owned(),
        bounded_context: unit.bounded_context.clone(),
        aggregate: unit.name.clone(),
        data,
        publishes,
        lifecycle,
        boundary: if unit.free { js::string_or_none(record(document.get("scope")).get("dynamicConsistencyBoundary")) } else { None },
        allowed_while_broken: annotation(document, ALLOWED_ANNOTATION).map_or_else(Vec::new, |a| a.split(',').map(|n| n.trim().to_owned()).collect()),
    })
}

/// A mapping belongs to a policy of the model (proposal 0005).
fn misplaced_mappings(kinds: &HashMap<String, Vec<&RawDocument>>, documents: &[RawDocument], options: &ModelOptions, findings: &mut Findings) {
    for (name, mapping) in &options.reactions {
        let known = kinds.get("policy").is_some_and(|p| p.iter().any(|d| js::string(d.get("name")) == *name));
        if !known {
            findings.errors.push(format!("0005 E7: options.reactions: \"{name}\" is not a policy of the model"));
        } else if !mapping.is_string() {
            findings.errors.push(format!("0005 E4: policy \"{name}\": the mapping in options.reactions is not a text"));
        }
    }
    for document in documents.iter().filter(|d| d.get("kind").and_then(Value::as_str) != Some("policy")) {
        if annotation(document, MAPPING_ANNOTATION).is_some() {
            findings.errors.push(format!("0005 E6: {}: a mapping belongs to a policy only", title(document)));
        }
    }
}

const MACHINE_KEYS: &[&str] =
    &["apiVersion", "kind", "name", "description", "metadata", "scope", "initial", "states", "transitions", "admits", "neutral"];

/// Resolves a state-machine document (proposal 0001); what it cannot attach is an error, never a skipped document.
fn attach_state_machine(document: &RawDocument, units: &mut Units<'_>, findings: &mut Findings) {
    let name = js::string_or(document.get("name"), "");
    let (context, aggregate) = (scope_context(document), scope_aggregate(document));
    let mut fail = |code: &str, message: String| findings.errors.push(format!("0001 {code}: state machine \"{name}\": {message}"));
    let mut unknown = |place: &str, raw: &Map<String, Value>, keys: &[&str]| {
        for key in raw.keys().filter(|k| !keys.contains(&k.as_str())) {
            fail("E10", format!("{place} has the unknown key \"{key}\""));
        }
    };
    unknown("the document", document, MACHINE_KEYS);
    unknown("scope", &record(document.get("scope")), &["domain", "boundedContext", "aggregate"]);
    let parts: [(&str, &[&str]); 3] = [
        ("states", &["name", "final", "description"]),
        ("transitions", &["on", "to", "description"]),
        ("admits", &["command", "from", "when", "description"]),
    ];
    for (part, keys) in parts {
        for (i, raw) in list(document.get(part)).iter().enumerate() {
            unknown(&format!("{part}[{i}]"), &record(Some(raw)), keys);
        }
    }
    for (i, raw) in list(document.get("admits")).iter().enumerate() {
        let admit = record(Some(raw));
        if list(admit.get("from")).is_empty() {
            fail("E7", format!("admits[{i}] \"{}\" has no \"from\"", js::string(admit.get("command"))));
        }
    }
    let Some((c, a)) = units.find(&context, &aggregate).filter(|at| !units.at(*at).free) else {
        fail("E1", format!("the aggregate \"{aggregate}\" does not exist in the context \"{context}\""));
        return;
    };
    let target = &mut units.contexts.list[c].aggregates[a].state_machine;
    if let Some(other) = target {
        fail("E9", format!("the aggregate \"{aggregate}\" has the state machine \"{}\" already", other.name));
        return;
    }
    *target = Some(state_machine(document));
}

/// Where a reference without an aggregate leads: the free unit of the context, if it has one.
struct Refs {
    free: HashSet<String>,
}

impl Refs {
    fn unit(&self, raw: &Map<String, Value>, context: &str) -> String {
        js::string_or(raw.get("aggregate"), if self.free.contains(context) { context } else { "" })
    }

    fn event(&self, raw: &Map<String, Value>) -> EventRef {
        let bounded_context = js::string_or(raw.get("boundedContext"), "default");
        EventRef { aggregate: self.unit(raw, &bounded_context), bounded_context, event: js::string_or(raw.get("event"), "") }
    }

    fn command(&self, raw: &Map<String, Value>) -> CommandRef {
        let bounded_context = js::string_or(raw.get("boundedContext"), "default");
        CommandRef {
            aggregate: self.unit(raw, &bounded_context),
            bounded_context,
            command: js::string_or(raw.get("command"), ""),
            boundary: js::string_or_none(raw.get("dynamicConsistencyBoundary")),
        }
    }

    fn events(&self, raw: Option<&Value>) -> Vec<EventRef> {
        list(raw).iter().map(|e| self.event(&record(Some(e)))).collect()
    }

    fn commands(&self, raw: Option<&Value>) -> Vec<CommandRef> {
        list(raw).iter().map(|c| self.command(&record(Some(c)))).collect()
    }
}

fn policy(document: &RawDocument, domain: &str, reader: &Reader, refs: &Refs, options: &ModelOptions) -> Policy {
    let name = js::string(document.get("name"));
    let configured = options.reactions.get(&name).and_then(Value::as_str).map(str::to_owned);
    Policy {
        domain: domain.to_owned(),
        handles: refs.events(document.get("handles")),
        emits: refs.commands(document.get("emits")),
        mapping: configured.or_else(|| annotation(document, MAPPING_ANNOTATION)).unwrap_or_default(),
        constraints: reader.rules(document, "constraints", "rule"),
        name,
    }
}

fn state_machine(document: &RawDocument) -> StateMachine {
    let states = list(document.get("states"))
        .iter()
        .map(|state| {
            let raw = record(Some(state));
            State {
                name: js::string_or(raw.get("name"), ""),
                r#final: raw.get("final") == Some(&Value::Bool(true)),
            }
        })
        .collect();
    let transitions = list(document.get("transitions"))
        .iter()
        .map(|transition| {
            let raw = record(Some(transition));
            Transition {
                event: js::string_or(raw.get("on"), ""),
                to: js::string_or(raw.get("to"), ""),
            }
        })
        .collect();
    let admits = list(document.get("admits"))
        .iter()
        .map(|admit| {
            let raw = record(Some(admit));
            Admit {
                command: js::string_or(raw.get("command"), ""),
                from: list(raw.get("from"))
                    .iter()
                    .map(|s| js::string(Some(s)))
                    .collect(),
                when: js::string_or_none(raw.get("when")).map(|w| without_prefix(&w).to_owned()),
            }
        })
        .collect();

    StateMachine {
        name: js::string_or(document.get("name"), ""),
        bounded_context: scope_context(document),
        aggregate: scope_aggregate(document),
        initial: js::string_or(document.get("initial"), ""),
        states,
        transitions,
        admits,
        neutral: strings(document.get("neutral")),
    }
}

/// The invariant a rejection names (ESDM 0.15), or the reason of an older model; None without a rejection.
fn rejection(then: &RawDocument) -> Option<String> {
    let raw = then.contains_key("rejection").then(|| record(then.get("rejection")))?;
    Some(js::string_or(raw.get("invariant").or_else(|| raw.get("reason")), "rejected"))
}

/// The invariants that rejections name, each with its aggregate.
fn rejected_by(features: &[&RawDocument]) -> HashSet<(String, String)> {
    let named = |document: &&RawDocument| {
        let aggregate = js::string_or(record(document.get("scope")).get("aggregate"), "");
        let scenarios = list(document.get("scenarios"));
        scenarios.iter().filter_map(|raw| rejection(&record(record(Some(raw)).get("then")))).map(|name| (aggregate.clone(), name)).collect::<Vec<_>>()
    };
    features.iter().flat_map(named).collect()
}

fn parse_features(documents: &[&RawDocument], domain: &str) -> Vec<Feature> {
    let mut features = Vec::new();
    for document in documents {
        let scope = record(document.get("scope"));
        // Only the aggregate variant is supported.
        if !scope.contains_key("aggregate") {
            continue;
        }

        let scenarios = list(document.get("scenarios"))
            .iter()
            .map(|raw| {
                let scenario = record(Some(raw));
                let when = record(scenario.get("when"));
                let then = record(scenario.get("then"));
                Scenario {
                    name: js::string_or(scenario.get("name"), ""),
                    given: parse_examples(scenario.get("given")),
                    command_name: js::string_or(when.get("command"), ""),
                    command_data: record(when.get("data")),
                    then_events: parse_examples(then.get("events")),
                    rejection_reason: rejection(&then),
                }
            })
            .collect();

        features.push(Feature {
            name: js::string(document.get("name")),
            domain: domain.to_string(),
            bounded_context: js::string_or(scope.get("boundedContext"), "default"),
            aggregate: js::string(scope.get("aggregate")),
            scenarios,
        });
    }

    features
}

fn parse_examples(raw: Option<&Value>) -> Vec<EventExample> {
    list(raw)
        .iter()
        .map(|entry| {
            let example = record(Some(entry));
            EventExample {
                event: js::string_or(example.get("event"), ""),
                data: record(example.get("data")),
            }
        })
        .collect()
}

fn command_lifecycle(document: &RawDocument) -> Result<Lifecycle, ModelError> {
    let name = js::string(document.get("name"));
    lifecycle_from_name(&name, annotation(document, LIFECYCLE_ANNOTATION).as_deref())
}

fn scope_context(document: &RawDocument) -> String {
    js::string_or(
        record(document.get("scope")).get("boundedContext"),
        "default",
    )
}

fn scope_aggregate(document: &RawDocument) -> String {
    js::string_or(record(document.get("scope")).get("aggregate"), "")
}

fn annotation(document: &RawDocument, key: &str) -> Option<String> {
    js::string_or_none(annotations(document).get(key))
}

fn annotations(document: &RawDocument) -> Map<String, Value> {
    record(record(document.get("metadata")).get("annotations"))
}

/// Whether one rule of a document that is not declared as FEEL has the prefix `feel: ` (proposal 0002).
fn has_prefix(rule: &str) -> bool {
    rule.trim_start().strip_prefix("feel:").is_some_and(|rest| rest.starts_with(char::is_whitespace))
}

/// A rule string without its `feel: ` prefix.
fn without_prefix(rule: &str) -> &str {
    if has_prefix(rule) { rule.trim_start().trim_start_matches("feel:").trim() } else { rule.trim() }
}

fn strings(raw: Option<&Value>) -> Vec<String> {
    list(raw).iter().map(|v| js::string(Some(v))).collect()
}

fn boundary(document: &RawDocument, reader: &Reader, refs: &Refs, findings: &mut Findings) -> Boundary {
    let consults = list(document.get("consults"));
    Boundary {
        name: js::string(document.get("name")),
        bounded_context: scope_context(document),
        feel: reader.is_compiled(document, &[("consults", "criteria"), ("invariants", "rule")], findings),
        keys: list(document.get("identifiedBy"))
            .iter()
            .map(|k| {
                let k = record(Some(k));
                BoundaryKey {
                    name: js::string_or(k.get("name"), ""),
                    source: js::string_or(k.get("source"), ""),
                    field: js::string_or_none(k.get("field")),
                    value: k.get("value").filter(|v| !v.is_null()).cloned(),
                    generator: js::string_or_none(k.get("generator")),
                }
            })
            .collect(),
        consults: consults
            .iter()
            .map(|c| {
                let c = record(Some(c));
                Consult { event: refs.event(&c), criteria: without_prefix(&js::string_or(c.get("criteria"), "")).to_owned() }
            })
            .collect(),
        invariants: reader.rules(document, "invariants", "rule"),
    }
}

fn process_manager(document: &RawDocument, reader: &Reader, refs: &Refs, findings: &mut Findings) -> ProcessManager {
    let reactions = list(document.get("reactions"));
    let correlation = record(document.get("correlatedBy"));
    let idempotency = record(document.get("idempotency"));
    ProcessManager {
        name: js::string(document.get("name")),
        feel: reader.is_compiled(document, &[("reactions", "rule"), ("endsWhen", "condition")], findings),
        delivery_guarantee: js::string_or(document.get("deliveryGuarantee"), "at-least-once"),
        idempotency_owner: js::string_or(idempotency.get("owner"), "self"),
        correlation_field: js::string_or(correlation.get("field"), "id"),
        correlation_source: js::string_or(correlation.get("source"), "event-field"),
        state: Schema::from_raw(&record(document.get("state"))),
        starts_when: refs.events(document.get("startsWhen")),
        ends_when: reader.rules(document, "endsWhen", "condition"),
        timers: list(document.get("timers"))
            .iter()
            .map(|t| {
                let t = record(Some(t));
                let after = record(t.get("after"));
                Timer {
                    name: js::string_or(t.get("name"), ""),
                    after: after.get("value").and_then(Value::as_i64).map(|v| (v, js::string_or(after.get("unit"), "seconds"))),
                    at: js::string_or_none(t.get("at")),
                }
            })
            .collect(),
        reactions: reactions
            .iter()
            .map(|r| {
                let r = record(Some(r));
                let when = record(r.get("when"));
                Reaction {
                    when: match js::string_or_none(when.get("timer")) {
                        Some(timer) => Trigger::Timer(timer),
                        None => Trigger::Event(refs.event(&when)),
                    },
                    rule: without_prefix(&js::string_or(r.get("rule"), "")).to_owned(),
                    set_timers: strings(r.get("setTimers")),
                    cancel_timers: strings(r.get("cancelTimers")),
                    emits: refs.commands(r.get("emits")),
                }
            })
            .collect(),
    }
}

fn external_system(document: &RawDocument) -> ExternalSystem {
    ExternalSystem {
        name: js::string(document.get("name")),
        direction: js::string_or(document.get("direction"), "outbound"),
        category: js::string_or_none(document.get("category")),
        capabilities: strings(document.get("capabilities")),
    }
}

fn event_handler(document: &RawDocument, reader: &Reader, refs: &Refs) -> EventHandler {
    EventHandler {
        name: js::string(document.get("name")),
        delivery_guarantee: js::string_or(document.get("deliveryGuarantee"), ""),
        constraints: reader.rules(document, "constraints", "rule"),
        handles: refs.events(document.get("handles")),
        side_effects: list(document.get("sideEffects"))
            .iter()
            .map(|s| {
                let s = record(Some(s));
                SideEffect {
                    kind: js::string_or(s.get("type"), ""),
                    external_system: js::string_or_none(s.get("externalSystem")),
                    rule: js::string_or_none(s.get("rule")),
                }
            })
            .collect(),
    }
}
