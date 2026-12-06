use std::collections::HashMap;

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

/// Turns raw ESDM documents into a resolved [`Model`]: groups by kind, builds typed nodes and
/// wires every cross-reference. Knows nothing about any target framework.
pub fn create_model(documents: &[RawDocument]) -> Result<Model, ModelError> {
    let mut by_kind: HashMap<String, Vec<&RawDocument>> = HashMap::new();
    for document in documents {
        by_kind
            .entry(js::string_or(document.get("kind"), ""))
            .or_default()
            .push(document);
    }
    let kind = |name: &str| by_kind.get(name).cloned().unwrap_or_default();

    let domain_docs = kind("domain");
    let domain = match domain_docs.first() {
        Some(document) => js::string(document.get("name")),
        None => return Err(ModelError::NoDomain),
    };

    let mut contexts = Contexts {
        domain: domain.clone(),
        list: Vec::new(),
        index: HashMap::new(),
    };
    for document in kind("bounded-context") {
        contexts.declare(&js::string(document.get("name")));
    }

    // "context/aggregate" -> (context index, aggregate index); a later duplicate wins, as in the sibling.
    let mut aggregate_index: HashMap<String, (usize, usize)> = HashMap::new();
    for document in kind("aggregate") {
        let context_name = scope_context(document);
        let identity_field = js::string_or(record(document.get("identifiedBy")).get("field"), "id");
        let state = Schema::from_raw(&record(document.get("state"))).with_identity(&identity_field);
        let name = js::string(document.get("name"));

        let c = contexts.get(&context_name);
        let aggregates = &mut contexts.list[c].aggregates;
        aggregates.push(Aggregate {
            name: name.clone(),
            domain: domain.clone(),
            bounded_context: context_name.clone(),
            identity_field,
            state,
            events: Vec::new(),
            commands: Vec::new(),
            state_machine: None,
        });
        aggregate_index.insert(format!("{context_name}/{name}"), (c, aggregates.len() - 1));
    }

    // Commands first: they tell which events are create or delete.
    let raw_commands = kind("command");
    let mut event_lifecycle: HashMap<String, Lifecycle> = HashMap::new();
    for document in &raw_commands {
        let lifecycle = command_lifecycle(document)?;
        for event_name in list(document.get("publishes")) {
            event_lifecycle.insert(js::string(Some(&event_name)), lifecycle);
        }
    }

    let find_aggregate = |document: &RawDocument| {
        let key = format!("{}/{}", scope_context(document), scope_aggregate(document));
        aggregate_index.get(&key).copied()
    };

    for document in kind("event") {
        let Some((c, a)) = find_aggregate(document) else {
            continue;
        };
        let name = js::string(document.get("name"));
        let lifecycle = match annotation(document, LIFECYCLE_ANNOTATION) {
            Some(annotated) => lifecycle_from_name(&name, Some(&annotated))?,
            None => event_lifecycle
                .get(&name)
                .copied()
                .unwrap_or(Lifecycle::Mutate),
        };
        let aggregate_name = scope_aggregate(document);
        let aggregate = &mut contexts.list[c].aggregates[a];
        let data = Schema::from_raw(&record(document.get("data")))
            .with_identity(&aggregate.identity_field);
        aggregate.events.push(Event {
            r#type: annotation(document, TYPE_ANNOTATION)
                .unwrap_or_else(|| format!("{domain}.{aggregate_name}.{name}")),
            name,
            domain: domain.clone(),
            bounded_context: scope_context(document),
            aggregate: aggregate_name,
            data,
            lifecycle,
        });
    }

    for document in &raw_commands {
        let Some((c, a)) = find_aggregate(document) else {
            continue;
        };
        let command = Command {
            name: js::string(document.get("name")),
            domain: domain.clone(),
            bounded_context: scope_context(document),
            aggregate: scope_aggregate(document),
            data: Schema::from_raw(&record(document.get("data"))),
            publishes: list(document.get("publishes"))
                .iter()
                .map(|e| js::string(Some(e)))
                .collect(),
            lifecycle: command_lifecycle(document)?,
        };
        contexts.list[c].aggregates[a].commands.push(command);
    }

    for document in kind("state-machine") {
        let Some((c, a)) = find_aggregate(document) else {
            continue;
        };
        contexts.list[c].aggregates[a].state_machine = Some(state_machine(document));
    }

    for document in kind("read-model") {
        let context_name = scope_context(document);
        let projections = list(document.get("projections"))
            .iter()
            .map(|projection| {
                let raw = record(Some(projection));
                Projection {
                    aggregate: js::string_or(raw.get("aggregate"), ""),
                    event: js::string_or(raw.get("event"), ""),
                    rule: js::string_or_none(raw.get("rule")),
                }
            })
            .collect();
        let read_model = ReadModel {
            name: js::string(document.get("name")),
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
        let query = Query {
            name: js::string(document.get("name")),
            domain: domain.clone(),
            bounded_context: context_name.clone(),
            read_model: js::string_or(document.get("readModel"), ""),
            parameters: Schema::from_raw(&record(document.get("parameters"))),
            annotations: annotations(document),
            paradigm: js::string_or_none(document.get("paradigm")),
            constraints: named_rules(document.get("constraints"), "rule"),
            is_list: record(document.get("result")).get("type").and_then(Value::as_str) == Some("array"),
        };
        let c = contexts.get(&context_name);
        contexts.list[c].queries.push(query);
    }

    Ok(Model {
        features: parse_features(&kind("feature"), &domain),
        policies: parse_policies(&kind("policy"), &domain),
        boundaries: kind("dynamic-consistency-boundary").iter().map(|d| boundary(d)).collect(),
        process_managers: kind("process-manager").iter().map(|d| process_manager(d)).collect(),
        external_systems: kind("external-system").iter().map(|d| external_system(d)).collect(),
        event_handlers: kind("event-handler").iter().map(|d| event_handler(d)).collect(),
        domain,
        bounded_contexts: contexts.list,
    })
}

fn state_machine(document: &RawDocument) -> StateMachine {
    let states = list(document.get("states"))
        .iter()
        .map(|state| {
            let raw = record(Some(state));
            State {
                name: js::string_or(raw.get("name"), ""),
                r#final: js::truthy(raw.get("final")),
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
                when: js::string_or_none(raw.get("when")),
            }
        })
        .collect();

    StateMachine {
        bounded_context: scope_context(document),
        aggregate: scope_aggregate(document),
        initial: js::string_or(document.get("initial"), ""),
        states,
        transitions,
        admits,
    }
}

fn parse_policies(documents: &[&RawDocument], domain: &str) -> Vec<Policy> {
    let mut policies = Vec::new();
    for document in documents {
        let handle = list(document.get("handles")).into_iter().next();
        let emit = list(document.get("emits")).into_iter().next();
        // Only aggregate-bound handle and emit ends are supported.
        let (Some(Value::Object(handle)), Some(Value::Object(emit))) = (handle, emit) else {
            continue;
        };
        if !handle.contains_key("aggregate") || !emit.contains_key("aggregate") {
            continue;
        }

        policies.push(Policy {
            name: js::string(document.get("name")),
            domain: domain.to_string(),
            handle_context: js::string_or(handle.get("boundedContext"), "default"),
            handle_aggregate: js::string(handle.get("aggregate")),
            handle_event: js::string_or(handle.get("event"), ""),
            emit_context: js::string_or(emit.get("boundedContext"), "default"),
            emit_aggregate: js::string(emit.get("aggregate")),
            emit_command: js::string_or(emit.get("command"), ""),
            mapping: annotation(document, MAPPING_ANNOTATION).unwrap_or_default(),
        });
    }

    policies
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
                    rejection_reason: then.contains_key("rejection").then(|| {
                        js::string_or(record(then.get("rejection")).get("reason"), "rejected")
                    }),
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

/// Whether a document's rule strings are FEEL: the `lang` annotation, or a `feel:` prefix on one.
fn is_feel(document: &RawDocument, rules: &[&str]) -> bool {
    annotation(document, LANG_ANNOTATION).as_deref() == Some("feel")
        || rules.iter().any(|r| r.trim_start().starts_with("feel:"))
}

/// A rule string without its `feel:` prefix.
fn rule_text(raw: Option<&Value>) -> String {
    let text = js::string_or(raw, "");
    match text.trim_start().strip_prefix("feel:") {
        Some(rest) => rest.trim().to_owned(),
        None => text.trim().to_owned(),
    }
}

fn named_rules(raw: Option<&Value>, rule_key: &str) -> Vec<NamedRule> {
    list(raw)
        .iter()
        .map(|entry| {
            let entry = record(Some(entry));
            NamedRule { name: js::string_or(entry.get("name"), ""), rule: rule_text(entry.get(rule_key)) }
        })
        .collect()
}

fn event_ref(raw: &Map<String, Value>) -> EventRef {
    EventRef {
        bounded_context: js::string_or(raw.get("boundedContext"), "default"),
        aggregate: js::string_or(raw.get("aggregate"), ""),
        event: js::string_or(raw.get("event"), ""),
    }
}

fn command_ref(raw: &Map<String, Value>) -> CommandRef {
    CommandRef {
        bounded_context: js::string_or(raw.get("boundedContext"), "default"),
        aggregate: js::string_or(raw.get("aggregate"), ""),
        command: js::string_or(raw.get("command"), ""),
    }
}

fn strings(raw: Option<&Value>) -> Vec<String> {
    list(raw).iter().map(|v| js::string(Some(v))).collect()
}

fn raw_rules<'a>(entries: &'a [Value], key: &str) -> Vec<&'a str> {
    entries.iter().filter_map(|e| e.get(key).and_then(Value::as_str)).collect()
}

fn boundary(document: &RawDocument) -> Boundary {
    let consults = list(document.get("consults"));
    let invariants = list(document.get("invariants"));
    let mut rules = raw_rules(&consults, "criteria");
    rules.extend(raw_rules(&invariants, "rule"));
    Boundary {
        name: js::string(document.get("name")),
        bounded_context: scope_context(document),
        feel: is_feel(document, &rules),
        keys: list(document.get("identifiedBy"))
            .iter()
            .map(|k| {
                let k = record(Some(k));
                BoundaryKey {
                    name: js::string_or(k.get("name"), ""),
                    source: js::string_or(k.get("source"), "command-payload"),
                    field: js::string_or_none(k.get("field")),
                    value: k.get("value").cloned(),
                }
            })
            .collect(),
        consults: consults
            .iter()
            .map(|c| {
                let c = record(Some(c));
                Consult { event: event_ref(&c), criteria: rule_text(c.get("criteria")) }
            })
            .collect(),
        invariants: named_rules(document.get("invariants"), "rule"),
    }
}

fn process_manager(document: &RawDocument) -> ProcessManager {
    let reactions = list(document.get("reactions"));
    let ends = list(document.get("endsWhen"));
    let mut rules = raw_rules(&reactions, "rule");
    rules.extend(raw_rules(&ends, "condition"));
    let correlation = record(document.get("correlatedBy"));
    let idempotency = record(document.get("idempotency"));
    ProcessManager {
        name: js::string(document.get("name")),
        feel: is_feel(document, &rules),
        delivery_guarantee: js::string_or(document.get("deliveryGuarantee"), "at-least-once"),
        idempotency_owner: js::string_or(idempotency.get("owner"), "self"),
        correlation_field: js::string_or(correlation.get("field"), "id"),
        correlation_source: js::string_or(correlation.get("source"), "event-field"),
        state: Schema::from_raw(&record(document.get("state"))),
        starts_when: list(document.get("startsWhen")).iter().map(|e| event_ref(&record(Some(e)))).collect(),
        ends_when: named_rules(document.get("endsWhen"), "condition"),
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
                        None => Trigger::Event(event_ref(&when)),
                    },
                    rule: rule_text(r.get("rule")),
                    set_timers: strings(r.get("setTimers")),
                    cancel_timers: strings(r.get("cancelTimers")),
                    emits: list(r.get("emits")).iter().map(|c| command_ref(&record(Some(c)))).collect(),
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

fn event_handler(document: &RawDocument) -> EventHandler {
    EventHandler {
        name: js::string(document.get("name")),
        handles: list(document.get("handles")).iter().map(|e| event_ref(&record(Some(e)))).collect(),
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
