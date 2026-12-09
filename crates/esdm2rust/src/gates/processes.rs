//! Process managers (0006), E1 to E10 and W1 to W5.

use esdm_feel::{Names, Node, Type, Wanted, check, parse};
use esdm_model::{Aggregate, Command, Event, EventRef, Findings, Lifecycle, Model, ProcessManager, Trigger};

use super::{names_of, unique};

const UNITS: [&str; 7] = ["seconds", "minutes", "hours", "days", "weeks", "months", "years"];

/// Whether a command may apply twice: the state it leaves its aggregate in admits it again.
fn admitted_again(aggregate: &Aggregate, command: &Command) -> bool {
    let Some(machine) = &aggregate.state_machine else { return true };
    let from = machine.admitted_in(&command.name);
    match command.publishes.iter().rev().find_map(|e| machine.transition_target(e)) {
        Some(to) => from.contains(&to),
        None => !from.is_empty(),
    }
}

/// One expression of the manager with its place and the event that is in scope there.
struct Read<'a> {
    node: Node,
    at: String,
    event: Option<&'a Event>,
}

struct Judge<'a> {
    pm: &'a ProcessManager,
    model: &'a Model,
    state: Names,
    found: Findings,
    read: Vec<Read<'a>>,
}

impl<'a> Judge<'a> {
    fn at(&self, code: &str, message: String) -> String {
        format!("0006 {code}: process manager \"{}\": {message}", self.pm.name)
    }

    fn fail(&mut self, code: &str, message: String) {
        let text = self.at(code, message);
        self.found.errors.push(text);
    }

    fn warn(&mut self, code: &str, message: String) {
        let text = self.at(code, message);
        self.found.warnings.push(text);
    }

    fn resolve(&mut self, r: &EventRef) -> Option<&'a Event> {
        let Some(event) = self.model.event(r) else {
            self.fail("E1", format!("event \"{}\" does not exist", r.event));
            return None;
        };
        let field = &self.pm.correlation_field;
        match event.data.field(field) {
            None => self.fail("E1", format!("\"{field}\" is not a data property of \"{}\"", event.name)),
            Some(f) if !f.required => self.fail("E1", format!("\"{field}\" is not required in \"{}\"", event.name)),
            Some(_) => {}
        }
        Some(event)
    }

    fn bind(&mut self, mut node: Node, at: String, event: Option<&'a Event>, code: &str, wanted: Wanted<'_>) {
        if node.has_context() {
            return self.fail("E5", format!("{at}: a context literal is no value inside an expression"));
        }
        for message in check(&mut node, &scope(&self.state, event), wanted) {
            // A name that is not there has its own code; what a rule gives belongs to the rule.
            let code = if code == "E5" && message.starts_with("unknown field") { "E7" } else { code };
            self.fail(code, format!("{at}: {message}"));
        }
        self.read.push(Read { node, at, event });
    }

    /// A payload, `null` for no command, or `if` over both, at any depth (section 1).
    fn payload(&mut self, value: Node, at: &str, command: &Command, event: Option<&'a Event>) {
        match value {
            Node::Null => {}
            Node::Cond { c, a, b } => {
                self.bind(*c, format!("{at}: emit {}", command.name), event, "E7", Wanted::Predicate);
                self.payload(*a, at, command, event);
                self.payload(*b, at, command, event);
            }
            Node::Context(fields) => {
                let types = names_of(&command.data);
                for field in command.data.iter().filter(|f| f.required && !f.has_default && !fields.iter().any(|(name, _)| *name == f.name)) {
                    self.fail("E6", format!("{at}: \"{}\" needs \"{}\"", command.name, field.name));
                }
                for (name, node) in fields {
                    if !command.data.has(&name) {
                        self.fail("E6", format!("{at}: \"{name}\" is not a field of \"{}\"", command.name));
                    }
                    self.bind(node, format!("{at}: {}.{name}", command.name), event, "E7", types.get(&name).map_or(Wanted::Value, Wanted::Field));
                }
            }
            _ => self.fail("E5", format!("{at}: an emit value is a context, null, or \"if c then ... else ...\" of both")),
        }
    }

    fn rule(&mut self, reaction: &'a esdm_model::Reaction, at: &str, event: Option<&'a Event>) {
        let entries = match parse(&reaction.rule) {
            Ok(Node::Context(entries)) => entries,
            Ok(_) => return self.fail("E5", format!("{at}: not a FEEL context literal")),
            Err(e) => return self.fail("E5", format!("{at}: {}", e.message)),
        };
        if !reaction.emits.is_empty() && !entries.iter().any(|(key, _)| key == "emit") {
            let names: Vec<String> = reaction.emits.iter().map(|c| format!("\"{}\"", c.command)).collect();
            self.fail("E6", format!("{at}: the rule has no emit entry for {}", names.join(", ")));
        }
        for (key, value) in entries {
            match (key.as_str(), value) {
                ("condition", node) => self.bind(node, format!("{at}: condition"), event, "E5", Wanted::Predicate),
                ("set", Node::Context(set)) => {
                    for (name, node) in set {
                        let state = self.state.clone();
                        if state.get(&name).is_none() {
                            self.fail("E5", format!("{at}: set names \"{name}\", not a state property"));
                        }
                        self.bind(node, format!("{at}: set {name}"), event, "E7", state.get(&name).map_or(Wanted::Value, Wanted::Field));
                    }
                }
                ("emit", Node::Context(emit)) => self.emit(emit, reaction, at, event),
                ("set" | "emit", _) => self.fail("E5", format!("{at}: \"{key}\" is not a FEEL context literal")),
                _ => self.fail("E5", format!("{at}: \"{key}\" is not condition, set or emit")),
            }
        }
    }

    fn emit(&mut self, emit: Vec<(String, Node)>, reaction: &esdm_model::Reaction, at: &str, event: Option<&'a Event>) {
        let mut given: Vec<&str> = emit.iter().map(|(key, _)| key.as_str()).collect();
        let mut declared: Vec<&str> = reaction.emits.iter().map(|c| c.command.as_str()).collect();
        given.sort_unstable();
        declared.sort_unstable();
        if given != declared {
            self.fail("E6", format!("{at}: emit keys are not exactly the emits commands"));
        }
        for r in &reaction.emits {
            let Some(command) = self.model.command(r) else {
                self.fail("E6", format!("{at}: command \"{}\" does not exist", r.command));
                continue;
            };
            if let Some((_, value)) = emit.iter().find(|(key, _)| *key == r.command) {
                self.payload(value.clone(), at, command, event);
            }
        }
    }

    /// A state field that no reaction sets and that has no default is null for ever (E10).
    fn never_set(&mut self) {
        let set = |name: &str| {
            let at = format!(": set {name}");
            name == self.pm.correlation_field || self.read.iter().any(|r| r.at.ends_with(&at))
        };
        let unset: Vec<&str> = self.pm.state.iter().filter(|f| !f.has_default && !set(&f.name)).map(|f| f.name.as_str()).collect();
        for name in unset {
            let others = self.state.clone().without(name);
            let reads = |r: &&Read| {
                check(&mut r.node.clone(), &scope(&self.state, r.event), Wanted::Value).is_empty()
                    && !check(&mut r.node.clone(), &scope(&others, r.event), Wanted::Value).is_empty()
            };
            let mut places: Vec<String> = self.read.iter().filter(reads).map(|r| r.at.clone()).collect();
            places.extend(self.pm.timers.iter().filter(|t| t.at.as_deref() == Some(name)).map(|t| format!("timer \"{}\"", t.name)));
            for at in unique(places) {
                self.fail("E10", format!("{at}: no reaction sets \"{name}\" and it has no default"));
            }
        }
    }
}

/// The names of a rule: the state, and the event where one triggers it.
pub fn scope(state: &Names, event: Option<&Event>) -> Names {
    let names = Names::default().and("state", Type::Object(Some(state.clone())));
    match event {
        Some(event) => names.and("event", Type::Object(Some(names_of(&event.data)))),
        None => names,
    }
}

pub fn findings(pm: &ProcessManager, model: &Model) -> Findings {
    let mut judge = Judge { pm, model, state: names_of(&pm.state), found: Findings::default(), read: Vec::new() };
    if !pm.feel {
        judge.warn("W5", "its rules are prose, so it is not compiled".to_owned());
        return judge.found;
    }
    if pm.delivery_guarantee != "at-least-once" || pm.idempotency_owner != "self" {
        judge.fail("E9", "only deliveryGuarantee at-least-once with idempotency.owner self is compiled".to_owned());
    }
    if pm.correlation_source != "event-field" {
        judge.fail("E9", "only correlatedBy.source event-field is known".to_owned());
    }
    let starts: Vec<&Event> = pm.starts_when.iter().filter_map(|r| judge.resolve(r)).collect();
    for timer in &pm.timers {
        if let Some(at) = &timer.at
            && !pm.state.field(at).is_some_and(|f| f.json_type == "string" && f.format.as_deref() == Some("date-time"))
        {
            judge.fail("E3", format!("timer \"{}\" reads \"{at}\", not a date-time string", timer.name));
        }
        if let Some((_, unit)) = &timer.after
            && !UNITS.contains(&unit.as_str())
        {
            judge.fail("E3", format!("timer \"{}\" has the unit \"{unit}\"", timer.name));
        }
    }

    let declared = |name: &String| pm.timers.iter().any(|t| t.name == *name);
    let mut triggers: Vec<String> = Vec::new();
    for reaction in &pm.reactions {
        let (event, trigger) = match &reaction.when {
            Trigger::Event(r) => {
                let event = judge.resolve(r);
                (event, format!("event:{}", event.map_or(r.event.as_str(), |e| e.r#type.as_str())))
            }
            Trigger::Timer(name) => (None, format!("timer:{name}")),
        };
        if triggers.contains(&trigger) {
            judge.fail("E4", format!("trigger {trigger} appears in more than one reaction"));
        }
        let on = match &reaction.when {
            Trigger::Timer(name) => Some(name),
            Trigger::Event(_) => None,
        };
        for timer in on.into_iter().chain(&reaction.set_timers).chain(&reaction.cancel_timers).filter(|t| !declared(t)) {
            judge.fail("E2", format!("timer \"{timer}\" is not declared"));
        }
        judge.rule(reaction, &format!("reaction on {trigger}"), event);
        triggers.push(trigger);
    }
    for end in &pm.ends_when {
        match parse(&end.rule) {
            Ok(node) => judge.bind(node, format!("endsWhen {}", end.name), None, "E8", Wanted::Predicate),
            Err(e) => judge.fail("E8", format!("endsWhen {}: {}", end.name, e.message)),
        }
    }
    judge.never_set();

    for event in starts.iter().filter(|e| !triggers.contains(&format!("event:{}", e.r#type))) {
        judge.warn("W1", format!("start event {} has no reaction", event.r#type));
    }
    for timer in &pm.timers {
        let armed = pm.reactions.iter().any(|r| r.set_timers.contains(&timer.name));
        if !armed || !triggers.contains(&format!("timer:{}", timer.name)) {
            judge.warn("W2", format!("timer \"{}\" is never armed or never handled", timer.name));
        }
    }
    for r in pm.reactions.iter().flat_map(|r| &r.emits) {
        let Some((aggregate, command)) = model.aggregate(&r.bounded_context, &r.aggregate).zip(model.command(r)) else { continue };
        // A repeated create meets its own stream, so the store refuses it.
        if command.lifecycle == Lifecycle::Create {
            continue;
        }
        if aggregate.state_machine.is_none() {
            judge.warn("W3", format!("\"{}\" may apply twice: its aggregate has no state machine", command.name));
        } else if admitted_again(aggregate, command) {
            judge.warn("W3", format!("\"{}\" may apply twice: its own target state admits it again", command.name));
        }
    }
    if !pm.state.has(&pm.correlation_field) {
        judge.warn("W4", format!("the state does not declare \"{}\"", pm.correlation_field));
    }
    judge.found
}
