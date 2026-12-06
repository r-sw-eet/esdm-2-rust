//! 0001 "esdm lint rules this enables": the rule set over a resolved aggregate state machine.
//! The core `esdm lint` sees raw files only, so the generator runs these on the resolved model.

use esdm_model::{Aggregate, Model, StateMachine};

/// One violation per entry: `0001 <severity> <aggregate>: <message>`, errors before warnings.
pub fn state_machine_rule_errors(aggregate: &Aggregate, machine: &StateMachine) -> Vec<String> {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();
    let at = |severity: &str, message: String| format!("0001 {severity} {}.{}: {message}", machine.aggregate, aggregate.name);
    let place = if machine.bounded_context == "default" { String::new() } else { format!(" in {}", machine.bounded_context) };
    let states: Vec<&str> = machine.states.iter().map(|s| s.name.as_str()).collect();
    let has_event = |name: &str| aggregate.events.iter().any(|e| e.name == name);
    let has_command = |name: &str| aggregate.commands.iter().any(|c| c.name == name);

    if !states.contains(&machine.initial.as_str()) {
        errors.push(at("error", format!("initial state \"{}\" is not declared{place}", machine.initial)));
    }
    for transition in &machine.transitions {
        if !has_event(&transition.event) {
            errors.push(at("error", format!("transition \"on: {}\" names an event the aggregate does not emit", transition.event)));
        }
        if !states.contains(&transition.to.as_str()) {
            errors.push(at("error", format!("transition \"on: {}\" targets undeclared state \"{}\"", transition.event, transition.to)));
        }
    }
    let finals: Vec<&str> = machine.states.iter().filter(|s| s.r#final).map(|s| s.name.as_str()).collect();
    for admit in &machine.admits {
        if !has_command(&admit.command) {
            errors.push(at("error", format!("admit \"{}\" names a command the aggregate does not have", admit.command)));
        }
        for from in &admit.from {
            if !states.contains(&from.as_str()) {
                errors.push(at("error", format!("admit \"{}\" starts from undeclared state \"{from}\"", admit.command)));
            }
            if finals.contains(&from.as_str()) {
                errors.push(at("error", format!("admit \"{}\" starts from final state \"{from}\"", admit.command)));
            }
        }
    }
    let reachable = |name: &str| name == machine.initial || machine.transitions.iter().any(|t| t.to == name);
    for state in &machine.states {
        if !reachable(&state.name) {
            errors.push(at("error", format!("state \"{}\" is unreachable from \"{}\"", state.name, machine.initial)));
        }
    }
    let emitted = |name: &str| aggregate.commands.iter().any(|c| c.publishes.iter().any(|p| p == name));
    for event in &aggregate.events {
        if emitted(&event.name) && !machine.transitions.iter().any(|t| t.event == event.name) {
            warnings.push(at("warning", format!("event \"{}\" appears in no transition and is not declared state-neutral", event.name)));
        }
    }
    let mut targets: Vec<(&str, usize)> = Vec::new();
    for transition in &machine.transitions {
        match targets.iter_mut().find(|(to, _)| *to == transition.to) {
            Some((_, count)) => *count += 1,
            None => targets.push((&transition.to, 1)),
        }
    }
    for (to, count) in targets.into_iter().filter(|(_, count)| *count > 1) {
        warnings.push(at("warning", format!("{count} unconditional transitions target \"{to}\"")));
    }
    errors.extend(warnings);
    errors
}

/// The state machine gate (proposal 0001): any error, or under `strict` any warning, aborts generation.
pub fn validate_state_machines(model: &Model, strict: bool) -> Result<(), String> {
    let mut errors = Vec::new();
    let mut warnings = Vec::new();
    for aggregate in model.aggregates() {
        let Some(machine) = &aggregate.state_machine else { continue };
        for finding in state_machine_rule_errors(aggregate, machine) {
            match finding.strip_prefix("0001 warning ") {
                Some(warning) => warnings.push(warning.to_owned()),
                None => errors.push(finding.replacen("0001 error ", "", 1)),
            }
        }
    }
    for warning in warnings {
        if strict {
            errors.push(warning);
        } else {
            println!("  warning {warning}");
        }
    }
    if errors.is_empty() {
        return Ok(());
    }
    let listed: Vec<String> = errors.iter().map(|e| format!("  error {e}")).collect();
    Err(format!("\nAggregate state machine validation\n\n{}\nAggregate state machines are invalid - aborting before generation.", listed.join("\n")))
}

#[cfg(test)]
mod tests {
    use esdm_model::{Admit, State, Transition};

    use super::*;

    /// The todo example's task aggregate with the named events and commands (no command publishes).
    fn aggregate(events: &[&str], commands: &[&str]) -> Aggregate {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/todo/model");
        let model = esdm_model::load_model(&dir).expect("the todo model loads");
        let mut aggregate = model.aggregates()[0].clone();
        let (event, command) = (aggregate.events[0].clone(), aggregate.commands[0].clone());
        aggregate.name = "task".to_owned();
        aggregate.events = events.iter().map(|e| esdm_model::Event { name: (*e).to_owned(), ..event.clone() }).collect();
        aggregate.commands = commands.iter().map(|c| esdm_model::Command { name: (*c).to_owned(), publishes: Vec::new(), ..command.clone() }).collect();
        aggregate
    }

    fn state(name: &str, r#final: bool) -> State {
        State { name: name.to_owned(), r#final }
    }

    fn transition(event: &str, to: &str) -> Transition {
        Transition { event: event.to_owned(), to: to.to_owned() }
    }

    fn admit(command: &str, from: &[&str]) -> Admit {
        Admit { command: command.to_owned(), from: from.iter().map(|f| (*f).to_owned()).collect(), when: None }
    }

    fn machine() -> StateMachine {
        StateMachine {
            bounded_context: "ctx".to_owned(),
            aggregate: "task".to_owned(),
            initial: "open".to_owned(),
            states: vec![state("open", false), state("done", true)],
            transitions: vec![transition("task-added", "open"), transition("task-done", "done")],
            admits: vec![admit("do-task", &["open"]), admit("end-task", &["open"])],
        }
    }

    fn codes(aggregate: &Aggregate, machine: &StateMachine) -> Vec<String> {
        state_machine_rule_errors(aggregate, machine).iter().map(|e| e.split(' ').take(2).collect::<Vec<_>>().join(" ")).collect()
    }

    fn base() -> Aggregate {
        aggregate(&["task-added", "task-done"], &["do-task", "end-task"])
    }

    #[test]
    fn a_well_formed_machine_carries_no_error() {
        assert_eq!(state_machine_rule_errors(&base(), &machine()), Vec::<String>::new());
    }

    #[test]
    fn a_transition_on_an_event_the_aggregate_does_not_emit_is_an_error() {
        let mut m = machine();
        m.transitions.push(transition("ghost-happened", "open"));
        assert!(state_machine_rule_errors(&base(), &m).iter().any(|e| e.contains("\"on: ghost-happened\" names an event the aggregate does not emit")));
    }

    #[test]
    fn an_admit_for_a_command_that_does_not_exist_is_an_error() {
        let mut m = machine();
        m.admits = vec![admit("do-task", &["open"]), admit("ghost", &["open"])];
        assert_eq!(codes(&base(), &m), ["0001 error"]);
    }

    #[test]
    fn a_to_or_from_that_names_no_declared_state_is_an_error() {
        let mut m = machine();
        m.transitions = vec![transition("task-added", "open"), transition("task-done", "ghost")];
        m.admits = vec![admit("do-task", &["ghost"]), admit("end-task", &["open"])];
        let errors = state_machine_rule_errors(&base(), &m);
        assert!(errors.iter().any(|e| e.contains("targets undeclared state \"ghost\"")));
        assert!(errors.iter().any(|e| e.contains("starts from undeclared state \"ghost\"")));
    }

    #[test]
    fn initial_outside_the_states_is_an_error() {
        let mut m = machine();
        m.initial = "ghost".to_owned();
        assert!(state_machine_rule_errors(&base(), &m).iter().any(|e| e.contains("initial state \"ghost\" is not declared in ctx")));
    }

    #[test]
    fn a_transition_with_a_final_source_is_an_error() {
        let mut m = machine();
        m.admits = vec![admit("do-task", &["open"]), admit("archive-task", &["done"])];
        let agg = aggregate(&["task-added", "task-done"], &["do-task", "archive-task"]);
        assert!(state_machine_rule_errors(&agg, &m).iter().any(|e| e.contains("admit \"archive-task\" starts from final state \"done\"")));
    }

    #[test]
    fn an_unreachable_non_initial_state_is_an_error() {
        let mut m = machine();
        m.states.push(state("archived", false));
        assert_eq!(state_machine_rule_errors(&base(), &m), ["0001 error task.task: state \"archived\" is unreachable from \"open\""]);
    }

    #[test]
    fn coverage_an_emitted_event_missing_from_transitions_warns() {
        let mut agg = aggregate(&["task-added", "task-done", "task-renamed"], &["do-task", "end-task"]);
        agg.commands[0].publishes = vec!["task-renamed".to_owned()];
        assert_eq!(codes(&agg, &machine()), ["0001 warning"]);
    }

    #[test]
    fn determinism_two_unconditional_transitions_into_the_same_state_warn() {
        let mut m = machine();
        m.transitions.push(transition("task-added", "done"));
        assert!(state_machine_rule_errors(&base(), &m).iter().any(|e| e == "0001 warning task.task: 2 unconditional transitions target \"done\""));
    }
}
