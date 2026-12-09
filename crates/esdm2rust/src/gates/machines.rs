//! The rules of 0001 over a resolved aggregate; the checks of the document itself sit in the model factory.

use esdm_model::{Aggregate, Findings, Lifecycle, StateMachine};

use super::unique;

fn repeated<'a>(names: &[&'a str]) -> Vec<&'a str> {
    unique(names.iter().enumerate().filter(|(i, n)| names[..*i].contains(n)).map(|(_, n)| *n).collect())
}

pub fn findings(aggregate: &Aggregate, machine: &StateMachine) -> Findings {
    let mut found = Findings::default();
    let at = |code: &str, message: String| format!("0001 {code}: state machine \"{}\": {message}", machine.name);
    let mut fail = |code: &str, message: String| found.errors.push(at(code, message));
    let states = machine.state_names();
    let moves: Vec<&str> = machine.transitions.iter().map(|t| t.event.as_str()).collect();
    let neutral: Vec<&str> = machine.neutral.iter().map(String::as_str).collect();

    for event in moves.iter().chain(&neutral).filter(|e| aggregate.event(e).is_none()) {
        fail("E2", format!("\"{event}\" is not an event of \"{}\"", aggregate.name));
    }
    for admit in machine.admits.iter().filter(|a| aggregate.command(&a.command).is_none()) {
        fail("E3", format!("\"{}\" is not a command of \"{}\"", admit.command, aggregate.name));
    }
    if !states.contains(&machine.initial.as_str()) {
        fail("E4", format!("the initial state \"{}\" is not declared", machine.initial));
    }
    for t in machine.transitions.iter().filter(|t| !states.contains(&t.to.as_str())) {
        fail("E4", format!("the transition on \"{}\" leads to the undeclared state \"{}\"", t.event, t.to));
    }
    for admit in &machine.admits {
        // A create starts from no state, so its `from` is not read.
        let creates = aggregate.command(&admit.command).is_some_and(|c| c.lifecycle == Lifecycle::Create);
        for from in &admit.from {
            if !states.contains(&from.as_str()) {
                fail("E4", format!("\"{}\" starts from the undeclared state \"{from}\"", admit.command));
            }
            if !creates && machine.states.iter().any(|s| s.r#final && s.name == *from) {
                fail("E5", format!("\"{}\" starts from the final state \"{from}\"", admit.command));
            }
        }
    }
    for state in states.iter().filter(|s| machine.initial != **s && !machine.transitions.iter().any(|t| t.to == **s)) {
        fail("E6", format!("no transition leads to the state \"{state}\""));
    }
    for event in repeated(&moves) {
        fail("E8", format!("\"{event}\" has more than one transition"));
    }
    for event in unique(neutral.iter().filter(|e| moves.contains(e)).collect()) {
        fail("E8", format!("\"{event}\" is neutral and has a transition"));
    }
    for command in repeated(&machine.admits.iter().map(|a| a.command.as_str()).collect::<Vec<_>>()) {
        fail("E9", format!("\"{command}\" stands under admits more than once"));
    }
    for state in repeated(&states) {
        fail("E9", format!("the state \"{state}\" is declared more than once"));
    }
    // A creating event without a transition leads to the initial state.
    for event in aggregate.events.iter().filter(|e| e.lifecycle != Lifecycle::Create) {
        let name = event.name.as_str();
        if !moves.contains(&name) && !neutral.contains(&name) {
            found.warnings.push(at("W1", format!("\"{name}\" has no transition and is not neutral")));
        }
    }
    found
}
