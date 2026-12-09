//! Policies (0005): what they handle and send exists, and something fills every field that a command needs.

use esdm_feel::{Names, check_mapping, mismatch, parse_mapping, schema_type};
use esdm_model::names::camel;
use esdm_model::{Aggregate, Event, Field, Findings, Model, Policy};

use super::{names_of, rules, unique};

/// The event field that the default convention gives a command field.
fn conventional<'a>(aggregate: &Aggregate, event: &'a Event, name: &str) -> Option<&'a Field> {
    let reference = !aggregate.free && name == format!("{}Id", camel(&aggregate.name));
    event.data.field(if reference { &aggregate.identity_field } else { name })
}

fn needs_value(field: &&Field) -> bool {
    field.required && !field.has_default
}

pub fn findings(policy: &Policy, model: &Model) -> Findings {
    let mut errors = Vec::new();
    let at = |code: &str, message: String| format!("0005 {code}: policy \"{}\": {message}", policy.name);
    let mut handles = Vec::new();
    for r in &policy.handles {
        match model.aggregate(&r.bounded_context, &r.aggregate).zip(model.event(r)) {
            Some(found) => handles.push(found),
            None => errors.push(at("E7", format!("the event \"{}\" of \"{}\" does not exist", r.event, r.bounded_context))),
        }
    }
    let mut emits = Vec::new();
    for r in &policy.emits {
        match model.command(r) {
            Some(found) => emits.push(found),
            None => errors.push(at("E7", format!("the command \"{}\" of \"{}\" does not exist", r.command, r.bounded_context))),
        }
    }

    let scopes: Vec<Names> = handles.iter().map(|(_, event)| names_of(&event.data)).collect();
    if policy.mapping.is_empty() {
        for (aggregate, event) in &handles {
            for command in &emits {
                for field in &command.data {
                    let Some(given) = conventional(aggregate, event, &field.name) else {
                        if needs_value(&field) {
                            errors.push(at("E2", format!("nothing fills \"{}\" of \"{}\" when \"{}\" happens", field.name, command.name, event.name)));
                        }
                        continue;
                    };
                    if let Some(other) = mismatch(&schema_type(&given.schema), &schema_type(&field.schema)) {
                        errors.push(at("E3", format!("\"{}\" of \"{}\" {other}, as \"{}\" of \"{}\" is", given.name, event.name, field.name, command.name)));
                    }
                }
            }
        }
    } else if policy.emits.len() > 1 {
        errors.push(at("E5", format!("a mapping fits one command, the policy sends {}", policy.emits.len())));
    } else if let [command] = emits[..] {
        match parse_mapping(&policy.mapping) {
            Err(error) => errors.push(at("E4", error.to_string())),
            Ok(mut mapping) => {
                for (key, _) in mapping.entries.iter().filter(|(key, _)| !command.data.has(key)) {
                    errors.push(at("E1", format!("\"{key}\" is not a field of the command \"{}\"", command.name)));
                }
                let target = names_of(&command.data);
                let common = Names::common(&scopes);
                let found = scopes.iter().chain([&common]).flat_map(|s| check_mapping(&mut mapping, s, &target)).collect();
                errors.extend(unique(found).into_iter().map(|message: String| at("E3", message)));
                if !mapping.entries.is_empty() {
                    for field in command.data.iter().filter(needs_value).filter(|f| !mapping.entries.iter().any(|(key, _)| *key == f.name)) {
                        errors.push(at("E2", format!("the mapping does not fill \"{}\", which \"{}\" requires", field.name, command.name)));
                    }
                }
            }
        }
    }
    let (mut found, _) = rules(&format!("policy \"{}\"", policy.name), "constraint", &policy.constraints, &scopes);
    errors.append(&mut found.errors);
    Findings { errors, warnings: found.warnings }
}
