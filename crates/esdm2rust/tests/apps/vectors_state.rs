use serde_json::{Value, json};

use crate::kit::{check, env, load, text};

// blueprint-test: V.state-machine
#[test]
fn v_state_machine() {
    let suite = load("state-machine", &["model", "aggregate", "history", "command"], &["error", "message"]);
    let model = env("APP_SUITE");
    let of = if suite.data["events"][&model].is_null() { "library" } else { &model };
    let (events, commands) = (&suite.data["events"][of], &suite.data["commands"][of]);
    check("state-machine", suite.cases.iter().filter(|c| c.input["model"] == model), |case| {
        let history: Vec<(String, Value)> = case.input["history"]
            .as_array()
            .expect("a history")
            .iter()
            .map(|name| &events[name.as_str().expect("a name")])
            .map(|event| (text(event, "type").to_owned(), event["data"].clone()))
            .collect();
        let name = text(&case.input, "command");
        match crate::state_cases::decide(text(&case.input, "aggregate"), name, &history, commands[name]["data"].clone()) {
            Ok((event, state)) => json!({ "value": { "event": event, "state": state } }),
            Err(error) => {
                let body = error.to_http().1;
                json!({ "error": body["details"]["errorCode"], "message": body["message"] })
            }
        }
    });
}
