use serde_json::{Value, json};

use crate::kit::{check, load, value};
use crate::vectors_boundary::{event, judge};

fn log(full: bool) {
    let suite = load("boundary-log", &["model", "appends"], &[]);
    assert!(suite.cases.iter().all(|c| c.input["model"] == "email-change"));
    let sample = suite.data["sample"].as_array().expect("a sample");
    let wanted: Vec<_> = suite.cases.iter().filter(|c| full || sample.contains(&json!(c.id))).collect();
    assert_eq!(wanted.len(), if full { 625 } else { sample.len() });
    check("boundary-log", wanted, |c| {
        let mut stored = Vec::new();
        let appends = c.input["appends"].as_array().expect("events").iter().map(|name| {
            let append = event(&suite.data["events"][name.as_str().expect("a name")]);
            let broken: Vec<Value> = judge(&stored, &append, None, &[]).iter().filter(|j| !j["breaks"].is_null()).map(|j| j["keys"]["email"].clone()).collect();
            if broken.is_empty() {
                stored.push(append);
            }
            json!(broken)
        });
        value(appends.collect::<Vec<_>>())
    });
}

// blueprint-test: V.boundary-log-sample
#[test]
fn v_boundary_log_sample() {
    log(false);
}

// blueprint-test: V.boundary-log
#[test]
#[ignore = "full tier"]
fn v_boundary_log() {
    log(true);
}
