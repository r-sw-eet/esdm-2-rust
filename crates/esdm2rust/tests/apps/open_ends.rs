use serde_json::{Map, Value, json};

use crate::boundaries::BOUNDARIES;
use crate::dcb::{Instance as Judged, check};
use crate::kit::App;
use crate::kit_store::event_at;
use crate::process::{FeedEvent, Instance, Process, on_event};
use crate::processes::{End0, End1, End2, End3, End4, End5, End6, End7, End8, Values};

const ADDED: &str = "lab.probe.probe-added";

fn step(manager: &impl Process, data: &Value) -> Instance {
    let event = FeedEvent { id: "1".to_owned(), position: 1, ty: ADDED.to_owned(), time: "2026-01-01T00:00:00.000Z".to_owned(), data: data.clone() };
    on_event(manager, None, &event).expect("a step").expect("a change").instance
}

// blueprint-test: R7-15.open-ends-hold-in-every-path
#[tokio::test]
async fn open_ends_hold_in_every_path() {
    let given: Value = serde_json::from_str(crate::open_cases::CASES).expect("the cases");
    let cases = given["cases"].as_array().expect("cases");
    let mut data = given["data"].clone();
    data["id"] = json!("p1");
    let stored = [(ADDED.to_owned(), data.clone())];
    let app = App::ready().await;
    crate::policies::on_copy_probe(app.state.clone(), event_at(1, ADDED, "/probe/p1", data.clone())).await.expect("a reaction");
    let mapped = app.events().await.pop().expect("a copy").data;
    let set = step(&Values, &data).state;
    let ends = [step(&End0, &data), step(&End1, &data), step(&End2, &data), step(&End3, &data), step(&End4, &data), step(&End5, &data), step(&End6, &data), step(&End7, &data), step(&End8, &data)];
    assert_eq!(cases.len(), ends.len());
    let keys = Map::from_iter([("probe".to_owned(), json!("p1"))]);
    for (n, case) in cases.iter().enumerate() {
        let guard = match crate::state_cases::decide("probe", &format!("check-probe{n}"), &stored, json!({ "id": "p1" })) {
            Ok(_) => true,
            Err(refused) => {
                assert_eq!(refused.to_http().1["details"]["errorCode"], "GUARD_VIOLATION", "{case}");
                false
            }
        };
        let limit = format!("limit{n}");
        let boundary = BOUNDARIES.iter().find(|b| b.name == limit).expect("a boundary");
        let invariant = check(&Judged { boundary, keys: keys.clone() }, &stored, &[], &[]).is_none();
        // A comparison with null is null as a value, and false where only true or false will do.
        let as_value = |from: &Value| {
            let value = from.get(format!("v{n}")).cloned().unwrap_or_default();
            if case["value"].is_boolean() && value.is_null() { json!(false) } else { value }
        };
        let got = json!({ "guard": guard, "mapping": as_value(&mapped), "invariant": invariant, "rule": as_value(&set), "end": ends[n].retired });
        assert_eq!(got, json!({ "guard": case["holds"], "mapping": case["value"], "invariant": case["holds"], "rule": case["value"], "end": case["holds"] }), "{}", case["id"]);
    }
}
