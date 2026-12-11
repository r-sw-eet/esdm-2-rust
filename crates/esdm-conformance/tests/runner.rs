//! The shared tests of the conformance runner.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use esdm_conformance::differ::{Kind, Observations, Record, compare};
use esdm_conformance::mock::{KEY, Mock, SECRET, Wiring};
use esdm_conformance::normalize::{Captures, canonical, normalize_body};
use esdm_conformance::registry::{Entry, Registry};
use esdm_conformance::runner::{capture, converge};
use esdm_conformance::{Options, compose, http, yaml};
use serde_json::{Value, json};

fn family(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../esdm2rust/tests/family").join(path)
}

/// Asks every case of a vector file; a field the test does not know fails it.
fn vectors(name: &str, known: &[&str], answer: impl Fn(&Value, &Value) -> Value) {
    let suite: Value = serde_json::from_str(&std::fs::read_to_string(family("vectors").join(format!("{name}.json"))).expect("a vector file")).expect("JSON");
    let keys = |v: &Value| v.as_object().expect("an object").keys().cloned().collect::<Vec<_>>();
    assert!(keys(&suite).iter().all(|k| ["suite", "function", "description", "data", "cases"].contains(&k.as_str())), "{:?}", keys(&suite));
    let cases = suite["cases"].as_array().expect("cases");
    assert!(!cases.is_empty());
    let mut failures = Vec::new();
    for case in cases {
        assert_eq!((keys(case), keys(&case["expect"])), (vec!["id".into(), "input".into(), "expect".into()], vec!["value".into()]), "{}", case["id"]);
        assert_eq!(keys(&case["input"]), known, "{}", case["id"]);
        let got = answer(&case["input"], &suite["data"]);
        if canonical(&got) != canonical(&case["expect"]["value"]) {
            failures.push(format!("{}: {got}, not {}", case["id"], case["expect"]["value"]));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn text<'a>(value: &'a Value, field: &str) -> &'a str {
    value[field].as_str().unwrap_or_else(|| panic!("{field} in {value}"))
}

fn captured(value: &Value) -> Captures {
    let mut captures = Captures::new();
    value.as_object().expect("captures").iter().for_each(|(name, id)| captures.insert(name, id.as_str().expect("an id")));
    captures
}

// blueprint-test: V.runner-normalize
#[test]
fn v_runner_normalize() {
    vectors("runner-normalize", &["endpoint", "sorted", "captures", "body"], |input, _| {
        let events = (input["endpoint"] == "GET _dev/events").then_some("events");
        normalize_body(events, &input["body"], &captured(&input["captures"]), input["sorted"] == true)
    });
}

// blueprint-test: V.runner-capture
#[test]
fn v_runner_capture() {
    vectors("runner-capture", &["captures", "step", "answer"], |input, _| {
        let mut captures = captured(&input["captures"]);
        capture(&input["step"], &input["answer"], &mut captures);
        captures.iter().map(|(name, id)| (name.to_owned(), json!(id))).collect()
    });
}

fn observed(records: &Value) -> Observations {
    let mut all = Observations::default();
    for r in records.as_array().expect("records") {
        let (endpoint, name) = text(r, "key").split_once('#').expect("a key");
        let (kind, list) = if r["kind"] == "step" { (Kind::Step, &mut all.steps) } else { (Kind::Checkpoint, &mut all.checkpoints) };
        list.push(Record { kind, name: name.to_owned(), endpoint: endpoint.to_owned(), status: r["status"].clone(), body: r["body"].clone() });
    }
    all
}

// blueprint-test: V.runner-compare
#[test]
fn v_runner_compare() {
    vectors("runner-compare", &["golden", "got", "target"], |input, data| {
        let entry = |e: &Value| Entry {
            endpoint: text(e, "endpoint").to_owned(),
            field: text(e, "field").to_owned(),
            reason: text(e, "reason").to_owned(),
            targets: e["targets"].as_array().map(|t| t.iter().map(|t| t.as_str().expect("a target").to_owned()).collect()),
        };
        let registry = Registry { entries: data["registry"].as_array().expect("a registry").iter().map(entry).collect() };
        let result = compare(&observed(&input["got"]), &observed(&input["golden"]), &registry, text(input, "target"));
        let all = result.failures.iter().map(|d| (d, false)).chain(result.registered.iter().map(|d| (d, true)));
        let mut divergences: Vec<Value> = all.map(|(d, masked)| json!({ "record": d.key, "field": d.field, "golden": d.golden, "got": d.got, "masked": masked })).collect();
        divergences.sort_by_key(|d| (text(d, "record").to_owned(), text(d, "field").to_owned()));
        json!({ "passed": result.passed(), "divergences": divergences })
    });
}

// blueprint-test: C4-3.override-publishes-only-the-api
#[test]
fn override_publishes_only_the_api() {
    let example = family("examples/0010-external-systems");
    let wiring = Wiring::load(&example.join("external-systems")).expect("the wiring");
    let model = esdm_model::load_model(&example.join("model")).expect("the model");
    let options = json!({ "wiringDir": example.join("external-systems") });
    for target in ["rust-eventsourcingdb", "rust-postgres"] {
        let dir = std::env::temp_dir().join(format!("c4-runner-{target}-{}", std::process::id()));
        let app = esdm2rust::adapter::find(target).and_then(|a| a.generate(&model, options.as_object().expect("options"))).expect("an app");
        app.write_to(&dir).expect("the files");
        let files = compose::compose_files(&dir);
        let emitted = yaml::parse(&std::fs::read_to_string(&files[0]).expect("the compose file")).expect("YAML");
        let overlay = dir.join("compose.c4.yaml");
        let built = |env: &[(String, String)]| {
            std::fs::write(&overlay, compose::override_yaml(&emitted, 18150, env).expect("an override")).expect("the overlay");
            let files = files.iter().chain([&overlay]).flat_map(|f| ["-f".into(), f.clone()]);
            let run = std::process::Command::new("docker").arg("compose").args(files).args(["config", "--format", "json"]).output().expect("docker");
            assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
            serde_json::from_slice::<Value>(&run.stdout).expect("JSON")["services"].take()
        };
        let services = built(&wiring.environment("http://host.docker.internal:18159"));
        let closed = built(&[]);
        std::fs::remove_dir_all(&dir).expect("no files");
        for (name, service) in services.as_object().expect("services") {
            let ports: Vec<Value> = service["ports"].as_array().into_iter().flatten().map(|p| json!([p["host_ip"], p["published"], p["target"]])).collect();
            assert_eq!(ports, if name == "api" { vec![json!(["127.0.0.1", "18150", 8080])] } else { Vec::new() }, "{name}");
        }
        let names = ["POSTBOX_BASE_URL", "PSP_BASE_URL", "POSTBOX_API_KEY", "PSP_API_KEY", "PSP_WEBHOOK_SECRET", "APP_ROLE"];
        for role in ["api", "worker"] {
            let wanted = ["http://host.docker.internal:18159/postbox", "http://host.docker.internal:18159/psp", KEY, KEY, SECRET, role];
            assert_eq!(names.map(|n| services[role]["environment"][n].as_str().unwrap_or_default()), wanted, "{role}");
            // A scenario without wiring must not reach the providers of the app either.
            assert_eq!([0, 1].map(|n| closed[role]["environment"][names[n]].as_str()), [Some("http://127.0.0.1:1"); 2], "{role}");
        }
    }
}

// blueprint-test: C4-5.checkpoint-waits-until-it-settles
#[test]
fn checkpoint_waits_until_it_settles() {
    let app = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    let client = http::Client::new(app.local_addr().expect("an address").port());
    let from = Instant::now();
    std::thread::spawn(move || {
        use std::io::{BufRead, Write};
        for mut asked in app.incoming().flatten() {
            let head = std::io::BufReader::new(asked.try_clone().expect("the request"));
            head.lines().map_while(Result::ok).take_while(|l| !l.is_empty()).for_each(drop);
            let body = if from.elapsed() < Duration::from_secs(2) { json!({ "items": [], "total": 0 }) } else { json!({ "items": [{ "id": "a" }], "total": 1 }) }.to_string();
            let _ = write!(asked, "HTTP/1.1 200 OK\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
        }
    });
    let read = || {
        let reply = client.get("tasks/list-tasks")?;
        Ok(vec![Record { kind: Kind::Checkpoint, name: "list".into(), endpoint: "GET tasks/list-tasks".into(), status: reply.status.into(), body: reply.body }])
    };
    let (records, settled) = converge(read, &Options::new(PathBuf::new(), PathBuf::new())).expect("the checkpoints");
    assert_eq!((settled, records.len(), &records[0].body), (true, 1, &json!({ "items": [{ "id": "a" }], "total": 1 })));
}

// blueprint-test: C4.mock-fails-the-first-call
#[test]
fn mock_fails_the_first_call() {
    let mut wiring = Wiring::load(&family("examples/0010-external-systems/external-systems")).expect("the wiring");
    wiring.outbound.retain(|system, _| system == "postbox");
    let port = std::net::TcpListener::bind("127.0.0.1:0").and_then(|l| l.local_addr()).expect("a port").port();
    let _mock = Mock::start(port, wiring).expect("the mock");
    let client = http::Client::new(port);
    let calls = || client.get("mock/postbox/calls").expect("an answer").body;
    assert_eq!(calls(), json!({ "capability": null, "attempts": 0 }));
    let statuses = ["postbox/smtp/email", "postbox/smtp/email", "postbox/unknown"].map(|path| client.post(path, Some(&json!({}))).expect("an answer").status);
    assert_eq!(statuses, [500, 200, 404]);
    assert_eq!(calls(), json!({ "capability": "send-transactional-template", "attempts": 2 }));
}

// blueprint-test: C4-7.missing-golden-file-fails
#[test]
fn missing_golden_file_fails() {
    let dir = std::env::temp_dir().join(format!("esdm-c4-golden-{}", std::process::id()));
    let conformance = dir.join("esdm-extensions/conformance");
    std::fs::create_dir_all(conformance.join("scenarios")).expect("a folder");
    std::fs::create_dir_all(dir.join("app")).expect("a folder");
    std::fs::write(conformance.join("scenarios/some.yaml"), "app: some\nmodel: none\ntargets: [rust-esdb]\nsteps: []\ncheckpoints: []\n").expect("a scenario");
    std::fs::write(conformance.join("registry.yaml"), "divergences: []\n").expect("a registry");
    let run = std::process::Command::new(env!("CARGO_BIN_EXE_esdm-conformance"))
        .args(["some", "--app-dir"])
        .arg(dir.join("app"))
        .arg("--extensions")
        .arg(dir.join("esdm-extensions"))
        .arg("--work-dir")
        .arg(dir.join("work"))
        .output()
        .expect("the runner");
    let _ = std::fs::remove_dir_all(&dir);
    let said = String::from_utf8_lossy(&run.stderr);
    assert!(run.status.code() == Some(1) && said.contains("no golden answers"), "{:?} {said}", run.status);
}
