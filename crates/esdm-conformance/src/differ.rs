//! Observations and their comparison against the golden answers (conformance README, step 7).

use crate::normalize::{self, Captures};
use crate::registry::Registry;
use anyhow::{Context, Result, bail};
use serde_json::{Map, Value};
use std::fmt::Write as _;
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Step,
    Checkpoint,
}

impl Kind {
    fn label(self) -> &'static str {
        match self {
            Kind::Step => "step",
            Kind::Checkpoint => "checkpoint",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    pub kind: Kind,
    pub name: String,
    /// `"<METHOD> <path>"` with the path as the scenario wrote it (placeholders unresolved).
    pub endpoint: String,
    pub status: Value,
    pub body: Value,
}

impl Record {
    pub fn key(&self) -> String {
        format!("{}#{}", self.endpoint, self.name)
    }

    fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert(self.kind.label().into(), Value::String(self.name.clone()));
        out.insert("endpoint".into(), Value::String(self.endpoint.clone()));
        out.insert("status".into(), self.status.clone());
        out.insert("body".into(), self.body.clone());
        Value::Object(out)
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Observations {
    pub steps: Vec<Record>,
    pub checkpoints: Vec<Record>,
}

/// The query an endpoint reads: `GET listing/find-companies?x=1` reads `find-companies`.
pub fn query_name(endpoint: &str) -> &str {
    let path = endpoint.split_once(' ').map_or(endpoint, |(_, p)| p);
    let path = path.split_once('?').map_or(path, |(p, _)| p);
    path.rsplit('/').next().unwrap_or_default()
}

impl Observations {
    pub fn records(&self) -> impl Iterator<Item = &Record> {
        self.steps.iter().chain(&self.checkpoints)
    }

    /// Applies step 6 to raw observations; it runs once at the end, when every capture is known.
    /// `ordered` names the queries whose `items` keep their order (they declare `sort`).
    pub fn normalized(&self, captures: &Captures, ordered: &[String]) -> Self {
        let apply = |r: &Record| Record {
            body: normalize::normalize_body(
                // Every read of the event tap is an events checkpoint, whatever its name, as in the other runners.
                (r.kind == Kind::Checkpoint).then_some(if r.endpoint == "GET _dev/events" { "events" } else { r.name.as_str() }),
                &r.body,
                captures,
                ordered.iter().any(|q| q == query_name(&r.endpoint)),
            ),
            ..r.clone()
        };
        Self {
            steps: self.steps.iter().map(apply).collect(),
            checkpoints: self.checkpoints.iter().map(apply).collect(),
        }
    }

    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("steps".into(), Value::Array(self.steps.iter().map(Record::to_json).collect()));
        out.insert(
            "checkpoints".into(),
            Value::Array(self.checkpoints.iter().map(Record::to_json).collect()),
        );
        Value::Object(out)
    }

    /// The golden file layout: four-space pretty JSON, unescaped unicode, trailing newline.
    pub fn to_pretty(&self) -> String {
        let mut buf = Vec::new();
        let formatter = serde_json::ser::PrettyFormatter::with_indent(b"    ");
        let mut ser = serde_json::Serializer::with_formatter(&mut buf, formatter);
        serde::Serialize::serialize(&self.to_json(), &mut ser).expect("JSON values always serialize");
        let mut text = String::from_utf8(buf).expect("serde_json writes UTF-8");
        text.push('\n');
        text
    }

    pub fn from_json(doc: &Value) -> Result<Self> {
        let read = |section: &str, kind: Kind| -> Result<Vec<Record>> {
            let Some(list) = doc.get(section) else { return Ok(Vec::new()) };
            let Some(list) = list.as_array() else { bail!("`{section}` is not a list") };
            list.iter()
                .map(|raw| {
                    let text = |key: &str| raw.get(key).and_then(Value::as_str).map(str::to_owned);
                    Ok(Record {
                        kind,
                        name: text(kind.label()).with_context(|| format!("a {section} record has no `{}`", kind.label()))?,
                        endpoint: text("endpoint").with_context(|| format!("a {section} record has no `endpoint`"))?,
                        status: raw.get("status").cloned().unwrap_or(Value::Null),
                        body: raw.get("body").cloned().unwrap_or(Value::Null),
                    })
                })
                .collect()
        };
        Ok(Self { steps: read("steps", Kind::Step)?, checkpoints: read("checkpoints", Kind::Checkpoint)? })
    }

    pub fn load(path: &Path) -> Result<Self> {
        let source = std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let doc: Value = serde_json::from_str(&source).with_context(|| format!("parsing {}", path.display()))?;
        Self::from_json(&doc).with_context(|| format!("reading {}", path.display()))
    }
}

/// Stands in for a missing field or record in a divergence.
pub const ABSENT: &str = "absent";
/// The field name of a divergence about a whole record being missing or extra.
pub const RECORD_FIELD: &str = "record";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Divergence {
    pub key: String,
    pub field: String,
    pub golden: String,
    pub got: String,
    /// The registry reason when the divergence is accepted.
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct Comparison {
    pub records: usize,
    pub failures: Vec<Divergence>,
    pub registered: Vec<Divergence>,
    /// Checkpoints that missed what the scenario itself expects of them.
    pub misses: usize,
}

impl Comparison {
    pub fn passed(&self) -> bool {
        self.failures.is_empty() && self.misses == 0
    }

    pub fn failing_records(&self) -> usize {
        let mut keys: Vec<&str> = self.failures.iter().map(|d| d.key.as_str()).collect();
        keys.sort_unstable();
        keys.dedup();
        keys.len()
    }

    /// One block per record, then one line per field, golden above got.
    pub fn render(&self) -> String {
        let mut out = String::new();
        render_group(&mut out, "registered", &self.registered);
        render_group(&mut out, "DIVERGENCE", &self.failures);
        out
    }

    pub fn summary(&self, app: &str, target: &str) -> String {
        if self.passed() {
            format!(
                "[OK] {app} [{target}]: {} records match the golden answers ({} registered divergences)",
                self.records,
                self.registered.len()
            )
        } else {
            format!(
                "[FAIL] {app} [{target}]: {} missed expectations, {} unregistered divergences in {} of {} records ({} registered)",
                self.misses,
                self.failures.len(),
                self.failing_records(),
                self.records,
                self.registered.len()
            )
        }
    }
}

fn render_group(out: &mut String, label: &str, divergences: &[Divergence]) {
    let mut last_key: Option<&str> = None;
    for d in divergences {
        if last_key != Some(d.key.as_str()) {
            let _ = writeln!(out, "  {label}  {}", d.key);
            last_key = Some(&d.key);
        }
        let _ = writeln!(out, "      {}", d.field);
        let _ = writeln!(out, "          golden: {}", d.golden);
        let _ = writeln!(out, "          got:    {}", d.got);
        if let Some(reason) = &d.reason {
            let _ = writeln!(out, "          reason: {}", reason.split_whitespace().collect::<Vec<_>>().join(" "));
        }
    }
}

/// Compares records by key, field by field over the union of leaf paths (golden order first).
pub fn compare(mine: &Observations, golden: &Observations, registry: &Registry, target: &str) -> Comparison {
    let mut result = Comparison { records: golden.records().count(), ..Default::default() };
    let mut unmatched: Vec<&Record> = mine.records().collect();
    let push = |result: &mut Comparison, mut d: Divergence| match registry.find(&d.key, &d.field, target) {
        Some(entry) => {
            d.reason = Some(entry.reason.clone());
            result.registered.push(d);
        }
        None => result.failures.push(d),
    };

    for want in golden.records() {
        let key = want.key();
        let Some(pos) = unmatched.iter().position(|r| r.kind == want.kind && r.key() == key) else {
            push(&mut result, divergence(&key, RECORD_FIELD, "present", ABSENT));
            continue;
        };
        let got = unmatched.remove(pos);
        let golden_fields = normalize::flatten(&want.status, &want.body);
        let got_fields = normalize::flatten(&got.status, &got.body);
        let lookup = |fields: &[(String, String)], name: &str| {
            fields.iter().find(|(f, _)| f == name).map(|(_, v)| v.clone())
        };
        let mut names: Vec<&String> = golden_fields.iter().map(|(f, _)| f).collect();
        names.extend(got_fields.iter().map(|(f, _)| f).filter(|f| lookup(&golden_fields, f).is_none()));
        for name in names {
            let a = lookup(&golden_fields, name).unwrap_or_else(|| ABSENT.to_owned());
            let b = lookup(&got_fields, name).unwrap_or_else(|| ABSENT.to_owned());
            if a != b {
                push(&mut result, divergence(&key, name, &a, &b));
            }
        }
    }
    for extra in unmatched {
        push(&mut result, divergence(&extra.key(), RECORD_FIELD, ABSENT, "present"));
    }
    result
}

fn divergence(key: &str, field: &str, golden: &str, got: &str) -> Divergence {
    Divergence { key: key.to_owned(), field: field.to_owned(), golden: golden.to_owned(), got: got.to_owned(), reason: None }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn record(kind: Kind, name: &str, endpoint: &str, status: u16, body: Value) -> Record {
        Record { kind, name: name.into(), endpoint: endpoint.into(), status: json!(status), body }
    }

    fn events(playhead: Value) -> Observations {
        Observations {
            steps: vec![record(Kind::Step, "add", "POST tasks/add-task", 200, json!({"id": "\u{ab}T1\u{bb}"}))],
            checkpoints: vec![record(
                Kind::Checkpoint,
                "events",
                "GET _dev/events",
                200,
                json!([{"aggregate": "task", "playhead": playhead}]),
            )],
        }
    }

    const ESDB_ONLY: &str = r#"
divergences:
  - endpoint: "GET _dev/events#*"
    field: "*playhead"
    targets: [nimbus]
    reason: ESDB has no playhead
"#;

    #[test]
    fn every_read_of_the_event_tap_is_normalized_as_events() {
        let raw = json!([{"id": "0", "aggregate": "Task", "event": "x.task.added", "playhead": 1, "payload": {}}]);
        let record = Record { kind: Kind::Checkpoint, name: "settled-event-stored".into(), endpoint: "GET _dev/events".into(), status: json!(200), body: raw };
        let obs = Observations { steps: Vec::new(), checkpoints: vec![record] }.normalized(&Captures::new(), &[]);
        // Normalizing only the checkpoint named `events` would keep the store id and the full type.
        assert_eq!(obs.checkpoints[0].body[0]["event"], "added");
        assert!(obs.checkpoints[0].body[0].get("id").is_none());
    }

    #[test]
    fn identical_observations_pass() {
        let c = compare(&events(json!(1)), &events(json!(1)), &Registry::default(), "rust-esdb");
        assert!(c.passed());
        assert_eq!(c.records, 2);
        assert!(c.summary("todo", "rust-esdb").starts_with("[OK] todo [rust-esdb]: 2 records"));
    }

    #[test]
    fn a_registered_divergence_is_masked_only_for_its_targets() {
        let registry = Registry::parse(ESDB_ONLY).unwrap();
        let nimbus = compare(&events(Value::Null), &events(json!(1)), &registry, "nimbus");
        assert!(nimbus.passed());
        assert_eq!(nimbus.registered.len(), 1);
        assert_eq!(nimbus.registered[0].field, "body[0].playhead");

        let rust = compare(&events(Value::Null), &events(json!(1)), &registry, "rust-esdb");
        assert!(!rust.passed());
        assert_eq!(rust.failures[0].golden, "1");
        assert_eq!(rust.failures[0].got, "null");
    }

    #[test]
    fn numbers_compare_by_their_json_text() {
        // The oracle compares canonical JSON, so 1 and 1.0 differ.
        let c = compare(&events(json!(1.0)), &events(json!(1)), &Registry::default(), "rust-esdb");
        assert_eq!(c.failures.len(), 1);
    }

    #[test]
    fn missing_and_extra_fields_both_fail() {
        let golden = Observations {
            steps: vec![record(Kind::Step, "s", "POST a", 409, json!({"error": "CONFLICT", "details": {"x": 1}}))],
            checkpoints: vec![],
        };
        let mine = Observations {
            steps: vec![record(Kind::Step, "s", "POST a", 409, json!({"error": "CONFLICT", "extra": true}))],
            checkpoints: vec![],
        };
        let c = compare(&mine, &golden, &Registry::default(), "rust-esdb");
        let fields: Vec<_> = c.failures.iter().map(|d| (d.field.as_str(), d.golden.as_str(), d.got.as_str())).collect();
        assert_eq!(fields, [("body.details.x", "1", ABSENT), ("body.extra", ABSENT, "true")]);
        assert_eq!(c.failing_records(), 1);
    }

    #[test]
    fn empty_list_differs_from_empty_object_and_from_null() {
        let one = |body: Value| Observations { steps: vec![record(Kind::Step, "s", "GET a", 200, body)], checkpoints: vec![] };
        assert!(!compare(&one(json!({})), &one(json!([])), &Registry::default(), "rust-esdb").passed());
        assert!(!compare(&one(Value::Null), &one(json!([])), &Registry::default(), "rust-esdb").passed());
    }

    #[test]
    fn records_match_by_key_not_by_position() {
        let a = record(Kind::Step, "a", "POST x", 200, json!({"id": 1}));
        let b = record(Kind::Step, "b", "POST x", 409, json!({"id": 2}));
        let golden = Observations { steps: vec![a.clone(), b.clone()], checkpoints: vec![] };
        let swapped = Observations { steps: vec![b, a], checkpoints: vec![] };
        assert!(compare(&swapped, &golden, &Registry::default(), "rust-esdb").passed());
    }

    #[test]
    fn a_missing_record_and_an_extra_record_fail() {
        let golden = Observations { steps: vec![record(Kind::Step, "a", "POST x", 200, json!(null))], checkpoints: vec![] };
        let mine = Observations { steps: vec![record(Kind::Step, "b", "POST x", 200, json!(null))], checkpoints: vec![] };
        let c = compare(&mine, &golden, &Registry::default(), "rust-esdb");
        let keys: Vec<_> = c.failures.iter().map(|d| (d.key.as_str(), d.golden.as_str())).collect();
        assert_eq!(keys, [("POST x#a", "present"), ("POST x#b", ABSENT)]);
    }

    #[test]
    fn a_step_does_not_stand_in_for_a_checkpoint_of_the_same_key() {
        let golden = Observations { steps: vec![], checkpoints: vec![record(Kind::Checkpoint, "l", "GET x", 200, json!([]))] };
        let mine = Observations { steps: vec![record(Kind::Step, "l", "GET x", 200, json!([]))], checkpoints: vec![] };
        assert!(!compare(&mine, &golden, &Registry::default(), "rust-esdb").passed());
    }

    #[test]
    fn render_groups_fields_under_their_record() {
        let golden = Observations { steps: vec![record(Kind::Step, "s", "POST a", 409, json!({"e": "X"}))], checkpoints: vec![] };
        let mine = Observations { steps: vec![record(Kind::Step, "s", "POST a", 200, json!({"e": "Y"}))], checkpoints: vec![] };
        let text = compare(&mine, &golden, &Registry::default(), "rust-esdb").render();
        assert_eq!(text.matches("DIVERGENCE  POST a#s").count(), 1);
        assert!(text.contains("      status\n          golden: 409\n          got:    200\n"));
        assert!(text.contains("      body.e\n          golden: \"X\"\n          got:    \"Y\"\n"));
    }

    #[test]
    fn golden_round_trips_through_the_record_dump() {
        let obs = events(json!(2));
        let parsed: Value = serde_json::from_str(&obs.to_pretty()).unwrap();
        assert_eq!(Observations::from_json(&parsed).unwrap(), obs);
        assert!(obs.to_pretty().contains("\n    \"steps\": [\n        {\n            \"step\": \"add\","));
        assert!(obs.to_pretty().contains("\u{ab}T1\u{bb}"), "unicode stays unescaped like the oracle's dump");
    }

    #[test]
    fn the_todo_golden_file_parses() {
        let path = crate::default_extensions_dir().join("conformance/golden/todo.observations.json");
        if !path.is_file() {
            return;
        }
        let golden = Observations::load(&path).unwrap();
        // Seven writes plus the malformed-id probe.
        assert_eq!(golden.steps.len(), 8);
        assert!(golden.steps.iter().any(|r| r.key().contains("rename-malformed")));
        assert!(golden.checkpoints.iter().any(|r| r.key() == "GET tasks/get-task?id=$T1#get-t1"));
        assert!(compare(&golden, &golden, &Registry::default(), "rust-esdb").passed());
    }
}
