//! The C4 runner contract (conformance README, "Runner contract", steps 1 to 7).

use crate::compose::{self, Stack};
use crate::differ::{self, Comparison, Kind, Observations, Record};
use crate::http::{Client, Reply};
use crate::mock::{self, Mock};
use crate::normalize::{self, Captures};
use crate::registry::Registry;
use anyhow::{Context, Result, bail};
use serde_json::Value;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::thread::sleep;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// The generation step, injected so the generator crate plugs itself in.
pub trait Generate {
    /// Writes the app for the model in `model_dir` to `out_dir`; `out_dir` then holds `compose.yaml`.
    fn generate(&self, model_dir: &Path, out_dir: &Path) -> Result<()>;
}

pub enum AppSource<'a> {
    Generate(&'a dyn Generate),
    /// An already generated app directory (holding `compose.yaml`); generation is skipped.
    Prebuilt(PathBuf),
}

pub const TARGET: &str = "rust-esdb";
pub const BASE_PORT: u16 = 18150;

#[derive(Debug, Clone)]
pub struct Options {
    /// The `esdm-extensions` checkout; its parent is the workspace the scenario `model:` is relative to.
    pub extensions_dir: PathBuf,
    /// Each run gets its own subdirectory here.
    pub work_dir: PathBuf,
    pub target: String,
    pub port: u16,
    pub keep: bool,
    /// Run even when the scenario's `targets:` does not list this target.
    pub force: bool,
    /// Write the normalized observations without comparing (golden files are never written).
    pub record: bool,
    pub boot_timeout: Duration,
    pub converge_timeout: Duration,
    pub poll_timeout: Duration,
    pub interval: Duration,
}

impl Options {
    pub fn new(extensions_dir: PathBuf, work_dir: PathBuf) -> Self {
        Self {
            extensions_dir,
            work_dir,
            target: TARGET.to_owned(),
            port: BASE_PORT,
            keep: false,
            force: false,
            record: false,
            boot_timeout: Duration::from_secs(300),
            converge_timeout: Duration::from_secs(90),
            poll_timeout: Duration::from_secs(45),
            interval: Duration::from_secs(1),
        }
    }
}

#[derive(Debug)]
pub enum Outcome {
    Skipped { reason: String },
    Recorded { observations: PathBuf },
    Compared { comparison: Comparison, observations: PathBuf },
}

impl Outcome {
    pub fn passed(&self) -> bool {
        match self {
            Outcome::Compared { comparison, .. } => comparison.passed(),
            Outcome::Skipped { .. } | Outcome::Recorded { .. } => true,
        }
    }
}

/// Runs each app in turn, app N on `opts.port + N`; returns the process exit code.
pub fn run_all(apps: &[String], source: &AppSource, opts: &Options) -> i32 {
    let mut code = 0;
    for (i, app) in apps.iter().enumerate() {
        let mut app_opts = opts.clone();
        app_opts.port = opts.port.saturating_add(u16::try_from(i).unwrap_or(u16::MAX));
        match run_app(app, source, &app_opts) {
            Ok(outcome) if outcome.passed() => {}
            Ok(_) => code = 1,
            Err(e) => {
                eprintln!("[ERROR] {app} [{}]: {e:#}", opts.target);
                code = 1;
            }
        }
    }
    code
}

pub fn run_app(app: &str, source: &AppSource, opts: &Options) -> Result<Outcome> {
    let conformance = opts.extensions_dir.join("conformance");
    let scenario_path = conformance.join(format!("scenarios/{app}.yaml"));
    let scenario = crate::yaml::parse(
        &std::fs::read_to_string(&scenario_path).with_context(|| format!("no scenario {}", scenario_path.display()))?,
    )
    .with_context(|| format!("parsing {}", scenario_path.display()))?;

    let listed = scenario
        .get("targets")
        .and_then(Value::as_array)
        .is_some_and(|t| t.iter().any(|x| x.as_str() == Some(&opts.target)));
    if !listed {
        if !opts.force {
            let reason = format!("scenario {app:?} does not list target {:?}", opts.target);
            println!("skip: {reason}");
            return Ok(Outcome::Skipped { reason });
        }
        println!("note: scenario {app:?} does not list target {:?}; running it anyway (--force)", opts.target);
    }

    let golden_path = conformance.join(format!("golden/{app}.observations.json"));
    let golden = if opts.record {
        None
    } else {
        Some(Observations::load(&golden_path).context("no golden answers (use --record to just observe)")?)
    };
    let registry = Registry::load(&conformance.join("registry.yaml"))?;

    let run_id = run_id();
    let run_dir = opts.work_dir.join(format!("{app}-{run_id}"));
    std::fs::create_dir_all(&run_dir).with_context(|| format!("creating {}", run_dir.display()))?;

    let workspace = opts.extensions_dir.canonicalize()?.parent().map(Path::to_path_buf).unwrap_or_default();
    let model_dir = workspace.join(scenario.get("model").and_then(Value::as_str).context("the scenario has no `model:`")?);
    if !model_dir.is_dir() {
        bail!("canonical model not found: {}", model_dir.display());
    }
    let app_dir = match source {
        AppSource::Prebuilt(dir) => dir.canonicalize().with_context(|| format!("no app directory {}", dir.display()))?,
        AppSource::Generate(generator) => {
            let out_dir = run_dir.join("app");
            println!("  model  {}", model_dir.display());
            generator.generate(&model_dir, &out_dir).context("generation failed")?;
            out_dir
        }
    };
    let mut files = compose::compose_files(&app_dir);
    let compose_file = files.first().with_context(|| format!("no compose.yaml in {}", app_dir.display()))?;
    let compose_doc = crate::yaml::parse(&std::fs::read_to_string(compose_file)?)?;
    let overlay = run_dir.join("compose.c4.yaml");
    // The mock sits at the end of the target's port slice, clear of the apps of one run.
    let mock = match scenario.get("wiring").and_then(Value::as_str) {
        Some(dir) => {
            let port = opts.port.saturating_add(9);
            let mock = Mock::start(port, mock::Wiring::load(&workspace.join(dir))?)?;
            println!("  mock   outbound systems on port {port}");
            Some((mock, port))
        }
        None => None,
    };
    let env = mock.as_ref().map(|(m, port)| m.wiring().environment(&format!("http://host.docker.internal:{port}"))).unwrap_or_default();
    let mock = mock.map(|(m, _)| m);
    std::fs::write(&overlay, compose::override_yaml(&compose_doc, opts.port, &env)?)?;
    files.push(overlay);

    TcpListener::bind(("127.0.0.1", opts.port))
        .with_context(|| format!("host port {} is taken; pass another --port", opts.port))?;

    let project = format!("c4-{}-{}-{run_id}", opts.target, app).to_lowercase().replace(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_', "-");
    println!("\nC4 {app} [{}] on port {}", opts.target, opts.port);
    println!("  app    {}", app_dir.display());
    println!("  run    {}", run_dir.display());

    let mut stack = Stack::new(project, app_dir, files, run_dir.join("compose.log"), opts.keep);
    println!("  booting compose project {} (build output in compose.log)", stack.project());
    stack.up()?;

    let client = Client::new(opts.port);
    if !wait_ready(&client, opts.boot_timeout) {
        stack.print_logs();
        bail!("api did not take queries and commands within {}s", opts.boot_timeout.as_secs());
    }
    println!("  ready, running {} steps", scenario.get("steps").and_then(Value::as_array).map_or(0, Vec::len));

    let mut captures = Captures::new();
    let steps = run_steps(&client, list(&scenario, "steps"), &mut captures, opts)?;
    let points = list(&scenario, "checkpoints");
    let (checkpoints, misses) = if points.iter().any(|cp| cp.get("post").is_some()) {
        sequential(&client, points, &captures, opts, mock.as_ref())?
    } else {
        let (records, settled) = converge(|| read_checkpoints(&client, points, &captures, mock.as_ref()), opts)?;
        if !settled {
            println!("  WARN checkpoints did not stabilize within {}s", opts.converge_timeout.as_secs());
        }
        (records, 0)
    };
    let ordered = sorted_queries(&model_dir);
    let observations = Observations { steps, checkpoints }.normalized(&captures, &ordered);

    let dump = run_dir.join("observations.json");
    std::fs::write(&dump, observations.to_pretty())?;
    drop(stack);

    let Some(golden) = golden else {
        println!("[RECORDED] {app} [{}]: {}", opts.target, dump.display());
        return Ok(Outcome::Recorded { observations: dump });
    };
    let comparison = Comparison { misses, ..differ::compare(&observations, &golden, &registry, &opts.target) };
    print!("{}", comparison.render());
    println!("{}", comparison.summary(app, &opts.target));
    println!("  observations  {}", dump.display());
    Ok(Outcome::Compared { comparison, observations: dump })
}

/// The queries of the canonical model that declare a `sort` parameter (0008 section 7).
pub fn sorted_queries(model_dir: &Path) -> Vec<String> {
    let mut files = Vec::new();
    let mut dirs = vec![model_dir.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "yaml" || e == "yml") {
                files.push(path);
            }
        }
    }
    let mut out = Vec::new();
    for file in files {
        let Ok(source) = std::fs::read_to_string(&file) else { continue };
        for doc in crate::yaml::parse_all(&source).unwrap_or_default() {
            if doc.get("kind").and_then(Value::as_str) == Some("query")
                && doc.pointer("/parameters/properties/sort").is_some()
                && let Some(name) = doc.get("name").and_then(Value::as_str)
            {
                out.push(name.to_owned());
            }
        }
    }
    out
}

fn list<'a>(scenario: &'a Value, key: &str) -> &'a [Value] {
    scenario.get(key).and_then(Value::as_array).map(Vec::as_slice).unwrap_or_default()
}

fn text<'a>(node: &'a Value, key: &str) -> Option<&'a str> {
    node.get(key).and_then(Value::as_str)
}

fn run_id() -> String {
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or_default();
    format!("{secs}-{}", std::process::id())
}

fn wait_ready(client: &Client, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if client.get("health/ready").is_ok_and(|r| r.status == 200) {
            return true;
        }
        sleep(Duration::from_secs(2));
    }
    false
}

fn run_steps(client: &Client, steps: &[Value], captures: &mut Captures, opts: &Options) -> Result<Vec<Record>> {
    let mut records = Vec::new();
    for step in steps {
        let name = text(step, "name").context("a step has no `name`")?;
        let (endpoint, reply) = if let Some(path) = text(step, "post") {
            let body = step.get("body").map(|b| captures.resolve_value(b));
            let reply = client.post(&captures.resolve(path), body.as_ref())?;
            (format!("POST {path}"), reply)
        } else if let Some(path) = text(step, "get") {
            (format!("GET {path}"), get_step(client, step, &captures.resolve(path), opts)?)
        } else {
            bail!("step {name:?} has neither `post` nor `get`");
        };
        capture(step, &reply.body, captures);
        records.push(Record { kind: Kind::Step, name: name.to_owned(), endpoint, status: reply.status.into(), body: reply.body });
    }
    Ok(records)
}

/// What a step and its answer add to the captures. An id a POST minted is captured under the step's own name when the
/// step names none, so no id of one target reaches a golden file.
pub fn capture(step: &Value, answer: &Value, captures: &mut Captures) {
    let named = text(step, "capture");
    if step.get("post").is_some() {
        if let (Some(id), Some(name)) = (answer.get("id").and_then(Value::as_str), named.or_else(|| text(step, "name")))
            && (named.is_some() || !captures.contains_value(id))
        {
            captures.insert(name, id);
        }
    } else if let Some(name) = named {
        capture_from_rows(step, name, answer, captures);
    }
}

/// A GET step; with `poll: true` it re-reads until the list has what the step waits for, or time runs out.
fn get_step(client: &Client, step: &Value, path: &str, opts: &Options) -> Result<Reply> {
    let poll = step.get("poll").and_then(Value::as_bool).unwrap_or(false);
    let timeout = step.get("poll_timeout").and_then(Value::as_u64).map_or(opts.poll_timeout, Duration::from_secs);
    let deadline = Instant::now() + timeout;
    loop {
        let reply = client.get(path)?;
        if !poll || has_rows(step, &reply.body) || Instant::now() >= deadline {
            return Ok(reply);
        }
        sleep(opts.interval);
    }
}

/// `min_rows` rows, and one of them with all values of `row_has`.
fn has_rows(step: &Value, body: &Value) -> bool {
    let list = row_list(body);
    let enough = list.len() as u64 >= step.get("min_rows").and_then(Value::as_u64).unwrap_or(1);
    let wanted = step.get("row_has").and_then(Value::as_object);
    enough && wanted.is_none_or(|w| list.iter().any(|row| w.iter().all(|(k, v)| row.get(k).unwrap_or(&Value::Null) == v)))
}

/// The rows of a list body, or of the `items` of a `{ items, total }` answer (0008).
fn row_list(body: &Value) -> &[Value] {
    body.as_array().or_else(|| body.get("items").and_then(Value::as_array)).map_or(&[], Vec::as_slice)
}

fn rows(body: &Value) -> usize {
    row_list(body).len()
}

/// Captures `capture_field` of the first row, by canonical order, whose value is not captured yet.
pub fn capture_from_rows(step: &Value, capture: &str, body: &Value, captures: &mut Captures) {
    let field = text(step, "capture_field").unwrap_or("id");
    // Every list answers `{ items, total }` (0008), older goldens a bare array.
    let list = body.get("items").unwrap_or(body).clone();
    let Value::Array(rows) = normalize::sort_if_list(list) else { return };
    let fresh = rows
        .iter()
        .filter_map(|row| row.get(field).and_then(Value::as_str))
        .find(|value| !captures.contains_value(value))
        .map(str::to_owned);
    if let Some(value) = fresh {
        captures.insert(capture, &value);
    }
}

/// Equal reads that end the wait; an empty list has to stay empty longer, since its row may still be on the way.
const REPEATS: usize = 2;
const REPEATS_WHILE_EMPTY: usize = 10;

/// Reads all checkpoints as one snapshot until they settle; false when the time ran out first.
pub fn converge(mut read: impl FnMut() -> Result<Vec<Record>>, opts: &Options) -> Result<(Vec<Record>, bool)> {
    let deadline = Instant::now() + opts.converge_timeout;
    let (mut last, mut repeats) = (None, 0);
    loop {
        let records = read()?;
        let now = Some(snapshot(&records));
        repeats = if now == last { repeats + 1 } else { 0 };
        last = now;
        let empty = |r: &Record| (r.body.is_array() || r.body.get("items").is_some_and(Value::is_array)) && rows(&r.body) == 0;
        let enough = if records.iter().any(empty) { REPEATS_WHILE_EMPTY } else { REPEATS };
        if repeats >= enough || Instant::now() >= deadline {
            return Ok((records, repeats >= enough));
        }
        sleep(opts.interval);
    }
}

fn snapshot(records: &[Record]) -> Vec<(Value, String)> {
    records.iter().map(|r| (r.status.clone(), normalize::canonical(&r.body))).collect()
}

fn read_checkpoints(client: &Client, checkpoints: &[Value], captures: &Captures, mock: Option<&Mock>) -> Result<Vec<Record>> {
    checkpoints.iter().map(|cp| read_checkpoint(client, cp, captures, mock)).collect()
}

/// One GET checkpoint; `mock/...` paths are answered by the harness's own mock.
fn read_checkpoint(client: &Client, cp: &Value, captures: &Captures, mock: Option<&Mock>) -> Result<Record> {
    let name = text(cp, "name").context("a checkpoint has no `name`")?;
    let path = text(cp, "get").with_context(|| format!("checkpoint {name:?} has neither `get` nor `post`"))?;
    let reply = match mock.filter(|_| path.starts_with("mock/")) {
        Some(mock) => Reply { status: 200, body: mock.read(path) },
        None => client.get(&captures.resolve(path))?,
    };
    Ok(Record { kind: Kind::Checkpoint, name: name.to_owned(), endpoint: format!("GET {path}"), status: reply.status.into(), body: reply.body })
}

/// Checkpoints that write (a webhook `post`) run once each, in order. A read waits until its own
/// expectation holds, or else until two reads agree.
fn sequential(client: &Client, checkpoints: &[Value], captures: &Captures, opts: &Options, mock: Option<&Mock>) -> Result<(Vec<Record>, usize)> {
    let mut records = Vec::new();
    let mut misses = 0;
    for cp in checkpoints {
        let name = text(cp, "name").context("a checkpoint has no `name`")?;
        let record = if let Some(path) = text(cp, "post") {
            let body = cp.get("body").map(|b| captures.resolve_value(b)).unwrap_or(Value::Null);
            let raw = if body.is_null() { String::new() } else { body.to_string() };
            let signed = cp.get("signed").and_then(Value::as_bool).unwrap_or(false);
            let header = mock.map_or("X-Signature", |m| m.wiring().signature_header(path));
            let headers = if signed { vec![(header, mock::sign(raw.as_bytes()))] } else { Vec::new() };
            let reply = client.post_raw(&captures.resolve(path), &raw, &headers)?;
            Record { kind: Kind::Checkpoint, name: name.to_owned(), endpoint: format!("POST {path}"), status: reply.status.into(), body: reply.body }
        } else if expectation(cp, &read_checkpoint(client, cp, captures, mock)?).is_none() {
            converge(|| Ok(vec![read_checkpoint(client, cp, captures, mock)?]), opts)?.0.remove(0)
        } else {
            let deadline = Instant::now() + opts.converge_timeout;
            loop {
                let record = read_checkpoint(client, cp, captures, mock)?;
                if expectation(cp, &record) == Some(true) || Instant::now() >= deadline {
                    break record;
                }
                sleep(opts.interval);
            }
        };
        if expectation(cp, &record) == Some(false) {
            misses += 1;
            println!("  MISS checkpoint {name}: the scenario expects {}", expected_text(cp));
        }
        records.push(record);
    }
    Ok((records, misses))
}

fn expected_text(cp: &Value) -> String {
    ["expect", "contains", "count"].iter().filter_map(|k| cp.get(*k).map(|v| format!("{k} {v}"))).collect::<Vec<_>>().join(", ")
}

/// The scenario's own expectation of a checkpoint (`expect`, `contains`, `count`), if it has one.
pub fn expectation(cp: &Value, record: &Record) -> Option<bool> {
    if let Some(expect) = cp.get("expect") {
        return Some(match expect {
            Value::Number(n) => record.status.as_u64() == n.as_u64(),
            Value::Object(fields) => fields.iter().all(|(k, v)| record.body.get(k) == Some(v)),
            other => record.body == *other,
        });
    }
    if let Some(needle) = cp.get("contains").and_then(Value::as_str) {
        return Some(record.body.to_string().contains(needle));
    }
    if let Some(count) = cp.get("count").and_then(Value::as_u64) {
        return Some(rows(&record.body) as u64 == count);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn record(status: u16, body: Value) -> Record {
        Record { kind: Kind::Checkpoint, name: "x".into(), endpoint: "GET x".into(), status: status.into(), body }
    }

    #[test]
    fn a_polled_read_waits_for_its_row() {
        let step = json!({"row_has": {"minimum": 2, "note": null}});
        assert!(!has_rows(&step, &json!([{"minimum": 1}])));
        assert!(!has_rows(&step, &json!([{"minimum": 2, "note": "x"}])));
        assert!(has_rows(&step, &json!({"items": [{"minimum": 1}, {"minimum": 2}], "total": 2})));
        assert!(!has_rows(&json!({"min_rows": 2, "row_has": {"minimum": 2}}), &json!([{"minimum": 2}])));
        assert!(has_rows(&json!({}), &json!([{}])) && !has_rows(&json!({}), &json!([])));
    }

    #[test]
    fn expectations_read_status_fields_text_and_row_counts() {
        assert_eq!(expectation(&json!({"expect": 401}), &record(401, Value::Null)), Some(true));
        assert_eq!(expectation(&json!({"expect": 200}), &record(404, Value::Null)), Some(false));
        let calls = record(200, json!({"capability": "send", "attempts": 2}));
        assert_eq!(expectation(&json!({"expect": {"attempts": 2}}), &calls), Some(true));
        assert_eq!(expectation(&json!({"expect": {"attempts": 1}}), &calls), Some(false));
        assert_eq!(expectation(&json!({"contains": "settled"}), &record(200, json!([{"type": "x.settled"}]))), Some(true));
        assert_eq!(expectation(&json!({"count": 2}), &record(200, json!([1, 2]))), Some(true));
        assert_eq!(expectation(&json!({"count": 2}), &record(200, json!({"items": [1], "total": 2}))), Some(false));
        assert_eq!(expectation(&json!({}), &record(200, Value::Null)), None);
    }
}
