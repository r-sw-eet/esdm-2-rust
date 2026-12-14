//! What the generator writes and says: the compose file, modules.json and its command line.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

use esdm_model::{Lifecycle, ModelError, lifecycle_from_name, load_model};
use serde_json::{Value, json};
use yaml_rust2::{Yaml, YamlLoader};

#[allow(dead_code)]
#[path = "apps/models.rs"]
mod models;

use models::{Places, aggregate, command, event, model_of, string};

const TARGETS: [(&str, &str); 2] = [("rust-eventsourcingdb", "rust-esdb"), ("rust-postgres", "rust-postgres")];
const APPS: [&str; 12] = ["commerce", "courses", "directory", "external-systems", "factory", "library", "manufacturing", "orders", "search", "todo", "trials", "users"];

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The spec folder: `$ESDM_EXTENSIONS`, else the copy pinned by `scripts/spec-pin.sh`.
fn family() -> PathBuf {
    let dir = std::env::var_os("ESDM_EXTENSIONS").map_or_else(|| root().join("../esdm-extensions-pin/v0.3.1/esdm-extensions"), PathBuf::from);
    assert!(dir.is_dir(), "no spec folder at {}: run scripts/spec-pin.sh", dir.display());
    dir
}

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!("esdmgen-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
        std::fs::create_dir_all(dir.join("model")).expect("a folder");
        Self(dir)
    }

    fn with(model: &str) -> Self {
        let folder = Self::new();
        std::fs::write(folder.0.join("model/model.esdm.yaml"), model).expect("a model");
        folder
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Ran {
    code: Option<i32>,
    stdout: String,
    said: String,
}

fn esdmgen(args: &[&str]) -> Ran {
    let out = Command::new(env!("CARGO_BIN_EXE_esdmgen")).env("ESDM_BIN", root().join("tools/esdm")).args(args).output().expect("the generator runs");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    Ran { code: out.status.code(), said: stdout.clone() + &String::from_utf8_lossy(&out.stderr), stdout }
}

/// Generates the model of a folder into its `out`; also says whether anything was written.
fn generate(folder: &Folder, target: &str, flags: &[&str]) -> (Ran, bool) {
    let dir = folder.0.to_str().expect("a path");
    let out = folder.0.join("out");
    let _ = std::fs::remove_dir_all(&out);
    let ran = esdmgen(&[&["generate", dir, "--target", target, "--out", out.to_str().expect("a path")], flags].concat());
    (ran, out.exists())
}

fn example(app: &str, target: (&str, &str), to: &Folder) -> PathBuf {
    let out = to.0.join(app);
    let ran = esdmgen(&["generate", root().join("examples").join(app).to_str().expect("a path"), "--skip-lint", "--target", target.0, "--out", out.to_str().expect("a path")]);
    assert_eq!(ran.code, Some(0), "{app}: {}", ran.said);
    out.join(target.1)
}

fn compose(target: (&str, &str)) -> Yaml {
    let folder = Folder::new();
    let text = std::fs::read_to_string(example("library", target, &folder).join("compose.yaml")).expect("the compose file");
    YamlLoader::load_from_str(&text).expect("YAML").remove(0)
}

/// What `docker compose` makes of the app's files, with only these variables of the secrets.
fn docker(dir: &Path, args: &[&str], secret: Option<(&str, &str)>) -> Ran {
    let mut run = Command::new("docker");
    run.arg("compose").args(args).current_dir(dir).env_remove("ESDB_API_TOKEN").env_remove("POSTGRES_PASSWORD").envs(secret);
    let out = run.output().expect("docker");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    Ran { code: out.status.code(), said: stdout.clone() + &String::from_utf8_lossy(&out.stderr), stdout }
}

fn merged(dir: &Path, files: &[&str], secret: Option<(&str, &str)>) -> Value {
    let ran = docker(dir, &[files, &["config", "--format", "json"]].concat(), secret);
    assert_eq!(ran.code, Some(0), "{}", ran.said);
    serde_json::from_str::<Value>(&ran.stdout).expect("JSON")["services"].take()
}

fn texts(list: &Yaml) -> Vec<&str> {
    list.as_vec().expect("a list").iter().map(|v| v.as_str().expect("a text")).collect()
}

fn stores(file: &Yaml) -> Vec<&str> {
    file["services"].as_hash().expect("services").iter().filter(|(_, s)| s["build"].is_badvalue()).map(|(name, _)| name.as_str().expect("a name")).collect()
}

// blueprint-test: R7-12.app-starts-after-healthy-stores
#[test]
fn app_starts_after_healthy_stores() {
    for target in TARGETS {
        let file = compose(target);
        assert_eq!(stores(&file), ["eventstore", "readstore"]);
        for store in stores(&file) {
            assert!(texts(&file["services"][store]["healthcheck"]["test"]).len() > 1, "{store}");
        }
        for role in ["api", "worker"] {
            let waits: BTreeMap<_, _> = file["services"][role]["depends_on"].as_hash().expect("stores").iter().map(|(s, on)| (s.as_str(), on["condition"].as_str())).collect();
            assert_eq!(waits, stores(&file).into_iter().map(|s| (Some(s), Some("service_healthy"))).collect(), "{role}");
        }
    }
}

// blueprint-test: R7-12.store-data-is-on-named-volumes
#[test]
fn store_data_is_on_named_volumes() {
    for target in TARGETS {
        let file = compose(target);
        let esdb = target.1 == "rust-esdb";
        for (store, data) in [("eventstore", if esdb { "/var/lib/esdb" } else { "/var/lib/postgresql/data" }), ("readstore", "/data/db")] {
            let volumes: Vec<&str> = texts(&file["services"][store]["volumes"]).into_iter().filter_map(|v| v.strip_suffix(data)?.strip_suffix(':')).collect();
            assert_eq!(volumes.len(), 1, "{store}");
            assert!(!file["volumes"].as_hash().expect("volumes").keys().all(|k| k.as_str() != Some(volumes[0])), "{store}: {} is not named", volumes[0]);
        }
        if esdb {
            let command = texts(&file["services"]["eventstore"]["command"]);
            assert!(command.contains(&"--data-directory=/var/lib/esdb") && !command.iter().any(|c| c.contains("temporary")), "{command:?}");
        }
    }
}

// blueprint-test: R7-12.postgresql-is-healthy-on-tcp
#[test]
fn postgresql_is_healthy_on_tcp() {
    let file = compose(TARGETS[1]);
    let check = texts(&file["services"]["eventstore"]["healthcheck"]["test"]).join(" ");
    assert!(check.contains("pg_isready ") && check.contains(" -h 127.0.0.1"), "{check}");
}

// blueprint-test: R7-12.one-token-for-store-app-and-healthcheck
#[test]
fn one_token_for_store_app_and_healthcheck() {
    let folder = Folder::new();
    let services = merged(&example("library", TARGETS[0], &folder), &[], None);
    let check: Vec<&str> = services["eventstore"]["healthcheck"]["test"].as_array().expect("a check").iter().filter_map(Value::as_str).collect();
    let tokens = [
        services["eventstore"]["command"].as_array().expect("a command").iter().find_map(|c| c.as_str()?.strip_prefix("--api-token=")),
        check.iter().position(|c| *c == "--api-token").map(|at| check[at + 1]),
        services["api"]["environment"]["ESDB_API_TOKEN"].as_str(),
        services["worker"]["environment"]["ESDB_API_TOKEN"].as_str(),
    ];
    assert!(tokens.iter().all(|t| *t == tokens[0]) && tokens[0].is_some_and(|t| t.len() >= 32), "{tokens:?}");
}

// blueprint-test: R10-18.compose-is-safe-to-deploy
#[test]
fn compose_is_safe_to_deploy() {
    for target in TARGETS {
        let folder = Folder::new();
        let dir = example("courses", target, &folder);
        assert!(!std::fs::read_to_string(dir.join("compose.yaml")).expect("the compose file").contains("DEV_CONSOLE"));
        let services = merged(&dir, &[], None);
        let switched: Vec<_> = services.as_object().expect("services").iter().map(|(name, s)| (name.as_str(), s["environment"]["DEV_CONSOLE"].as_str())).collect();
        assert_eq!(BTreeMap::from_iter(switched), BTreeMap::from([("api", Some("true")), ("eventstore", None), ("readstore", None), ("worker", None)]));
    }
}

// blueprint-test: R11-22.compose-waits-for-the-stop
#[test]
fn compose_waits_for_the_stop() {
    for target in TARGETS {
        let file = compose(target);
        assert_eq!(["api", "worker"].map(|role| file["services"][role]["stop_grace_period"].as_str()), [Some("15s"); 2], "{target:?}");
    }
}

/// Removes what a test started, also when it fails.
struct Stack<'a> {
    dir: &'a Path,
    project: String,
    secret: (&'a str, &'a str),
}

impl Drop for Stack<'_> {
    fn drop(&mut self) {
        docker(self.dir, &["-p", &self.project, "-f", "compose.yaml", "down", "-v", "--remove-orphans"], Some(self.secret));
    }
}

fn published(services: &Value) -> BTreeMap<&str, Vec<String>> {
    let of = |s: &Value| s["ports"].as_array().into_iter().flatten().map(|p| format!("{}:{}", p["host_ip"].as_str().unwrap_or("*"), p["target"])).collect();
    services.as_object().expect("services").iter().map(|(name, s)| (name.as_str(), of(s))).collect()
}

// blueprint-test: R11-23.compose-needs-its-secret
#[test]
fn compose_needs_its_secret() {
    for (target, name, known, port) in [(TARGETS[0], "ESDB_API_TOKEN", "dev-insecure", 3000), (TARGETS[1], "POSTGRES_PASSWORD", ":app@", 5432)] {
        let folder = Folder::new();
        let dir = example("library", target, &folder);
        let value = format!("{:032}x{}", std::process::id(), port);
        let project = format!("{}-{}-{port}", std::env::var("ESDM_IT_PREFIX").unwrap_or_else(|_| "esdm-rust-it".to_owned()), std::process::id());
        let stack = Stack { dir: &dir, project: project.clone(), secret: (name, &value) };
        let up = |secret| docker(&dir, &["-p", &project, "-f", "compose.yaml", "up", "-d", "--wait", "--wait-timeout", "90", "eventstore"], secret);
        let none = up(None);
        assert!(none.code != Some(0) && none.said.contains(name), "{}", none.said);
        let empty = docker(&dir, &["-p", &project, "-f", "compose.yaml", "up", "-d", "--wait", "--wait-timeout", "10", "eventstore"], Some((name, "")));
        assert_ne!(empty.code, Some(0), "it started with an empty secret");
        let given = up(Some(stack.secret));
        assert_eq!(given.code, Some(0), "{}", given.said);

        let deployed = merged(&dir, &["-f", "compose.yaml"], Some(stack.secret));
        let only = |ports: [&[String]; 3]| BTreeMap::from([("api", ports[0].to_vec()), ("eventstore", ports[1].to_vec()), ("readstore", ports[2].to_vec()), ("worker", Vec::new())]);
        assert_eq!(published(&deployed), only([&["*:8080".to_owned()], &[], &[]]));
        let local = merged(&dir, &[], None);
        assert_eq!(published(&local), only([&["127.0.0.1:8080".to_owned()], &[format!("127.0.0.1:{port}")], &["127.0.0.1:27017".to_owned()]]));
        for (services, secret) in [(&deployed, value.as_str()), (&local, known)] {
            for role in ["api", "worker"] {
                let set = &services[role]["environment"];
                let used = set["ESDB_API_TOKEN"].as_str().or(set["DATABASE_URL"].as_str()).unwrap_or_default();
                assert!(used.contains(secret), "{role}: the secret is another one");
            }
        }
    }
}

// blueprint-test: R10-19.files-of-the-last-generation-go
#[test]
fn files_of_the_last_generation_go() {
    for target in TARGETS {
        let folder = Folder::new();
        let out = folder.0.join("app");
        let model = folder.0.join("model/courses.esdm.yaml");
        let source = family().join("examples/courses/model");
        for file in std::fs::read_dir(&source).expect("the model") {
            let file = file.expect("a file").path();
            std::fs::copy(&file, folder.0.join("model").join(file.file_name().expect("a name"))).expect("a copy");
        }
        let list = out.join(target.1).join(".generated-files");
        let written = || {
            let ran = esdmgen(&["generate", folder.0.to_str().expect("a path"), "--skip-lint", "--target", target.0, "--out", out.to_str().expect("a path")]);
            assert_eq!(ran.code, Some(0), "{}", ran.said);
            std::fs::read_to_string(&list).expect("the list").lines().map(str::to_owned).collect::<Vec<_>>()
        };
        let first = written();
        let (mine, outside) = (out.join(target.1).join("src/mine.rs"), out.join("keep"));
        for file in [&mine, &outside] {
            std::fs::write(file, "mine").expect("a file of the user");
        }
        std::fs::write(&list, first.join("\n") + "\n../keep\n").expect("the list");
        let text = std::fs::read_to_string(&model).expect("the model");
        let without: Vec<&str> = text.split("\n---\n").filter(|d| !d.contains("kind: policy")).collect();
        std::fs::write(&model, without.join("\n---\n")).expect("the model");
        let second = written();
        let gone: Vec<&String> = first.iter().filter(|f| !second.contains(f)).collect();
        assert_eq!(gone, ["src/policies.rs"]);
        assert!(!out.join(target.1).join("src/policies.rs").exists() && mine.exists() && outside.exists());
        let mut there = Vec::new();
        let mut folders = vec![out.join(target.1)];
        while let Some(at) = folders.pop() {
            for entry in std::fs::read_dir(at).expect("a folder") {
                let path = entry.expect("an entry").path();
                if path.is_dir() { folders.push(path) } else { there.push(path.strip_prefix(out.join(target.1)).expect("inside").to_str().expect("a name").to_owned()) }
            }
        }
        there.retain(|f| f != ".generated-files" && f != "src/mine.rs");
        there.sort();
        assert_eq!(there, second, "{target:?}");
    }
}

/// The limits and times of the compose file.
// blueprint-test: S4.constants-have-their-values
#[test]
fn compose_has_the_constants() {
    for target in TARGETS {
        let file = compose(target);
        for service in ["eventstore", "readstore", "api", "worker"] {
            let check = &file["services"][service]["healthcheck"];
            let times = ["interval", "timeout", "start_period", "start_interval"].map(|t| check[t].as_str().unwrap_or_default());
            assert_eq!((times, check["retries"].as_i64()), (["30s", "5s", "120s", "1s"], Some(3)), "{service}");
        }
        for role in ["api", "worker"] {
            let service = &file["services"][role];
            assert_eq!([&service["cpus"], &service["mem_limit"], &service["environment"]["MONGO_DB"]].map(|v| v.as_str()), [Some("2"), Some("1g"), Some("app")], "{role}");
        }
        assert_eq!(file["services"]["api"]["environment"]["APP_CPUS"].as_str(), Some("2"));
    }
}

fn numbers(version: &str) -> Vec<u32> {
    version.split('.').map(|n| n.parse().unwrap_or_else(|_| panic!("{version}"))).collect()
}

// blueprint-test: R6-5.modules-json-names-versions
#[test]
fn modules_json_names_versions() {
    let catalog: Value = serde_json::from_str(&std::fs::read_to_string(family().join("blueprint/tests.json")).expect("the catalog")).expect("JSON");
    let manifest = std::fs::read_to_string(root().join("Cargo.toml")).expect("the manifest");
    let version = manifest.lines().find_map(|l| l.strip_prefix("version = ")).expect("a version").trim_matches('"');
    for target in TARGETS {
        let folder = Folder::new();
        let modules: Value = serde_json::from_str(&std::fs::read_to_string(example("todo", target, &folder).join("modules.json")).expect("modules.json")).expect("JSON");
        assert_eq!([&modules["generatorVersion"], &modules["blueprint"]], [&json!(version), &catalog["blueprint"]]);
        let (generator, blueprint) = (numbers(version), numbers(catalog["blueprint"].as_str().expect("a version")));
        assert!(generator.len() == 3 && blueprint.len() == 3 && generator[..2] == blueprint[..2], "{generator:?} {blueprint:?}");
    }
}

// blueprint-test: P1001-5.modules-json-passes-the-check
#[test]
fn modules_json_passes_the_check() {
    for target in TARGETS {
        for app in APPS {
            let folder = Folder::new();
            let dir = example(app, target, &folder);
            let check = Command::new("python3").arg(family().join("conformance/modules.py")).arg("check").arg(&dir).args(["--mode", "enforce"]).output().expect("python3");
            let said = String::from_utf8_lossy(&check.stdout).into_owned() + &String::from_utf8_lossy(&check.stderr);
            assert_eq!(check.status.code(), Some(0), "{app} {}: {said}", target.1);
        }
    }
}

// blueprint-test: R7-13.targets-json-has-three-keys
#[test]
fn targets_json_has_three_keys() {
    let ran = esdmgen(&["targets", "--json"]);
    let targets: Vec<BTreeMap<String, String>> = serde_json::from_str(&ran.stdout).expect("a list of texts");
    assert_eq!((ran.code, targets.len()), (Some(0), TARGETS.len()));
    for target in &targets {
        assert_eq!(target.keys().collect::<Vec<_>>(), ["description", "name", "slug"]);
        assert!(target.values().all(|v| !v.trim().is_empty()), "{target:?}");
        example("todo", (&target["name"], &target["slug"]), &Folder::new());
    }
}

// blueprint-test: R7-19.slug-names-the-store
#[test]
fn slug_names_the_store() {
    let ran = esdmgen(&["targets", "--json"]);
    let targets: Vec<BTreeMap<String, String>> = serde_json::from_str(&ran.stdout).expect("a list of texts");
    let slugs: std::collections::BTreeSet<_> = targets.iter().map(|t| t["slug"].as_str()).collect();
    assert_eq!(slugs.len(), targets.len(), "{targets:?}");
    for target in &targets {
        let slug = target["slug"].as_str();
        let folder = Folder::new();
        let dir = example("todo", (slug, slug), &folder);
        let written: Vec<_> = std::fs::read_dir(dir.parent().expect("the out folder")).expect("the out folder").map(|e| e.expect("an entry").file_name()).collect();
        assert_eq!(written, [slug], "{slug}");
        let modules: Value = serde_json::from_str(&std::fs::read_to_string(dir.join("modules.json")).expect("modules.json")).expect("JSON");
        let store = match modules["eventStore"].as_str() {
            Some("eventsourcingdb") => "esdb",
            Some("postgresql") => "postgres",
            other => panic!("{slug}: no short name for the store {other:?}"),
        };
        assert_eq!(slug, format!("rust-{store}"), "{}", target["name"]);
    }
}

/// The todo example with one text replaced.
fn todo(from: &str, to: &str) -> Folder {
    let text = std::fs::read_to_string(root().join("examples/todo/model/todo.esdm.yaml")).expect("the model");
    assert_eq!(text.matches(from).count(), 1, "{from}");
    Folder::with(&text.replacen(from, to, 1))
}

// blueprint-test: R7-1.unknown-lifecycle-is-refused
#[test]
fn unknown_lifecycle_is_refused() {
    let text = std::fs::read_to_string(root().join("examples/todo/model/todo.esdm.yaml")).expect("the model");
    let add = text.split("\n---\n").find(|d| d.contains("kind: command\nname: add-task\n")).expect("the command");
    assert!(!add.contains("metadata:"), "{add}");
    let folder = todo(add, &format!("{}\nmetadata:\n  annotations:\n    esdm-extensions.io/lifecycle: explode", add.trim_end()));
    for target in TARGETS {
        let (ran, written) = generate(&folder, target.0, &["--skip-lint"]);
        assert_eq!((ran.code, written), (Some(1), false), "{}", ran.said);
        assert!(ran.said.contains("explode") && ran.said.contains("add-task"), "{}", ran.said);
    }
}

// blueprint-test: S3-generator.external-lint-refusal-writes-nothing
#[test]
fn external_lint_refusal_writes_nothing() {
    let folder = todo("kind: bounded-context\n", "kind: bounded-contexts\n");
    for target in TARGETS {
        let (ran, written) = generate(&folder, target.0, &[]);
        assert_eq!((ran.code, written), (Some(1), false), "{}", ran.said);
        assert!(ran.said.contains("value must be one of") && ran.said.contains("model.esdm.yaml"), "{}", ran.said);
    }
}

// blueprint-test: V.lifecycle
#[test]
fn v_lifecycle() {
    let file = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/family/vectors/lifecycle.json");
    let suite: Value = serde_json::from_str(&std::fs::read_to_string(file).expect("the vectors")).expect("JSON");
    let keys = |v: &Value| v.as_object().expect("an object").keys().cloned().collect::<Vec<_>>();
    assert_eq!(keys(&suite), ["suite", "function", "description", "cases"]);
    let cases = suite["cases"].as_array().expect("cases");
    assert!(!cases.is_empty());
    for case in cases {
        assert_eq!((keys(case), keys(&case["input"])), (vec!["id".into(), "input".into(), "expect".into()], vec!["name".into(), "annotation".into()]));
        let got = match lifecycle_from_name(case["input"]["name"].as_str().expect("a name"), case["input"]["annotation"].as_str()) {
            Ok(Lifecycle::Create) => json!({ "value": "create" }),
            Ok(Lifecycle::Mutate) => json!({ "value": "mutate" }),
            Ok(Lifecycle::Delete) => json!({ "value": "delete" }),
            Err(ModelError::InvalidLifecycle { .. }) => json!({ "error": "LIFECYCLE" }),
            Err(other) => panic!("{other}"),
        };
        assert_eq!(got, case["expect"], "{}", case["id"]);
    }
}

// blueprint-test: R7-1.event-has-the-lifecycle-of-its-command
#[test]
fn event_has_the_lifecycle_of_its_command() {
    let (none, title) = (json!({}), json!({ "title": string() }));
    let lifecycles = |annotated: bool| {
        let mut renamed = event("task", "task-renamed", &title);
        if annotated {
            renamed["metadata"] = json!({ "annotations": { "esdm-extensions.io/lifecycle": "delete" } });
        }
        let mut documents = vec![
            aggregate("task", &title),
            event("task", "task-added", &title),
            renamed,
            event("task", "task-deleted", &none),
            command("task", "add-task", "task-added", &title),
            command("task", "rename-task", "task-renamed", &title),
            command("task", "delete-task", "task-deleted", &none),
        ];
        // An event of the same name in another aggregate has the lifecycle of its own command.
        documents.extend([aggregate("note", &none), event("note", "task-added", &none), command("note", "attach-note", "task-added", &none)]);
        let model = load_model(&Folder::with(&model_of(&documents)).0).expect("a model");
        let of = |name: &str| {
            let aggregate = model.bounded_contexts[0].aggregates.iter().find(|a| a.name == name).expect("an aggregate");
            let commands = aggregate.commands.iter().map(|c| (c.name.clone(), c.lifecycle));
            commands.chain(aggregate.events.iter().map(|e| (e.name.clone(), e.lifecycle))).collect::<BTreeMap<_, _>>()
        };
        (of("task"), of("note")["task-added"])
    };
    let mut wanted = BTreeMap::from(
        [("add-task", Lifecycle::Create), ("rename-task", Lifecycle::Mutate), ("delete-task", Lifecycle::Delete), ("task-added", Lifecycle::Create), ("task-renamed", Lifecycle::Mutate), ("task-deleted", Lifecycle::Delete)]
            .map(|(name, lifecycle)| (name.to_owned(), lifecycle)),
    );
    assert_eq!(lifecycles(false), (wanted.clone(), Lifecycle::Mutate));
    wanted.insert("task-renamed".to_owned(), Lifecycle::Delete);
    assert_eq!(lifecycles(true), (wanted, Lifecycle::Mutate));
}

// blueprint-test: R7-15.open-ends-hold-in-every-path
#[test]
fn capital_not_is_refused_in_every_place() {
    let places = |not: &str| {
        let fields = || json!({ "flag": { "type": "boolean" } }).as_object().expect("fields").clone();
        let on = |expression: String| vec![expression];
        [
            Places { fields: fields(), guard: on(format!("{not}(flag)")), ..Places::default() },
            Places { fields: fields(), mapping: on(format!("{not}(flag)")), ..Places::default() },
            Places { fields: fields(), invariant: on(format!("{not}(count(events) = 2)")), ..Places::default() },
            Places { fields: fields(), rule: on(format!("{not}(event.flag)")), ..Places::default() },
            Places { fields: fields(), end: on(format!("{not}(state.flag)")), ..Places::default() },
        ]
    };
    for target in TARGETS {
        for (small, capital) in places("not").iter().zip(places("NOT")) {
            let (ran, written) = generate(&Folder::with(&small.model()), target.0, &["--skip-lint"]);
            assert_eq!((ran.code, written), (Some(0), true), "{}", ran.said);
            let (ran, written) = generate(&Folder::with(&capital.model()), target.0, &["--skip-lint"]);
            assert_eq!((ran.code, written), (Some(1), false), "{}", ran.said);
            assert!(ran.said.contains(", got \"(\""), "{}", ran.said);
        }
    }
}
