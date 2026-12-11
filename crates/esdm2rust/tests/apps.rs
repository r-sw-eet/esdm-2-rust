//! Runs the family tests inside generated apps: each suite is one model, generated for its targets, with the
//! test files of `tests/apps/` as modules of its crate. Every test has a process of its own.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[path = "apps/suites.rs"]
mod suites;

use suites::{Edit, Suite};

const TARGETS: [&str; 2] = ["rust-esdb", "rust-postgres"];
const STORES: [&str; 5] = ["ESDM_IT_POSTGRES_URL", "ESDM_IT_ESDB_URL", "ESDM_IT_ESDB_TOKEN", "ESDM_IT_MONGO_URL", "ESDM_IT_MONGO_AUTH_URL"];

fn here(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(path)
}

fn workspace() -> PathBuf {
    here("../..").canonicalize().expect("the workspace")
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("a folder");
    for entry in std::fs::read_dir(from).unwrap_or_else(|e| panic!("{}: {e}", from.display())) {
        let path = entry.expect("an entry").path();
        let target = to.join(path.file_name().expect("a name"));
        if path.is_dir() {
            if !path.ends_with("generated") {
                copy_tree(&path, &target);
            }
        } else {
            std::fs::copy(&path, &target).expect("a copy");
        }
    }
}

/// A copy of a shared example, or of one of this repository, with the text edits applied.
fn model_dir(to: &Path, example: &str, edits: &[Edit]) {
    let _ = std::fs::remove_dir_all(to);
    if example.is_empty() {
        std::fs::create_dir_all(to.join("model")).expect("a folder");
    }
    let shared = here("tests/family/examples").join(example);
    if !example.is_empty() {
        copy_tree(&if shared.is_dir() { shared } else { workspace().join("examples").join(example) }, to);
    }
    for edit in edits {
        let file = to.join(&edit.file);
        match (&edit.from, &edit.to) {
            (_, None) => std::fs::remove_file(&file).expect("a file to drop"),
            (None, Some(text)) => std::fs::write(&file, text).expect("a new file"),
            (Some(from), Some(text)) => {
                let old = std::fs::read_to_string(&file).unwrap_or_else(|e| panic!("{}: {e}", file.display()));
                assert_eq!(old.matches(from.as_str()).count(), 1, "{example}: the edit of {} fits not once: {from}", edit.file);
                std::fs::write(&file, old.replacen(from.as_str(), text, 1)).expect("an edited file");
            }
        }
    }
}

/// Writes only what changed, so cargo builds only what changed.
fn write_app(dir: &Path, files: &BTreeMap<String, String>) {
    let mut stale = vec![dir.join("src")];
    while let Some(folder) = stale.pop() {
        for entry in std::fs::read_dir(&folder).into_iter().flatten() {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                stale.push(path);
            } else if !files.contains_key(&*path.strip_prefix(dir).expect("below the app").to_string_lossy()) {
                std::fs::remove_file(&path).expect("a stale file");
            }
        }
    }
    for (path, text) in files {
        let file = dir.join(path);
        if std::fs::read_to_string(&file).ok().as_ref() != Some(text) {
            std::fs::create_dir_all(file.parent().expect("a folder")).expect("a folder");
            std::fs::write(&file, text).expect("a file of the app");
        }
    }
}

struct App {
    label: String,
    dir: PathBuf,
    tests: PathBuf,
    env: Vec<(String, String)>,
}

fn generate(suite: &Suite, target: &str) -> Result<(PathBuf, String), String> {
    let name = format!("{}-{target}", suite.name);
    let root = workspace().join("target/suites");
    let source = root.join(format!("{name}-model"));
    model_dir(&source, &suite.example, &suite.edits);
    let folder = source.join(&suite.folder);
    let mut options = suite.options.clone();
    let documents = esdm_model::load_directory(&folder).map_err(|e| e.to_string())?;
    let model = esdm_model::create_model(&documents, &esdm2rust::config::model_options(&options)).map_err(|e| e.to_string())?;
    options.entry("appName").or_insert_with(|| suite.example.trim_start_matches(|c: char| c.is_ascii_digit() || c == '-').into());
    options.insert("bpmnSource".to_owned(), esdm2rust::config::read_bpmn_source(&source).into());
    let wiring_dir = esdm2rust::gates::wiring::wiring_dir(&folder);
    let found = esdm2rust::gates::findings(&model, &esdm2rust::gates::wiring::load(wiring_dir.as_deref())?);
    if !found.errors.is_empty() {
        return Err(found.errors.join("\n"));
    }
    if let Some(dir) = wiring_dir {
        options.insert("wiringDir".to_owned(), dir.to_string_lossy().into_owned().into());
    }
    let adapter = esdm2rust::adapter::find(target)?;
    let mut files = adapter.generate(&model, &options)?.files().clone();
    // One target folder holds every app, so each needs a name of its own.
    let package = format!("app-{name}");
    for (file, from) in [("Cargo.toml", "name = \"app\""), ("Cargo.lock", "name = \"app\"")] {
        let text = files.get_mut(file).expect("a manifest");
        *text = text.replace(from, &format!("name = \"{package}\""));
    }
    let mut main = files["src/main.rs"].clone();
    let allow = "#[allow(dead_code, unused_imports)]";
    let store = if target == "rust-postgres" { "postgres" } else { "esdb" };
    let modules = [("kit", "kit".to_owned()), ("kit_store", format!("kit_{store}")), ("standin", "standin".to_owned())];
    for (module, file) in modules.into_iter().chain(suite.modules_on(target).map(|m| (m, m.to_owned()))) {
        let path = here("tests/apps").join(format!("{file}.rs"));
        main.push_str(&format!("\n#[cfg(test)]\n{allow}\n#[path = {:?}]\nmod {module};\n", path.display().to_string()));
    }
    for (path, text) in (suite.extra)(&model)? {
        if let Some(module) = path.strip_prefix("src/").and_then(|p| p.strip_suffix(".rs")) {
            main.push_str(&format!("\n#[cfg(test)]\n{allow}\nmod {module};\n"));
        }
        files.insert(path, text);
    }
    files.insert("src/main.rs".to_owned(), main);
    let manifest = files.get_mut("Cargo.toml").expect("a manifest");
    *manifest = manifest.replace("[dev-dependencies]\n", "[dev-dependencies]\nopentelemetry_sdk = { version = \"0.33\", features = [\"testing\"] }\ntokio-rustls = \"0.26\"\n") + "\n[workspace]\n";
    let dir = root.join(&name);
    write_app(&dir, &files);
    Ok((dir, package))
}

/// A folder with the certificate of 127.0.0.1 from a CA the apps trust, and one from a CA they do not.
fn tls() -> &'static Path {
    static DIR: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    DIR.get_or_init(|| {
        let dir = workspace().join("target/suites/tls");
        std::fs::create_dir_all(&dir).expect("a folder");
        std::fs::write(dir.join("san"), "subjectAltName=IP:127.0.0.1\n").expect("a file");
        for name in ["", "other-"] {
            let key = "-newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes";
            for args in [
                format!("req -x509 {key} -keyout {name}ca.key -out {name}ca.pem -days 3 -subj /CN={name}ca"),
                format!("req {key} -keyout {name}key.pem -out {name}cert.csr -subj /CN=store"),
                format!("x509 -req -in {name}cert.csr -CA {name}ca.pem -CAkey {name}ca.key -CAcreateserial -days 3 -extfile san -out {name}cert.pem"),
            ] {
                let made = Command::new("openssl").args(args.split(' ')).current_dir(&dir).output().expect("openssl");
                assert!(made.status.success(), "openssl {args}: {}", String::from_utf8_lossy(&made.stderr));
            }
        }
        dir
    })
}

fn cargo(dir: &Path, args: &[&str]) -> Result<String, String> {
    let out = Command::new(env!("CARGO"))
        .args(args)
        .args(["--quiet", "--message-format=json-render-diagnostics"])
        .current_dir(dir)
        .env("CARGO_TARGET_DIR", workspace().join("target/apps"))
        .env("CARGO_PROFILE_DEV_DEBUG", "line-tables-only")
        .env("CARGO_INCREMENTAL", std::env::var("CARGO_INCREMENTAL").as_deref().unwrap_or("0"))
        .stderr(Stdio::piped())
        .output()
        .map_err(|e| e.to_string())?;
    if !out.status.success() {
        return Err(String::from_utf8_lossy(&out.stderr).into_owned());
    }
    Ok(String::from_utf8_lossy(&out.stdout).into_owned())
}

/// The path of the one executable cargo names in its messages, of the test profile or not.
fn executable(messages: &str, package: &str, test: bool) -> Option<PathBuf> {
    messages
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|m| m["reason"] == "compiler-artifact" && m["target"]["name"] == package && m["profile"]["test"] == test)
        .find_map(|m| m["executable"].as_str().map(PathBuf::from))
}

fn build(suite: &Suite, target: &str) -> Result<App, String> {
    let (dir, package) = generate(suite, target)?;
    let tests = executable(&cargo(&dir, &["test", "--no-run"])?, &package, true).ok_or("no test binary")?;
    let mut env = vec![
        ("APP_DIR".to_owned(), dir.display().to_string()),
        ("APP_TARGET".to_owned(), target.to_owned()),
        ("APP_SUITE".to_owned(), suite.name.clone()),
        ("FAMILY_DIR".to_owned(), here("tests/family").display().to_string()),
        ("TLS_DIR".to_owned(), tls().display().to_string()),
        ("SSL_CERT_FILE".to_owned(), tls().join("ca.pem").display().to_string()),
    ];
    // No test may call a real provider: where it starts no receiver of its own, the port is closed.
    for system in ["POSTBOX", "MAILER", "PSP"] {
        env.push((format!("{system}_BASE_URL"), "http://127.0.0.1:1".to_owned()));
        env.push((format!("{system}_API_KEY"), "it-key".to_owned()));
    }
    if suite.bin {
        let bin = executable(&cargo(&dir, &["build"])?, &package, false).ok_or("no app binary")?;
        env.push(("APP_BIN".to_owned(), bin.display().to_string()));
    }
    Ok(App { label: format!("{target}::{}", suite.name), dir, tests, env })
}

fn listed(app: &App, suite: &Suite, ignored: bool) -> Vec<String> {
    let mut command = Command::new(&app.tests);
    command.args(["--list", "--format", "terse"]);
    if ignored {
        command.arg("--ignored");
    }
    let out = command.output().expect("the test binary lists");
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter_map(|l| l.strip_suffix(": test"))
        .filter(|name| suite.modules.iter().any(|m| name.starts_with(&format!("{m}::"))))
        .map(str::to_owned)
        .collect()
}

struct Job<'a> {
    app: &'a App,
    name: String,
    full: bool,
}

fn run(job: &Job) -> Result<(), String> {
    let mut child = Command::new(&job.app.tests)
        .args(["--exact", &job.name, "--include-ignored", "--nocapture", "--test-threads=1"])
        .envs(job.app.env.iter().cloned())
        .current_dir(&job.app.dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| e.to_string())?;
    let read = |pipe: Option<Box<dyn std::io::Read + Send>>| {
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            let _ = pipe.map(|mut p| p.read_to_end(&mut bytes));
            String::from_utf8_lossy(&bytes).into_owned()
        })
    };
    let out = read(child.stdout.take().map(|p| Box::new(p) as _));
    let err = read(child.stderr.take().map(|p| Box::new(p) as _));
    let deadline = Instant::now() + Duration::from_secs(if job.full { 1800 } else { 180 });
    let status = loop {
        match child.try_wait().map_err(|e| e.to_string())? {
            Some(status) => break Some(status),
            None if Instant::now() > deadline => {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
            None => std::thread::sleep(Duration::from_millis(20)),
        }
    };
    let text = out.join().unwrap_or_default() + &err.join().unwrap_or_default();
    match status {
        Some(status) if status.success() && text.contains("1 passed") => Ok(()),
        Some(_) => Err(text),
        None => Err(format!("{text}\nno end before the deadline")),
    }
}

#[derive(Default)]
struct Options {
    filters: Vec<String>,
    suites: Vec<String>,
    targets: Vec<String>,
    list: bool,
    build_only: bool,
}

fn options() -> Options {
    let mut options = Options::default();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--suite" => options.suites.extend(args.next()),
            "--target" => options.targets.extend(args.next()),
            "--list" => options.list = true,
            "--build" => options.build_only = true,
            flag if flag.starts_with("--") => {}
            filter => options.filters.push(filter.to_owned()),
        }
    }
    options
}

fn main() -> ExitCode {
    let options = options();
    let full = std::env::var("ESDM_TEST_TIER").is_ok_and(|t| t == "full");
    if !options.build_only && !options.list {
        for name in STORES {
            if std::env::var(name).is_err() {
                eprintln!("{name} is not set: run the tests with scripts/test.sh");
                return ExitCode::FAILURE;
            }
        }
    }
    let wanted = |list: &[String], name: &str| list.is_empty() || list.iter().any(|w| w == name);
    let suites = suites::all();
    let mut apps = Vec::new();
    let mut failures = Vec::new();
    for suite in suites.iter().filter(|s| wanted(&options.suites, &s.name)) {
        for target in TARGETS.into_iter().filter(|t| suite.targets.contains(t) && wanted(&options.targets, t)) {
            match build(suite, target) {
                Ok(app) => apps.push((suite, app)),
                Err(error) => failures.push((format!("{target}::{} builds", suite.name), error)),
            }
        }
    }
    let mut jobs = VecDeque::new();
    let mut left = 0;
    for (suite, app) in &apps {
        let ignored = listed(app, suite, true);
        for name in listed(app, suite, false) {
            let label = format!("{}::{name}", app.label);
            if !options.filters.is_empty() && !options.filters.iter().any(|f| label.contains(f.as_str())) {
                continue;
            }
            let of_full = ignored.contains(&name);
            if of_full && !full {
                left += 1;
            } else {
                jobs.push_back(Job { app, name, full: of_full });
            }
        }
    }
    if options.list {
        jobs.iter().for_each(|j| println!("{}::{}", j.app.label, j.name));
    }
    if options.list || options.build_only {
        failures.iter().for_each(|(name, error)| eprintln!("{name}:\n{error}"));
        return if failures.is_empty() { ExitCode::SUCCESS } else { ExitCode::FAILURE };
    }
    let asked = jobs.len();
    let jobs = Mutex::new(jobs);
    let failed = Mutex::new(failures);
    let workers = std::env::var("ESDM_TEST_JOBS").ok().and_then(|j| j.parse().ok()).unwrap_or(6);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                loop {
                    let Some(job) = jobs.lock().expect("the jobs").pop_front() else { return };
                    let started = Instant::now();
                    let result = run(&job);
                    let name = format!("{}::{}", job.app.label, job.name);
                    println!("test {name} ... {} ({:.1}s)", if result.is_ok() { "ok" } else { "FAILED" }, started.elapsed().as_secs_f32());
                    if let Err(error) = result {
                        failed.lock().expect("the failures").push((name, error));
                    }
                }
            });
        }
    });
    let failed = failed.into_inner().expect("the failures");
    for (name, error) in &failed {
        println!("\n---- {name} ----\n{error}");
    }
    let tail = if left > 0 { format!("; {left} of the full tier not asked for") } else { String::new() };
    println!("\napp tests: {asked} run, {} failed, 0 skipped{tail}", failed.len());
    for (name, _) in &failed {
        println!("    {name}");
    }
    if failed.is_empty() { ExitCode::SUCCESS } else { ExitCode::FAILURE }
}
