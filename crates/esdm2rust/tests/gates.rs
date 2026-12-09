//! The checks of the generator, asked through its command line on copies of the family's examples.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;

const FAMILY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/family");

struct Folder(PathBuf);

impl Folder {
    /// A copy of an example after the edits of a case: `from` null makes a file, `to` null takes it away.
    fn of(example: &str, edits: &[Value]) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let folder = Self(std::env::temp_dir().join(format!("esdm-gates-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed))));
        copy(&Path::new(FAMILY).join("examples").join(example), &folder.0);
        for edit in edits {
            assert!(edit.as_object().expect("an edit").keys().all(|k| ["file", "from", "to"].contains(&k.as_str())), "{edit}");
            let path = folder.0.join(edit["file"].as_str().expect("a file"));
            match (edit["from"].as_str(), edit["to"].as_str()) {
                (Some(from), Some(to)) => {
                    let text = std::fs::read_to_string(&path).expect("a file to edit");
                    assert_eq!(text.matches(from).count(), 1, "{from:?} in {}", path.display());
                    std::fs::write(&path, text.replacen(from, to, 1)).expect("an edited file");
                }
                (None, Some(to)) => {
                    std::fs::create_dir_all(path.parent().expect("a folder")).expect("a folder");
                    std::fs::write(&path, to).expect("a new file");
                }
                _ => std::fs::remove_file(&path).expect("a file to remove"),
            }
        }
        folder
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).expect("a folder");
    for entry in std::fs::read_dir(from).expect("an example").flatten() {
        let target = to.join(entry.file_name());
        if entry.path().is_dir() { copy(&entry.path(), &target) } else { std::fs::copy(entry.path(), target).map(|_| ()).expect("a copy") }
    }
}

struct Ran {
    code: Option<i32>,
    written: bool,
    lines: Vec<String>,
}

fn generate(folder: &Folder, target: &str, flags: &[&str]) -> Ran {
    let out = folder.0.join("out");
    let ran = Command::new(env!("CARGO_BIN_EXE_esdmgen")).arg("generate").arg(&folder.0).args(["--skip-lint", "--target", target, "--out"]).arg(&out).args(flags).output();
    let ran = ran.expect("the generator runs");
    let said = String::from_utf8_lossy(&ran.stdout).into_owned() + &String::from_utf8_lossy(&ran.stderr);
    let found = said.lines().map(str::trim).filter(|l| l.starts_with("error ") || l.starts_with("warning ") || l.starts_with("[ERROR]"));
    Ran { code: ran.status.code(), written: out.exists(), lines: found.map(str::to_owned).collect() }
}

// blueprint-test: V.model-gates
#[test]
fn v_model_gates() {
    let suite: Value = serde_json::from_str(&std::fs::read_to_string(format!("{FAMILY}/vectors/model-gates.json")).expect("the vectors")).expect("JSON");
    let cases = suite["cases"].as_array().expect("cases");
    let known = |part: &Value, names: &[&str]| assert!(part.as_object().expect("an object").keys().all(|k| names.contains(&k.as_str())), "{part}");
    let wrong = Mutex::new(Vec::new());
    let next = AtomicUsize::new(0);
    let ask = |case: &Value| {
        let (input, expect) = (&case["input"], &case["expect"]);
        known(input, &["example", "edits", "strict", "options"]);
        known(expect, &["value", "error", "warning", "names"]);
        let folder = Folder::of(input["example"].as_str().expect("an example"), input["edits"].as_array().expect("edits"));
        if !input["options"].is_null() {
            std::fs::write(folder.0.join("esdmgen.yaml"), serde_json::json!({ "options": input["options"] }).to_string()).expect("a config");
        }
        let ran = generate(&folder, "rust-postgres", if input["strict"] == true { &["--strict"] } else { &[] });
        let refused = expect["error"].as_str();
        let head = refused.map(|code| format!("error {code}: ")).or_else(|| expect["warning"].as_str().map(|code| format!("warning {code}: ")));
        let names: Vec<&str> = expect["names"].as_array().into_iter().flatten().map(|n| n.as_str().expect("a name")).collect();
        let told = head.is_none_or(|head| ran.lines.iter().any(|l| l.starts_with(&head) && names.iter().all(|n| l.contains(n))));
        let right = ran.code == Some(i32::from(refused.is_some())) && ran.written == refused.is_none();
        if !told || !right {
            wrong.lock().expect("the list").push(format!("{}: {expect}\n    exit {:?}, written {}\n    {}", case["id"], ran.code, ran.written, ran.lines.join("\n    ")));
        }
    };
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                while let Some(case) = cases.get(next.fetch_add(1, Ordering::Relaxed)) {
                    ask(case);
                }
            });
        }
    });
    let mut wrong = wrong.into_inner().expect("the list");
    wrong.sort();
    assert!(!cases.is_empty() && wrong.is_empty(), "{} of {} cases:\n{}", wrong.len(), cases.len(), wrong.join("\n"));
}

// blueprint-test: R9-14.every-finding-is-printed
#[test]
fn every_finding_is_printed() {
    let edit = |file: &str, from: &str, to: &str| serde_json::json!({ "file": format!("model/{file}"), "from": from, "to": to });
    let folder = Folder::of("courses", &[
        edit("courses.esdm.yaml", "readModel: notices", "readModel: notes"),
        edit("courses.esdm.yaml", "rule: seats >= 1", "rule: places >= 1"),
        edit("courses.esdm.yaml", "rule: price > 0", "rule: price"),
        edit("course.statemachine.yaml", "minimum-changed, ", ""),
    ]);
    let ran = generate(&folder, "rust-eventsourcingdb", &[]);
    let mut heads: Vec<&str> = ran.lines.iter().filter_map(|l| l.split_once(": ").map(|(head, _)| head)).collect();
    heads.sort_unstable();
    assert_eq!(heads, ["error 0002 E2", "error 0002 E4", "error core", "warning 0001 W1"], "{:?}", ran.lines);
    assert_eq!((ran.code, ran.written), (Some(1), false));
}

#[test]
fn the_configuration_is_read_or_refused() {
    let with = |config: &str, flags: &[&str]| {
        let folder = Folder::of("courses", &[]);
        std::fs::write(folder.0.join("esdmgen.yaml"), config).expect("a config");
        let ran = generate(&folder, "rust-eventsourcingdb", flags);
        (ran.code, ran.lines.join("\n"))
    };
    let (code, said) = with("options:\n  appNme: x\n", &[]);
    assert!(code == Some(0) && said.contains("warning core: esdmgen.yaml: nothing reads the key `options.appNme`"), "{said}");
    let (code, said) = with("options:\n  appNme: x\n", &["--strict"]);
    assert!(code == Some(1) && said.contains("error core: esdmgen.yaml: nothing reads the key `options.appNme`"), "{said}");
    for (broken, why) in [("options: [a]\n", "`options` is not a mapping"), ("options: {\n", "esdmgen.yaml: "), ("- a\n", "is not a YAML mapping")] {
        let (code, said) = with(broken, &[]);
        assert!(code == Some(1) && said.contains("error core: esdmgen.yaml: ") && said.contains(why), "{broken:?}: {said}");
    }
    let (code, said) = with("wiring: elsewhere\n", &[]);
    assert!(code == Some(1) && said.contains("error core: the wiring folder") && said.contains("elsewhere"), "{said}");
}

#[test]
fn a_create_may_start_from_a_final_state_but_not_from_an_unknown_one() {
    let with = |from: &str| {
        let entry = "admits:\n";
        let edit = serde_json::json!({ "file": "model/loan.statemachine.yaml", "from": entry, "to": format!("{entry}  - {{ command: open-loan, from: [{from}] }}\n") });
        let ran = generate(&Folder::of("library", &[edit]), "rust-eventsourcingdb", &[]);
        (ran.code, ran.lines.join("\n"))
    };
    let (code, said) = with("returned");
    assert_eq!(code, Some(0), "{said}");
    let (code, said) = with("lost");
    assert!(code == Some(1) && said.contains("error 0001 E4: "), "{said}");
}
