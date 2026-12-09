//! Every emitted file is the same byte for byte from one generator process to the next: an order
//! taken from a hashed collection is salted per process and would differ.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

const APPS: [&str; 12] = ["commerce", "courses", "directory", "external-systems", "factory", "library", "manufacturing", "orders", "search", "todo", "trials", "users"];

fn files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut dirs = vec![root.to_owned()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("a generated directory") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                dirs.push(path);
            } else {
                out.insert(path.strip_prefix(root).expect("below the root").to_owned(), std::fs::read(&path).expect("a file"));
            }
        }
    }
    out
}

fn generate(app: &str, target: &str, out: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let examples = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    let status = Command::new(env!("CARGO_BIN_EXE_esdmgen"))
        .args(["generate", "--skip-lint", "-t", target, "-o"])
        .arg(out)
        .arg(examples.join(app))
        .output()
        .expect("the generator runs");
    assert!(status.status.success(), "{app} {target}: {}", String::from_utf8_lossy(&status.stderr));
    files(out)
}

// blueprint-test: P1001-5.generation-is-deterministic
#[test]
fn two_generator_processes_write_the_same_bytes() {
    let scratch = std::env::temp_dir().join(format!("esdmgen-stable-{}", std::process::id()));
    for app in APPS {
        for target in ["rust-eventsourcingdb", "rust-postgres"] {
            let first = generate(app, target, &scratch.join(format!("{app}-{target}-1")));
            let second = generate(app, target, &scratch.join(format!("{app}-{target}-2")));
            assert!(first.keys().any(|p| p.ends_with("modules.json")), "{app} {target}: no modules.json");
            assert_eq!(first.keys().collect::<Vec<_>>(), second.keys().collect::<Vec<_>>(), "{app} {target}: other files");
            for (path, bytes) in &first {
                assert!(second[path] == *bytes, "{app} {target}: {} differs between two runs", path.display());
            }
        }
    }
    let _ = std::fs::remove_dir_all(&scratch);
}
