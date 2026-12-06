//! The generator's own gates, run through the generate CLI on a copy of the library model with one
//! text replaced (nimbus feelPipeline_test under the same names).

use std::path::Path;
use std::process::Command;

/// Runs `esdmgen generate` on the edited library model; answers the exit code and the whole output.
fn generate_edited(file: &str, from: &str, to: &str, flags: &[&str]) -> (i32, String) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let app = std::env::temp_dir().join(format!("esdm-feel-gate-{}-{}", std::process::id(), to.len() * 7 + flags.len()));
    let _ = std::fs::remove_dir_all(&app);
    std::fs::create_dir_all(app.join("model")).expect("a temp model dir");
    for entry in std::fs::read_dir(root.join("examples/library/model")).expect("the library model") {
        let path = entry.expect("an entry").path();
        if path.is_file() {
            let text = std::fs::read_to_string(&path).expect("a model file");
            let name = path.file_name().expect("a file name");
            let text = if name == file {
                let broken = text.replacen(from, to, 1);
                assert_ne!(broken, text, "the fixture did not change");
                broken
            } else {
                text
            };
            std::fs::write(app.join("model").join(name), text).expect("the copy");
        }
    }
    let out = Command::new(env!("CARGO_BIN_EXE_esdmgen"))
        .env("ESDM_BIN", root.join("tools/esdm"))
        .args(["generate", "-t", "rust-eventsourcingdb", "-o"])
        .arg(app.join("generated"))
        .args(flags)
        .arg(&app)
        .output()
        .expect("the generator runs");
    let _ = std::fs::remove_dir_all(&app);
    (out.status.code().unwrap_or(-1), String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr))
}

#[test]
fn generate_aborts_when_ends_when_arithmetic_hits_a_boolean_state_field() {
    let (code, text) = generate_edited("circulation.esdm.yaml", "condition: state.returned = true", "condition: state.returned + 1 > 0", &[]);
    assert_eq!(code, 1, "generation must abort on arithmetic over a boolean endsWhen field, got:\n{text}");
    assert!(text.contains("arithmetic on the boolean field \"state.returned\""), "{text}");
}

// The key's type comes from the consulted event field and the commands the boundary guards, never from a
// command whose aggregate shares the boundary's name: a boundary is named for itself.
#[test]
fn generate_aborts_when_a_boundary_invariant_does_arithmetic_on_a_string_key() {
    let (code, text) = generate_edited(
        "circulation.esdm.yaml",
        "rule: count(events[type = \"loan-renewed\"]) <= 2",
        "rule: count(events[type = \"loan-renewed\"]) + loan <= 2",
        &[],
    );
    assert_eq!(code, 1, "generation must abort on arithmetic over the string key, got:\n{text}");
    assert!(text.contains("arithmetic on the string field \"loan\""), "{text}");
}

#[test]
fn generate_aborts_when_a_process_manager_reaction_does_arithmetic_on_a_string_event_field() {
    let (code, text) = generate_edited(
        "circulation.esdm.yaml",
        "rule: \"{ set: { reminder: event.remindAt, deadline: event.dueAt } }\"",
        "rule: \"{ set: { reminder: event.remindAt + 1, deadline: event.dueAt } }\"",
        &[],
    );
    assert_eq!(code, 1, "generation must abort on arithmetic over a string event field, got:\n{text}");
    assert!(text.contains("arithmetic on the string field \"event.remindAt\""), "{text}");
}

#[test]
fn generate_aborts_when_a_policy_mapping_does_arithmetic_on_a_string_event_field() {
    let (code, text) = generate_edited("members.esdm.yaml", "'{ id: readerId, reason: \"unpaid fee\" }'", "'{ id: readerId, reason: readerId + 1 }'", &[]);
    assert_eq!(code, 1, "generation must abort on arithmetic over a string event field, got:\n{text}");
    assert!(text.contains("arithmetic on the string field \"readerId\""), "{text}");
}

// --skip-lint skips only the external esdm lint; the generator's own gates always run.
#[test]
fn generate_with_skip_lint_still_runs_the_own_gates() {
    for (file, from, to) in [
        ("circulation.esdm.yaml", "condition: state.returned = true", "condition: state.returned + 1 > 0"),
        ("circulation.esdm.yaml", "rule: count(events[type = \"loan-renewed\"]) <= 2", "rule: count(events[type = \"loan-renewed\"]) + loan <= 2"),
        ("members.esdm.yaml", "'{ id: readerId, reason: \"unpaid fee\" }'", "'{ id: readerId, reason: readerId + 1 }'"),
    ] {
        let (code, text) = generate_edited(file, from, to, &["--skip-lint"]);
        assert_eq!(code, 1, "--skip-lint let \"{to}\" through:\n{text}");
        assert!(!text.contains("Linting model"), "the external lint must be skipped:\n{text}");
    }
}
