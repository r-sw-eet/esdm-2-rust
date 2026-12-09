use std::process::Command;

// blueprint-test: P1001-5.model-scenarios-hold
#[test]
fn model_scenarios_hold() {
    let scenarios = crate::scenario_names::NAMES;
    assert!(!scenarios.is_empty());
    let run = Command::new(std::env::current_exe().expect("this test")).args(["::tests::", "--test-threads=1"]).output().expect("the scenarios");
    let said = String::from_utf8_lossy(&run.stdout);
    let mut passed: Vec<&str> = said.lines().filter_map(|l| l.strip_prefix("test ")?.strip_suffix(" ... ok")).collect();
    let mut wanted = scenarios.to_vec();
    passed.sort_unstable();
    wanted.sort_unstable();
    assert_eq!((run.status.code(), passed), (Some(0), wanted), "{said}");
}
