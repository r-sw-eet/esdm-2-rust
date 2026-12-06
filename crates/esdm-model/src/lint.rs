//! Validates a model directory against the canonical ESDM schema by shelling out to the pinned
//! upstream `esdm` CLI. The loader is deliberately lax; this is the gate before generation.

use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::Value;

use crate::js;

/// Why the lint gate could not run.
#[derive(Debug, thiserror::Error)]
pub enum LintError {
    /// No `esdm` binary was found.
    #[error(
        "esdm binary not found. Install it (https://www.esdm.io/getting-started/installing-esdm/), put it at tools/esdm, or set the ESDM_BIN environment variable."
    )]
    BinaryNotFound,
    /// The binary could not be started.
    #[error("failed to run {binary}: {source}")]
    Spawn {
        binary: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// The binary did not print a JSON array.
    #[error("esdm lint did not return parseable JSON (exit {code}): {detail}")]
    UnparseableOutput { code: String, detail: String },
}

/// A single finding from `esdm lint --format json`.
#[derive(Debug, Clone, PartialEq)]
pub struct LintFinding {
    pub rule_id: String,
    pub severity: String,
    pub message: String,
    pub file: Option<String>,
    pub line: Option<i64>,
    pub column: Option<i64>,
}

impl LintFinding {
    /// Reads one finding object, with the same fallbacks as the sibling.
    pub fn from_raw(raw: &serde_json::Map<String, Value>) -> LintFinding {
        let location = js::record(raw.get("location"));
        LintFinding {
            rule_id: js::string_or(raw.get("ruleId"), "unknown"),
            severity: js::string_or(raw.get("severity"), "error"),
            message: js::string_or(raw.get("message"), ""),
            file: js::string_or_none(location.get("file")),
            line: number(location.get("line")),
            column: number(location.get("column")),
        }
    }

    pub fn is_error(&self) -> bool {
        self.severity == "error"
    }

    /// `file`, `file:line:column`, or empty when the finding has no file.
    pub fn location(&self) -> String {
        match (&self.file, self.line) {
            (None, _) => String::new(),
            (Some(file), None) => file.clone(),
            (Some(file), Some(line)) => format!("{file}:{line}:{}", self.column.unwrap_or(0)),
        }
    }
}

fn number(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Null => None,
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|f| f as i64)),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// Outcome of an `esdm lint` run.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct LintResult {
    pub findings: Vec<LintFinding>,
}

impl LintResult {
    pub fn errors(&self) -> Vec<&LintFinding> {
        self.findings.iter().filter(|f| f.is_error()).collect()
    }

    pub fn warnings(&self) -> Vec<&LintFinding> {
        self.findings.iter().filter(|f| !f.is_error()).collect()
    }

    pub fn has_errors(&self) -> bool {
        self.findings.iter().any(LintFinding::is_error)
    }

    pub fn is_clean(&self) -> bool {
        self.findings.is_empty()
    }

    /// Parses the stdout of `esdm lint --format json`; empty output means no findings.
    pub fn parse(stdout: &str) -> Option<LintResult> {
        let text = stdout.trim();
        let decoded: Value = if text.is_empty() {
            Value::Array(Vec::new())
        } else {
            serde_json::from_str(text).ok()?
        };
        let Value::Array(items) = decoded else {
            return None;
        };
        let findings = items
            .iter()
            .filter_map(Value::as_object)
            .map(LintFinding::from_raw)
            .collect();

        Some(LintResult { findings })
    }
}

/// Runs the `esdm` CLI, found via an explicit path, `ESDM_BIN`, the repo's `tools/esdm`, or `PATH`.
#[derive(Debug, Clone, Default)]
pub struct EsdmLinter {
    binary: Option<PathBuf>,
}

impl EsdmLinter {
    /// A linter that prefers `binary` when given.
    pub fn new(binary: Option<PathBuf>) -> EsdmLinter {
        EsdmLinter { binary }
    }

    pub fn is_available(&self) -> bool {
        self.resolve_binary().is_some()
    }

    /// The resolved binary path, or a hint of where it was looked for.
    pub fn binary_hint(&self) -> String {
        self.resolve_binary().map_or_else(
            || "esdm (not found on PATH, ESDM_BIN, or tools/esdm)".to_string(),
            |path| path.display().to_string(),
        )
    }

    /// Lints `model_dir` and returns the findings.
    pub fn lint(&self, model_dir: &Path) -> Result<LintResult, LintError> {
        let binary = self.resolve_binary().ok_or(LintError::BinaryNotFound)?;
        let output = Command::new(&binary)
            .arg("lint")
            .arg("-d")
            .arg(model_dir)
            .args(["--format", "json", "--color", "never"])
            .output()
            .map_err(|source| LintError::Spawn {
                binary: binary.clone(),
                source,
            })?;

        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);
        LintResult::parse(&stdout).ok_or_else(|| LintError::UnparseableOutput {
            code: output
                .status
                .code()
                .map_or_else(|| "signal".to_string(), |c| c.to_string()),
            detail: if stderr.trim().is_empty() {
                stdout.trim().to_string()
            } else {
                stderr.trim().to_string()
            },
        })
    }

    fn resolve_binary(&self) -> Option<PathBuf> {
        let from_env = env::var_os("ESDM_BIN")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        let repo_tool = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools/esdm");
        [self.binary.clone(), from_env, Some(repo_tool)]
            .into_iter()
            .flatten()
            .find(|candidate| is_executable_file(candidate))
            .or_else(|| find_on_path("esdm"))
    }
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(metadata) = path.metadata() else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn find_on_path(name: &str) -> Option<PathBuf> {
    let path = env::var_os("PATH")?;
    env::split_paths(&path)
        .filter(|dir| !dir.as_os_str().is_empty())
        .map(|dir| dir.join(name))
        .find(|candidate| is_executable_file(candidate))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_findings_and_splits_by_severity() {
        let stdout = r#"[
            {"ruleId":"ref","severity":"error","message":"unknown event","location":{"file":"a.yaml","line":3,"column":5}},
            {"ruleId":"style","severity":"warning","message":"w","location":{"file":"b.yaml"}},
            {"message":"bare"}
        ]"#;
        let result = LintResult::parse(stdout).unwrap();
        assert_eq!(result.findings.len(), 3);
        assert_eq!(result.errors().len(), 2);
        assert_eq!(result.warnings().len(), 1);
        assert!(result.has_errors());
        assert_eq!(result.findings[0].location(), "a.yaml:3:5");
        assert_eq!(result.findings[1].location(), "b.yaml");
        assert_eq!(result.findings[2].rule_id, "unknown");
        assert_eq!(result.findings[2].location(), "");
    }

    #[test]
    fn empty_output_is_clean_and_garbage_is_rejected() {
        assert!(LintResult::parse("  \n").unwrap().is_clean());
        assert!(LintResult::parse("{\"not\":\"a list\"}").is_none());
        assert!(LintResult::parse("panic: boom").is_none());
    }

    #[test]
    fn lints_an_example_when_the_binary_is_present() {
        let linter = EsdmLinter::default();
        if !linter.is_available() {
            return;
        }
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/todo/model");
        let result = linter.lint(&dir).unwrap();
        assert!(!result.has_errors(), "{:?}", result.errors());
    }
}
