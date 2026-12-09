use std::fs;
use std::path::Path;

use esdm_model::{Findings, ModelOptions, parse_mappings};
use serde_json::{Map, Value};

/// An app directory's `esdmgen.yaml`; without the file everything has its default.
#[derive(Debug, Default)]
pub struct AppConfig {
    pub target: Option<String>,
    pub model: Option<String>,
    pub out: Option<String>,
    pub wiring: Option<String>,
    pub strict_lint: bool,
    pub options: Map<String, Value>,
}

/// Every key the family knows, with the keys below it; an option of another generator is not unknown.
const KNOWN: [(&str, &[&str]); 4] = [
    ("", &["target", "model", "out", "wiring", "lint", "options"]),
    ("/lint", &["strict"]),
    ("/options", &["appName", "source", "namespace", "basePackage", "rules", "reactions"]),
    ("/options/rules", &["lang"]),
];

impl AppConfig {
    pub fn read(app_dir: &Path) -> (Self, Findings) {
        let mut findings = Findings::default();
        let file = app_dir.join("esdmgen.yaml");
        if !file.exists() {
            return (Self::default(), findings);
        }
        let read = fs::read_to_string(&file).map_err(|e| format!("esdmgen.yaml: {e}"));
        let raw = match read.and_then(|source| parse_mappings(&source, "esdmgen.yaml").map_err(|e| e.to_string())) {
            Ok(documents) => Value::Object(documents.into_iter().next().unwrap_or_default()),
            Err(why) => {
                findings.errors.push(format!("core: {why}"));
                return (Self::default(), findings);
            }
        };
        for (path, known) in KNOWN {
            let Some(value) = raw.pointer(path).filter(|v| !v.is_null()) else { continue };
            let path = path.trim_start_matches('/').replace('/', ".");
            let Some(value) = value.as_object() else {
                findings.errors.push(format!("core: esdmgen.yaml: `{path}` is not a mapping"));
                return (Self::default(), findings);
            };
            for key in value.keys().filter(|k| !known.contains(&k.as_str())) {
                let key = if path.is_empty() { key.clone() } else { format!("{path}.{key}") };
                findings.warnings.push(format!("core: esdmgen.yaml: nothing reads the key `{key}`"));
            }
        }
        let text = |key: &str| raw.get(key).and_then(Value::as_str).map(str::to_owned);
        let config = Self {
            target: text("target"),
            model: text("model"),
            out: text("out"),
            wiring: text("wiring"),
            strict_lint: raw.pointer("/lint/strict").and_then(Value::as_bool).unwrap_or(false),
            options: raw.get("options").and_then(Value::as_object).cloned().unwrap_or_default(),
        };
        (config, findings)
    }
}

/// The options that change how the documents of the model are read.
pub fn model_options(options: &Map<String, Value>) -> ModelOptions {
    ModelOptions {
        lang: options.get("rules").and_then(|r| r.get("lang")).cloned(),
        reactions: options.get("reactions").and_then(Value::as_object).cloned().unwrap_or_default(),
    }
}

/// The first `authoring/*.bpmn` by name, so a console's Author tab can load it.
pub fn read_bpmn_source(app_dir: &Path) -> String {
    let Ok(entries) = fs::read_dir(app_dir.join("authoring")) else {
        return String::new();
    };
    let mut files: Vec<_> = entries
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.is_file() && p.extension().is_some_and(|e| e == "bpmn"))
        .collect();
    files.sort();
    files.first().and_then(|p| fs::read_to_string(p).ok()).unwrap_or_default()
}
