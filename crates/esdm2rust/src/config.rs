use std::fs;
use std::path::Path;

use serde_json::{Map, Value};

/// An app directory's `esdmgen.yaml`; a missing or unreadable file means all defaults.
#[derive(Debug, Default)]
pub struct AppConfig {
    pub target: Option<String>,
    pub model: Option<String>,
    pub out: Option<String>,
    pub strict_lint: bool,
    pub options: Map<String, Value>,
}

impl AppConfig {
    pub fn read(app_dir: &Path) -> Self {
        let Ok(source) = fs::read_to_string(app_dir.join("esdmgen.yaml")) else {
            return Self::default();
        };
        let Some(Value::Object(raw)) = esdm_model::yaml::parse_documents(&source).ok().and_then(|d| d.into_iter().next())
        else {
            return Self::default();
        };
        let text = |key: &str| raw.get(key).and_then(Value::as_str).map(str::to_owned);
        Self {
            target: text("target"),
            model: text("model"),
            out: text("out"),
            strict_lint: raw.get("lint").and_then(|l| l.get("strict")).and_then(Value::as_bool).unwrap_or(false),
            options: raw.get("options").and_then(Value::as_object).cloned().unwrap_or_default(),
        }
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
