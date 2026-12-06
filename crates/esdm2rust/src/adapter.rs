use esdm_model::Model;
use serde_json::{Map, Value};

use crate::project::GeneratedProject;

/// One generation target: a model in, a project tree out.
pub trait Adapter {
    fn name(&self) -> &'static str;
    fn description(&self) -> &'static str;
    /// The output subdirectory, so several targets can share one `generated/`.
    fn slug(&self) -> &'static str;
    fn generate(&self, model: &Model, options: &Map<String, Value>) -> Result<GeneratedProject, String>;
}

pub fn registry() -> Vec<Box<dyn Adapter>> {
    use crate::rust::{Backend, RustAdapter};
    vec![Box::new(RustAdapter(Backend::EventSourcingDb)), Box::new(RustAdapter(Backend::Postgres))]
}

pub fn find(name: &str) -> Result<Box<dyn Adapter>, String> {
    registry().into_iter().find(|a| a.name() == name || a.slug() == name).ok_or_else(|| {
        let known: Vec<_> = registry().iter().map(|a| a.name()).collect();
        format!("Unknown target \"{name}\". Known targets: {}", known.join(", "))
    })
}
