//! The ESDM model layer: loads a directory of multi-document ESDM YAML files into a resolved,
//! typed [`Model`] that the emitters consume. Ported from the `esdm-2-nimbus` model layer.

mod error;
mod factory;
pub mod js;
pub mod lint;
mod loader;
pub mod names;
mod types;
pub mod yaml;

use std::path::Path;

pub use error::ModelError;
pub use factory::{ModelOptions, create_model};
pub use loader::{RawDocument, load_directory, parse_mappings};
pub use types::*;

/// Loads every ESDM YAML file under `dir` and resolves it into a [`Model`].
pub fn load_model(dir: &Path) -> Result<Model, ModelError> {
    create_model(&load_directory(dir)?, &ModelOptions::default())
}
