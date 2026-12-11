//! The native C4 cross-generator conformance runner for the `rust-esdb` and `rust-postgres` targets.
//!
//! It implements the runner contract in `esdm-extensions/conformance/README.md`: boot the app's
//! compose stack, fire the scenario, normalize the observations and diff them against the golden
//! answers. Generation is injected through [`Generate`], or skipped with [`AppSource::Prebuilt`].

pub mod compose;
pub mod differ;
pub mod http;
pub mod mock;
pub mod normalize;
pub mod registry;
pub mod runner;
pub mod yaml;

pub use differ::{Comparison, Divergence, Observations};
pub use runner::{AppSource, BASE_PORT, Generate, Options, Outcome, TARGET, run_all, run_app};

use std::path::{Path, PathBuf};

/// This workspace's root, as built.
pub fn workspace_root() -> PathBuf {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest.ancestors().nth(2).unwrap_or(manifest).to_path_buf()
}

/// `$ESDM_EXTENSIONS`, else the `esdm-extensions` checkout next to this workspace.
pub fn default_extensions_dir() -> PathBuf {
    std::env::var_os("ESDM_EXTENSIONS").map_or_else(
        || workspace_root().parent().map(|p| p.join("esdm-extensions")).unwrap_or_default(),
        PathBuf::from,
    )
}

/// Run directories go under `target/c4` of this workspace.
pub fn default_work_dir() -> PathBuf {
    workspace_root().join("target/c4")
}
