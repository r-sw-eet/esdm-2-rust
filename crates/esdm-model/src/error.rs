use std::path::PathBuf;

/// Why a model directory could not be loaded or resolved.
#[derive(Debug, thiserror::Error)]
pub enum ModelError {
    /// The model directory is missing or not a directory.
    #[error("Model directory \"{0}\" does not exist.")]
    DirectoryMissing(PathBuf),
    /// A file or directory could not be read.
    #[error("failed to read {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// A file is not valid YAML.
    #[error("{path}: {message}")]
    Yaml { path: String, message: String },
    /// No document of kind `domain` was found.
    #[error("Model contains no `domain` document.")]
    NoDomain,
    /// An app has one domain.
    #[error("the model has {} domains ({}), an app has one", .0.len(), .0.join(", "))]
    SeveralDomains(Vec<String>),
    /// A lifecycle annotation holds something other than create, mutate or delete.
    #[error("{name}: \"{lifecycle}\" is not a valid lifecycle (create, mutate or delete)")]
    InvalidLifecycle { name: String, lifecycle: String },
}
