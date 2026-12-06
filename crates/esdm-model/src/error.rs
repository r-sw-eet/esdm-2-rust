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
    #[error("invalid YAML in {path}: {message}")]
    Yaml { path: PathBuf, message: String },
    /// No document of kind `domain` was found.
    #[error("Model contains no `domain` document.")]
    NoDomain,
    /// A lifecycle annotation holds something other than create, mutate or delete.
    #[error("\"{0}\" is not a valid lifecycle")]
    InvalidLifecycle(String),
}
