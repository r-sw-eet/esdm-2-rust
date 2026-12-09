use std::fs;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

use crate::error::ModelError;
use crate::yaml::parse_documents;

/// One parsed YAML document, before any resolution.
pub type RawDocument = Map<String, Value>;

/// Loads every `.yaml`/`.yml` file under `directory` (recursively, files in path order) and
/// returns each non-empty mapping document of each file.
pub fn load_directory(directory: &Path) -> Result<Vec<RawDocument>, ModelError> {
    if !directory.is_dir() {
        return Err(ModelError::DirectoryMissing(directory.to_path_buf()));
    }

    let mut files = Vec::new();
    collect_yaml_files(directory, &mut files)?;
    // The sibling sorts the joined path strings, which is not the component order Path compares by.
    files.sort_by_key(|path| path.to_string_lossy().into_owned());

    let mut documents = Vec::new();
    for file in files {
        let source = fs::read_to_string(&file).map_err(|source| ModelError::Io {
            path: file.clone(),
            source,
        })?;
        let name = file.strip_prefix(directory).unwrap_or(&file).to_string_lossy();
        documents.extend(parse_mappings(&source, &name)?);
    }

    Ok(documents)
}

/// The mappings of a YAML stream, empty documents left out; what is none names its file.
pub fn parse_mappings(source: &str, file: &str) -> Result<Vec<RawDocument>, ModelError> {
    let fail = |message: String| ModelError::Yaml { path: file.to_owned(), message };
    let merges = |line: &str| line.trim_start().trim_start_matches("- ").trim_start().strip_prefix("<<").is_some_and(|r| r.trim_start().starts_with(':'));
    let parsed = parse_documents(source).map_err(|e| fail(e.lines().next().unwrap_or_default().to_owned()))?;
    if source.lines().any(merges) {
        return Err(fail("a merge key \"<<\" is not YAML 1.2, write the keys out".to_owned()));
    }
    let mut documents = Vec::new();
    for document in parsed {
        match document {
            Value::Object(map) if map.is_empty() => {}
            Value::Object(map) => documents.push(map),
            Value::Null => {}
            _ => return Err(fail("a document is not a YAML mapping".to_owned())),
        }
    }
    Ok(documents)
}

fn collect_yaml_files(directory: &Path, files: &mut Vec<PathBuf>) -> Result<(), ModelError> {
    let io_error = |source| ModelError::Io {
        path: directory.to_path_buf(),
        source,
    };
    for entry in fs::read_dir(directory).map_err(io_error)? {
        let entry = entry.map_err(io_error)?;
        let kind = entry.file_type().map_err(io_error)?;
        let path = entry.path();
        if kind.is_dir() {
            collect_yaml_files(&path, files)?;
        } else if kind.is_file() && is_yaml(&entry.file_name().to_string_lossy()) {
            files.push(path);
        }
    }

    Ok(())
}

fn is_yaml(name: &str) -> bool {
    name.ends_with(".yaml") || name.ends_with(".yml")
}
