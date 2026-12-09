use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Component, Path};

/// The emitted file tree: relative path to contents, written in one go.
#[derive(Debug, Default)]
pub struct GeneratedProject {
    files: BTreeMap<String, String>,
}

impl GeneratedProject {
    pub fn add(&mut self, path: impl Into<String>, contents: impl Into<String>) {
        self.files.insert(path.into(), contents.into());
    }

    pub fn files(&self) -> &BTreeMap<String, String> {
        &self.files
    }

    /// Writes the tree and removes what the last generation wrote there and this one does not. Every other file of the
    /// folder stays as it is.
    pub fn write_to(&self, dir: &Path) -> io::Result<()> {
        let stale = last_written(dir)?.into_iter().filter(|path| !self.files.contains_key(path));
        for path in stale {
            match fs::remove_file(dir.join(path)) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
                _ => {}
            }
        }
        let list: String = self.files.keys().map(|path| format!("{path}\n")).collect();
        for (path, contents) in self.files.iter().chain([(&LIST.to_owned(), &list)]) {
            let full = dir.join(path);
            if let Some(parent) = full.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(full, contents)?;
        }
        Ok(())
    }
}

/// The generator's own list of what it wrote, one path per line.
const LIST: &str = ".generated-files";

/// The files of the last generation; a line that leads out of the folder is none of them.
fn last_written(dir: &Path) -> io::Result<Vec<String>> {
    let list = match fs::read_to_string(dir.join(LIST)) {
        Ok(list) => list,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let inside = |path: &&str| !path.is_empty() && Path::new(path).components().all(|part| matches!(part, Component::Normal(_)));
    Ok(list.lines().filter(inside).map(str::to_owned).collect())
}
