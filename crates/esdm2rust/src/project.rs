use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::Path;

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

    /// Replaces `dir` with exactly this tree, so a renamed model element leaves no stale file.
    /// `target/` survives, so regenerating does not throw away the app's build cache.
    pub fn write_to(&self, dir: &Path) -> io::Result<()> {
        if dir.is_dir() {
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                if entry.file_name() == "target" {
                    continue;
                }
                if entry.file_type()?.is_dir() {
                    fs::remove_dir_all(entry.path())?;
                } else {
                    fs::remove_file(entry.path())?;
                }
            }
        }
        for (path, contents) in &self.files {
            let full = dir.join(path);
            if let Some(parent) = full.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(full, contents)?;
        }
        Ok(())
    }
}
