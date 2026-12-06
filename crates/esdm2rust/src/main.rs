mod adapter;
mod config;
mod project;
mod rules;
mod rust;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use esdm_model::lint::EsdmLinter;
use serde_json::{Value, json};

use crate::config::AppConfig;

#[derive(Parser)]
#[command(name = "esdmgen", about = "ESDM model in, a runnable Rust app out")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Generate an application from the ESDM model of an app directory.
    Generate {
        /// The app directory holding esdmgen.yaml.
        #[arg(default_value = ".")]
        app_dir: PathBuf,
        /// Target adapter id.
        #[arg(short, long)]
        target: Option<String>,
        /// Model directory, relative to the app directory.
        #[arg(short, long)]
        model: Option<String>,
        /// Output directory, relative to the app directory.
        #[arg(short, long)]
        out: Option<String>,
        /// Skip the esdm lint gate.
        #[arg(long)]
        skip_lint: bool,
        /// Treat lint warnings as errors.
        #[arg(long)]
        strict: bool,
    },
    /// List the available generation targets.
    Targets {
        /// Output as JSON (name, description, slug).
        #[arg(long)]
        json: bool,
    },
}

fn main() -> ExitCode {
    match Cli::parse().command {
        Commands::Generate { app_dir, target, model, out, skip_lint, strict } => {
            let request = Request { target, model, out, skip_lint, strict };
            match generate(&app_dir, request) {
                Ok(()) => ExitCode::SUCCESS,
                Err(message) => {
                    eprintln!("\n[ERROR] {message}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Targets { json } => {
            targets(json);
            ExitCode::SUCCESS
        }
    }
}

fn targets(as_json: bool) {
    let adapters = adapter::registry();
    if as_json {
        let list: Vec<Value> =
            adapters.iter().map(|a| json!({ "name": a.name(), "description": a.description(), "slug": a.slug() })).collect();
        println!("{}", Value::Array(list));
        return;
    }
    println!();
    for a in adapters {
        println!("  {}\n      {}\n      output subdirectory: {}/\n", a.name(), a.description(), a.slug());
    }
}

struct Request {
    target: Option<String>,
    model: Option<String>,
    out: Option<String>,
    skip_lint: bool,
    strict: bool,
}

fn generate(app_dir: &Path, request: Request) -> Result<(), String> {
    let config = AppConfig::read(app_dir);
    let target = request
        .target
        .or(config.target.clone())
        .filter(|t| !t.is_empty())
        .ok_or("No target adapter given (set `target:` in esdmgen.yaml or pass --target).")?;
    let model_dir = app_dir.join(request.model.or(config.model.clone()).unwrap_or_else(|| "model".to_owned()));
    let out_dir = app_dir.join(request.out.or(config.out.clone()).unwrap_or_else(|| "generated".to_owned()));
    let adapter = adapter::find(&target)?;

    if !request.skip_lint {
        lint(&model_dir, request.strict || config.strict_lint)?;
    }
    println!("\nGenerating \"{}\" from {}\n", adapter.name(), model_dir.display());
    let model = esdm_model::load_model(&model_dir).map_err(|e| e.to_string())?;
    rules::validate_state_machines(&model, request.strict || config.strict_lint)?;
    let mut options = config.options;
    options.insert("bpmnSource".to_owned(), Value::from(config::read_bpmn_source(app_dir)));
    if let Some(dir) = rust::external::wiring_dir(&model_dir) {
        options.insert("wiringDir".to_owned(), Value::from(dir.to_string_lossy().into_owned()));
    }
    let project = adapter.generate(&model, &options)?;
    let target_dir = out_dir.join(adapter.slug());
    project.write_to(&target_dir).map_err(|e| format!("cannot write {}: {e}", target_dir.display()))?;
    for path in project.files().keys() {
        println!(" * {path}");
    }
    println!("\n[OK] Wrote {} files to {}", project.files().len(), target_dir.display());
    Ok(())
}

/// The esdm lint gate: an invalid model never reaches the adapter.
fn lint(model_dir: &Path, strict: bool) -> Result<(), String> {
    let linter = EsdmLinter::new(None);
    if !linter.is_available() {
        return Err(format!("Cannot validate the model: {}", linter.binary_hint()));
    }
    println!("\nLinting model in {}\n", model_dir.display());
    let result = linter.lint(model_dir).map_err(|e| e.to_string())?;
    for finding in result.errors().into_iter().chain(result.warnings()) {
        let kind = if finding.is_error() { "error" } else { "warning" };
        println!("  {kind} {} ({})", finding.message, finding.location());
    }
    if result.has_errors() {
        return Err("Model is not valid ESDM - aborting before generation.".to_owned());
    }
    if strict && !result.warnings().is_empty() {
        return Err("Lint warnings present and --strict is set - aborting.".to_owned());
    }
    if result.is_clean() {
        println!("Model passes esdm lint cleanly.");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The todo app with its state machine edited, generated through the CLI path into the temp dir.
    fn generate_todo(from: &str, to: &str, strict: bool) -> Result<(), String> {
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/todo/model");
        let app = std::env::temp_dir().join(format!("esdm-0001-gate-{}-{}", std::process::id(), to.len() + usize::from(strict)));
        let _ = std::fs::remove_dir_all(&app);
        std::fs::create_dir_all(app.join("model")).unwrap();
        for entry in std::fs::read_dir(&source).unwrap() {
            let path = entry.unwrap().path();
            let text = std::fs::read_to_string(&path).unwrap();
            let text = if path.ends_with("task.statemachine.yaml") { text.replacen(from, to, 1) } else { text };
            std::fs::write(app.join("model").join(path.file_name().unwrap()), text).unwrap();
        }
        // --skip-lint skips the external esdm lint only; the generator's own gates still run.
        let request = Request { target: Some("rust-eventsourcingdb".to_owned()), model: None, out: None, skip_lint: true, strict };
        let generated = generate(&app, request);
        let _ = std::fs::remove_dir_all(&app);
        generated
    }

    #[test]
    fn generation_aborts_on_an_unreachable_state() {
        let error = generate_todo("  - { name: deleted, final: true }", "  - { name: deleted, final: true }\n  - { name: archived }", false).unwrap_err();
        assert!(error.contains("  error task.task: state \"archived\" is unreachable from \"open\""), "{error}");
    }

    #[test]
    fn strict_turns_a_coverage_warning_into_an_abort() {
        let uncovered = ("  - { on: task-deleted, to: deleted }", "  - { on: task-deleted, to: deleted }\n  - { on: task-added, to: deleted }");
        assert!(generate_todo(uncovered.0, uncovered.1, false).is_ok());
        let error = generate_todo(uncovered.0, uncovered.1, true).unwrap_err();
        assert!(error.contains("2 unconditional transitions target \"deleted\""), "{error}");
    }
}
