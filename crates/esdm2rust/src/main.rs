use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use esdm_model::lint::EsdmLinter;
use esdm_model::{Findings, create_model, load_directory};
use serde_json::{Value, json};

use esdm2rust::config::{self, AppConfig};
use esdm2rust::{adapter, gates};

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
        /// The folder of the wiring files, relative to the app directory.
        #[arg(short, long)]
        wiring: Option<String>,
        /// Skip the external esdm lint; the generator's own checks always run.
        #[arg(long)]
        skip_lint: bool,
        /// Treat every warning as an error.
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
        Commands::Generate { app_dir, target, model, out, wiring, skip_lint, strict } => {
            let request = Request { target, model, out, wiring, skip_lint, strict };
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
    wiring: Option<String>,
    skip_lint: bool,
    strict: bool,
}

/// Prints every finding; with `strict` a warning is an error. `what` starts the sentence that ends the run.
fn report(findings: &Findings, strict: bool, what: &str) -> Result<(), String> {
    let (warnings, strict_errors) = if strict { (&[][..], &findings.warnings[..]) } else { (&findings.warnings[..], &[][..]) };
    warnings.iter().for_each(|warning| println!("  warning {warning}"));
    let errors: Vec<&String> = findings.errors.iter().chain(strict_errors).collect();
    errors.iter().for_each(|error| println!("  error {error}"));
    if errors.is_empty() { Ok(()) } else { Err(format!("{what} - aborting before generation.")) }
}

fn generate(app_dir: &Path, request: Request) -> Result<(), String> {
    let (config, found) = AppConfig::read(app_dir);
    let strict = request.strict || config.strict_lint;
    report(&found, strict, "The configuration breaks a rule")?;
    let target = request
        .target
        .or(config.target.clone())
        .filter(|t| !t.is_empty())
        .ok_or("No target adapter given (set `target:` in esdmgen.yaml or pass --target).")?;
    let model_dir = app_dir.join(request.model.or(config.model.clone()).unwrap_or_else(|| "model".to_owned()));
    let out_dir = app_dir.join(request.out.or(config.out.clone()).unwrap_or_else(|| "generated".to_owned()));
    let wiring_dir = match request.wiring.as_ref().or(config.wiring.as_ref()) {
        Some(given) => Some(app_dir.join(given)),
        None => gates::wiring::wiring_dir(&model_dir),
    };
    let adapter = adapter::find(&target)?;

    // --skip-lint skips only the external esdm lint; the generator's own gates below always run.
    if !request.skip_lint {
        lint(&model_dir, strict)?;
    }
    println!("\nGenerating \"{}\" from {}\n", adapter.name(), model_dir.display());
    let read = || {
        let model = create_model(&load_directory(&model_dir).map_err(|e| e.to_string())?, &config::model_options(&config.options)).map_err(|e| e.to_string())?;
        if let Some(missing) = wiring_dir.as_ref().filter(|d| !d.is_dir()) {
            return Err(format!("the wiring folder \"{}\" does not exist", missing.display()));
        }
        Ok((model, gates::wiring::load(wiring_dir.as_deref())?))
    };
    let (model, wiring) = read().or_else(|why: String| {
        report(&Findings { errors: vec![format!("core: {why}")], warnings: Vec::new() }, strict, "The model cannot be read")?;
        Err(why)
    })?;
    report(&gates::findings(&model, &wiring), strict, "The model breaks a rule")?;

    let mut options = config.options;
    options.insert("bpmnSource".to_owned(), Value::from(config::read_bpmn_source(app_dir)));
    if let Some(dir) = wiring_dir {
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
