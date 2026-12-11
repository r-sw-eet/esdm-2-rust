use clap::Parser;
use esdm_conformance::{AppSource, Options};
use std::path::PathBuf;
use std::process::ExitCode;

/// C4 conformance: the Rust target against the golden answers in ../esdm-extensions/conformance.
#[derive(Parser)]
#[command(name = "esdm-conformance")]
struct Cli {
    /// Scenario names (files in conformance/scenarios); app N gets host port --port + N.
    #[arg(required = true)]
    apps: Vec<String>,
    /// Run against an already generated app (a directory holding compose.yaml), skipping generation.
    #[arg(long, value_name = "DIR")]
    app_dir: Option<PathBuf>,
    /// The esdm-extensions checkout [default: $ESDM_EXTENSIONS or the sibling checkout].
    #[arg(long, value_name = "DIR")]
    extensions: Option<PathBuf>,
    /// Where run directories go [default: target/c4 in this workspace].
    #[arg(long, value_name = "DIR")]
    work_dir: Option<PathBuf>,
    /// First host port for the api.
    #[arg(long, default_value_t = esdm_conformance::BASE_PORT)]
    port: u16,
    /// Leave the stack running after the run.
    #[arg(long)]
    keep: bool,
    /// The target name the scenario's `targets:` and the registry know (`rust-esdb`, `rust-postgres`).
    #[arg(long, default_value = esdm_conformance::TARGET)]
    target: String,
    /// Run even when the scenario's `targets:` does not list the target.
    #[arg(long)]
    force: bool,
    /// Only write the normalized observations to the run directory, do not compare.
    #[arg(long)]
    record: bool,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let Some(app_dir) = cli.app_dir else {
        eprintln!("[ERROR] no generator is wired into this binary yet; pass --app-dir <generated app>");
        return ExitCode::from(2);
    };
    if cli.apps.len() != 1 {
        eprintln!("[ERROR] --app-dir holds one app, so name exactly one scenario");
        return ExitCode::from(2);
    }
    let mut opts = Options::new(
        cli.extensions.unwrap_or_else(esdm_conformance::default_extensions_dir),
        cli.work_dir.unwrap_or_else(esdm_conformance::default_work_dir),
    );
    opts.port = cli.port;
    opts.keep = cli.keep;
    opts.force = cli.force;
    opts.target = cli.target;
    opts.record = cli.record;
    let code = esdm_conformance::run_all(&cli.apps, &AppSource::Prebuilt(app_dir), &opts);
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}
