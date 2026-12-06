//! The emitted compose stack: an override that publishes only `api`, and a guarded lifecycle.

use anyhow::{Context, Result, bail};
use serde_json::Value;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

const COMPOSE_FILES: [&str; 3] = ["compose.yaml", "compose.yml", "docker-compose.yml"];
const DEFAULT_API_PORT: u16 = 8080;

pub fn find_compose_file(app_dir: &Path) -> Option<PathBuf> {
    COMPOSE_FILES.iter().map(|name| app_dir.join(name)).find(|p| p.is_file())
}

/// Every service keeps its own definition; their host ports are reset and `api` is bound to
/// loopback on `host_port`, so the stack cannot collide with a dev stack or another runner.
#[cfg(test)]
pub fn override_yaml(compose: &Value, host_port: u16) -> Result<String> {
    override_yaml_with(compose, host_port, &[])
}

/// As [`override_yaml`], and `env` goes into every service built from the app (`api`, and a
/// `worker` beside it), which then reach the host (the mock) too.
pub fn override_yaml_with(compose: &Value, host_port: u16, env: &[(String, String)]) -> Result<String> {
    let Some(services) = compose.get("services").and_then(Value::as_object) else {
        bail!("the compose file has no `services`");
    };
    let Some(api) = services.get("api") else {
        bail!("the compose file has no `api` service");
    };
    let container_port = api_container_port(api);
    let mut out = String::from("services:\n");
    for (name, service) in services {
        out.push_str(&format!("  {name}:\n"));
        if name == "api" {
            out.push_str(&format!("    ports: !override\n      - \"127.0.0.1:{host_port}:{container_port}\"\n"));
        } else {
            out.push_str("    ports: !reset []\n");
        }
        if env.is_empty() || (name != "api" && service.get("build").is_none()) {
            continue;
        }
        out.push_str("    extra_hosts:\n      - \"host.docker.internal:host-gateway\"\n    environment:\n");
        for (key, value) in env {
            out.push_str(&format!("      {key}: {}\n", Value::from(value.as_str())));
        }
    }
    Ok(out)
}

/// The container side of the api's first port mapping (`"8080:8080"`, `"127.0.0.1:1:8080/tcp"`,
/// or the long form), defaulting to 8080.
pub fn api_container_port(api: &Value) -> u16 {
    let Some(first) = api.get("ports").and_then(Value::as_array).and_then(|p| p.first()) else {
        return DEFAULT_API_PORT;
    };
    let parsed = match first {
        Value::String(s) => s.rsplit(':').next().and_then(|p| p.split('/').next()).and_then(|p| p.parse().ok()),
        Value::Number(n) => n.as_u64().and_then(|n| u16::try_from(n).ok()),
        Value::Object(o) => o.get("target").and_then(|t| match t {
            Value::Number(n) => n.as_u64().and_then(|n| u16::try_from(n).ok()),
            Value::String(s) => s.parse().ok(),
            _ => None,
        }),
        _ => None,
    };
    parsed.unwrap_or(DEFAULT_API_PORT)
}

/// A compose project that is torn down (`down -v`) when dropped, also on error or panic.
pub struct Stack {
    project: String,
    app_dir: PathBuf,
    files: Vec<PathBuf>,
    log: PathBuf,
    keep: bool,
    up: bool,
}

impl Stack {
    pub fn new(project: String, app_dir: PathBuf, compose: PathBuf, overlay: PathBuf, log: PathBuf, keep: bool) -> Self {
        Self { project, app_dir, files: vec![compose, overlay], log, keep, up: false }
    }

    pub fn project(&self) -> &str {
        &self.project
    }

    pub fn up(&mut self) -> Result<()> {
        self.up = true;
        self.run(&["up", "-d", "--build"])
    }

    pub fn print_logs(&self) {
        let mut cmd = self.command(&["logs", "--no-color", "--tail", "80"]);
        if let Err(e) = cmd.status() {
            eprintln!("  (could not read compose logs: {e})");
        }
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut cmd = Command::new("docker");
        cmd.arg("compose").arg("-p").arg(&self.project).arg("--project-directory").arg(&self.app_dir);
        for file in &self.files {
            cmd.arg("-f").arg(file);
        }
        cmd.args(args);
        cmd
    }

    /// Runs a compose command with its output appended to the run's log file.
    fn run(&self, args: &[&str]) -> Result<()> {
        let log = File::options().create(true).append(true).open(&self.log).context("opening the compose log")?;
        let status = self
            .command(args)
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .status()
            .context("running docker compose")?;
        if !status.success() {
            bail!("docker compose {} failed ({status}):\n{}", args.join(" "), tail(&self.log, 40));
        }
        Ok(())
    }

    fn down(&mut self) {
        if !self.up {
            return;
        }
        self.up = false;
        if self.keep {
            println!("  stack left running: docker compose -p {} down -v --rmi local --remove-orphans", self.project);
            return;
        }
        if let Err(e) = self.run(&["down", "-v", "--rmi", "local", "--remove-orphans"]) {
            eprintln!("  WARN teardown of {}: {e:#}", self.project);
        }
    }
}

impl Drop for Stack {
    fn drop(&mut self) {
        self.down();
    }
}

fn tail(path: &Path, lines: usize) -> String {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let all: Vec<&str> = text.lines().collect();
    all[all.len().saturating_sub(lines)..].join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn override_resets_every_other_service_and_binds_api_to_loopback() {
        let compose = json!({"services": {
            "esdb": {"ports": ["3000:3000"]},
            "api": {"ports": ["8080:3100"]},
            "mongo": {"ports": ["27018:27017"]},
        }});
        let text = override_yaml(&compose, 18150).unwrap();
        assert_eq!(
            text,
            "services:\n  esdb:\n    ports: !reset []\n  api:\n    ports: !override\n      - \"127.0.0.1:18150:3100\"\n  mongo:\n    ports: !reset []\n"
        );
    }

    #[test]
    fn override_needs_an_api_service() {
        assert!(override_yaml(&json!({"services": {"web": {}}}), 1).is_err());
    }

    #[test]
    fn wired_apps_get_their_env_and_the_host_gateway() {
        let compose = json!({"services": {"api": {"ports": ["8080:8080"]}}});
        let env = [("PSP_WEBHOOK_SECRET".to_owned(), "c4".to_owned())];
        let text = override_yaml_with(&compose, 18150, &env).unwrap();
        // Without the gateway entry the container cannot resolve the mock's host name.
        assert!(text.ends_with("    extra_hosts:\n      - \"host.docker.internal:host-gateway\"\n    environment:\n      PSP_WEBHOOK_SECRET: \"c4\"\n"));
    }

    #[test]
    fn a_worker_built_from_the_app_gets_the_env_too_and_a_store_does_not() {
        let compose = json!({"services": {"api": {"build": "."}, "worker": {"build": "."}, "readstore": {"image": "mongo:7"}}});
        let env = [("POSTBOX_BASE_URL".to_owned(), "http://host.docker.internal:18159/postbox".to_owned())];
        let text = override_yaml_with(&compose, 18150, &env).unwrap();
        // The outbound handlers run in the worker; without the env they call the real provider.
        let worker = &text[text.find("  worker:").unwrap()..];
        assert!(worker.contains("POSTBOX_BASE_URL") && worker.contains("host-gateway"));
        assert_eq!(text.matches("environment:").count(), 2, "api and worker only: {text}");
    }

    #[test]
    fn api_port_forms() {
        assert_eq!(api_container_port(&json!({"ports": ["127.0.0.1:1:9000/tcp"]})), 9000);
        assert_eq!(api_container_port(&json!({"ports": [{"target": 7000, "published": 1}]})), 7000);
        assert_eq!(api_container_port(&json!({"ports": [3100]})), 3100);
        assert_eq!(api_container_port(&json!({})), 8080);
    }
}
