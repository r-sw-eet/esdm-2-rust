//! M16 `app`: the role a process runs (`APP_ROLE`), the boot probe of every store (1002 section 11)
//! and the worker's heartbeat, which `ops status --alive` reads.

use std::future::Future;
use std::time::Duration;

use tokio::task::JoinHandle;

use crate::AppState;
use crate::failure::{Failure, delay};

/// Exit codes of 1001 M16.
pub const EXIT_USAGE: u8 = 64;
pub const EXIT_MISCONFIGURED: u8 = 78;

/// Where the worker writes its heartbeat, as `ops status --alive` reads it.
pub const HEARTBEAT: &str = "/tmp/esdm-worker.alive";
const BEAT_EVERY: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Api,
    Worker,
    All,
}

impl Role {
    /// The role of `APP_ROLE`; an unset or unknown value is refused, never a silent `all`.
    pub fn from_env() -> Result<Self, String> {
        Self::parse(std::env::var("APP_ROLE").ok().as_deref())
    }

    fn parse(value: Option<&str>) -> Result<Self, String> {
        match value {
            Some("api") => Ok(Self::Api),
            Some("worker") => Ok(Self::Worker),
            Some("all") => Ok(Self::All),
            Some(other) => Err(format!("APP_ROLE={other} is no role: api, worker or all")),
            None => Err("APP_ROLE is not set: api, worker or all".to_owned()),
        }
    }

    pub fn serves_http(self) -> bool {
        matches!(self, Self::Api | Self::All)
    }

    pub fn runs_worker(self) -> bool {
        matches!(self, Self::Worker | Self::All)
    }
}

/// A store host must resolve at boot; one that does not is a setting to fix, not an outage.
pub async fn resolves(host: &str, port: u16) -> Result<(), String> {
    match tokio::net::lookup_host((host, port)).await {
        Ok(mut found) => found.next().map(|_| ()).ok_or_else(|| format!("{host} resolves to no address")),
        Err(error) => Err(format!("{host} does not resolve: {error}")),
    }
}

/// Runs a boot step until it passes (nimbus `atBoot`): a configuration error ends the boot, any other
/// failure is waited out with the M5 pace.
pub async fn until_up<T, F, Fut>(store: &str, mut probe: F) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Failure>>,
{
    for attempt in 1.. {
        match probe().await {
            Ok(value) => return Ok(value),
            Err(failure) if failure.misconfigured => return Err(failure.message),
            Err(failure) => {
                let wait = delay(attempt);
                tracing::warn!(store, error = %failure.message, ?wait, "store not up yet, probing again");
                tokio::time::sleep(wait).await;
            }
        }
    }
    unreachable!("the probes never run out")
}

/// M16 `probe_stores` (D4): an authenticated call to every store, so a wrong token, password or
/// database name ends the boot with exit 78 instead of an app that answers and does nothing.
pub async fn probe_stores(app: &AppState, read_store_url: &str) -> Result<(), String> {
    app.store.probe().await.map_err(|e| format!("event store: {e}"))?;
    let options = mongodb::options::ClientOptions::parse(read_store_url).await.map_err(|e| format!("read store: {e}"))?;
    for host in &options.hosts {
        if let mongodb::options::ServerAddress::Tcp { host, port } = host {
            resolves(host, port.unwrap_or(27017)).await.map_err(|e| format!("read store: {e}"))?;
        }
    }
    // Listing the app's collections needs its credentials, where a ping does not.
    until_up("read store", || async { app.db.list_collection_names().await.map(|_| ()).map_err(Failure::from) })
        .await
        .map_err(|e| format!("read store: {e}"))
}

/// The heartbeat file, `$OPS_HEARTBEAT` or the default.
/// The api's compose healthcheck (`app health`): 0 when GET /health on `port` answers 200, else 1.
pub fn health_probe(port: &str) -> u8 {
    use std::io::{Read, Write};
    let answered = || -> std::io::Result<bool> {
        let address = format!("127.0.0.1:{port}").parse().map_err(std::io::Error::other)?;
        let mut stream = std::net::TcpStream::connect_timeout(&address, Duration::from_secs(5))?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        write!(stream, "GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n")?;
        let mut head = [0_u8; 12];
        stream.read_exact(&mut head)?;
        Ok(head.starts_with(b"HTTP/1.1 200") || head.starts_with(b"HTTP/1.0 200"))
    };
    u8::from(!answered().unwrap_or(false))
}

pub fn heartbeat_file() -> String {
    std::env::var("OPS_HEARTBEAT").unwrap_or_else(|_| HEARTBEAT.to_owned())
}

/// The worker's beat: while every feed task runs (retrying and halted ones too) it writes the time
/// to the heartbeat file and stores any status a failed write left behind. A task that ended stops
/// the beat and the process (exit 1), so the container is restarted.
pub async fn supervise(app: AppState, tasks: Vec<JoinHandle<()>>) {
    beat(&app.subscriptions, &tasks, &heartbeat_file()).await;
    std::process::exit(1);
}

/// Beats until a task ends, then removes the beat, so `ops status --alive` fails at once.
async fn beat(registry: &crate::registry::Registry, tasks: &[JoinHandle<()>], file: &str) {
    loop {
        if let Some(index) = tasks.iter().position(JoinHandle::is_finished) {
            tracing::error!(critical = true, task = index, "a feed task ended; the heartbeat stops and the worker exits");
            clear_heartbeat(file);
            return;
        }
        if let Err(error) = std::fs::write(file, chrono::Utc::now().to_rfc3339()) {
            tracing::warn!(%file, %error, "heartbeat not written");
        }
        registry.resync().await;
        tokio::time::sleep(BEAT_EVERY).await;
    }
}

/// Removes a beat, also one an earlier run of the worker left, so it never vouches for this one.
pub fn clear_heartbeat(file: &str) {
    if let Err(error) = std::fs::remove_file(file)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(%file, %error, "heartbeat not removed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unset_or_unknown_role_is_refused_never_a_silent_all() {
        assert_eq!(Role::parse(Some("api")), Ok(Role::Api));
        assert!(Role::parse(None).is_err());
        assert!(Role::parse(Some("both")).is_err());
        assert!(Role::Api.serves_http() && !Role::Api.runs_worker());
        assert!(!Role::Worker.serves_http() && Role::Worker.runs_worker());
        assert!(Role::All.serves_http() && Role::All.runs_worker());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_api_healthcheck_passes_only_on_a_200_from_health() {
        use axum::http::StatusCode;
        let serve = |status: StatusCode| async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port().to_string();
            let app = axum::Router::new().route("/health", axum::routing::get(move || async move { status }));
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            port
        };
        let (up, down) = (serve(StatusCode::OK).await, serve(StatusCode::SERVICE_UNAVAILABLE).await);
        let probe = |port: String| tokio::task::spawn_blocking(move || health_probe(&port));
        assert_eq!(probe(up).await.unwrap(), 0);
        assert_eq!(probe(down).await.unwrap(), 1);
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port().to_string();
        assert_eq!(probe(closed).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn a_feed_task_that_ends_stops_the_beat_at_once() {
        let file = std::env::temp_dir().join(format!("esdm-beat-{}", uuid::Uuid::new_v4())).display().to_string();
        let registry = crate::registry::Registry::memory();
        let running = vec![tokio::spawn(std::future::pending::<()>())];
        assert!(tokio::time::timeout(Duration::from_millis(300), beat(&registry, &running, &file)).await.is_err(), "the beat stopped while every task ran");
        assert!(std::path::Path::new(&file).exists(), "no beat written");
        let ended = vec![tokio::spawn(std::future::pending::<()>()), tokio::spawn(async {})];
        tokio::time::sleep(Duration::from_millis(50)).await;
        tokio::time::timeout(Duration::from_secs(1), beat(&registry, &ended, &file)).await.expect("the beat went on after a task ended");
        // A stale beat would vouch for a dead worker for another 30 s.
        assert!(!std::path::Path::new(&file).exists(), "the beat file is still there");
        running[0].abort();
        ended[0].abort();
    }

    #[tokio::test]
    async fn a_host_that_does_not_resolve_is_a_setting_not_an_outage() {
        assert!(resolves("localhost", 80).await.is_ok());
        assert!(resolves("no-such-host.invalid", 80).await.is_err());
    }

    #[tokio::test]
    async fn boot_waits_out_an_outage_but_stops_at_a_refused_setting() {
        let tries = std::sync::atomic::AtomicUsize::new(0);
        let up = until_up("s", || async {
            let n = tries.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n < 1 { Err(Failure::transient("connection refused")) } else { Ok(n) }
        });
        assert_eq!(up.await, Ok(1));
        // A failure that is neither an outage nor a setting is waited out too (nimbus `atBoot`).
        let tries = std::sync::atomic::AtomicUsize::new(0);
        let up = until_up("s", || async {
            let n = tries.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if n < 1 { Err(Failure::fatal("not primary")) } else { Ok(n) }
        });
        assert_eq!(up.await, Ok(1));
        let setting = Failure { misconfigured: true, ..Failure::fatal("password authentication failed") };
        let refused: Result<(), String> = until_up("s", || { let setting = setting.clone(); async move { Err(setting) } }).await;
        assert_eq!(refused, Err("password authentication failed".to_owned()));
    }
}
