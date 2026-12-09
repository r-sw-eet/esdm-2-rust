//! M16 `app`: the role a process runs (`APP_ROLE`), the boot probe of every store (1002 section 11)
//! and the worker's heartbeat, which `ops status --alive` reads.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use axum::extract::{Request, State};
use axum::http::Method;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use mongodb::Database;
use mongodb::bson::{Document, doc};
use mongodb::options::ClientOptions;
use tokio::task::JoinHandle;

use crate::error::ApiError;
use crate::failure::{DETERMINISTIC_ATTEMPTS, Failure, delay};
use crate::registry::Ended;
use crate::subscription::STOP_DEADLINE;
use crate::{AppState, Settings};

pub const MONGO_POOL: u32 = 100;
pub const MONGO_LIFE: Duration = Duration::from_secs(30);
pub const MONGO_CONNECT: Duration = Duration::from_secs(10);
pub const MONGO_WAIT: Duration = Duration::from_secs(5);
pub const MONGO_READ: Duration = Duration::from_secs(10);

/// The bounds of the read store's client. The driver has none for the wait on a full pool, for the life of a
/// connection in use and for one read, so the nearest ones are set.
pub fn bounded(mut options: ClientOptions) -> ClientOptions {
    options.max_pool_size = Some(MONGO_POOL);
    options.max_idle_time = Some(MONGO_LIFE);
    options.connect_timeout = Some(MONGO_CONNECT);
    options.server_selection_timeout = Some(MONGO_WAIT);
    options
}

/// A call of the read store that gets no answer in time, for a connection of a full pool included, fails as an outage.
pub trait Answered<T>: IntoFuture<Output = mongodb::error::Result<T>> + Sized {
    fn answered(self) -> impl Future<Output = mongodb::error::Result<T>> + Send
    where
        Self::IntoFuture: Send,
    {
        let call = tokio::time::timeout(MONGO_READ, self);
        async { call.await.unwrap_or_else(|_| Err(no_answer())) }
    }
}

impl<T, F: IntoFuture<Output = mongodb::error::Result<T>>> Answered<T> for F {}

pub fn no_answer() -> mongodb::error::Error {
    std::io::Error::new(std::io::ErrorKind::TimedOut, format!("the read store gave no answer within {} s", MONGO_READ.as_secs())).into()
}

/// The hosts of the read store for the log: an error of the driver names one only now and then, an answer never.
static READ_STORE: std::sync::OnceLock<String> = std::sync::OnceLock::new();

pub fn read_store_hosts() -> &'static str {
    READ_STORE.get().map_or("", String::as_str)
}

pub async fn read_store(settings: &Settings) -> Result<Database, String> {
    let options = ClientOptions::parse(&settings.mongo_url).await.map_err(|e| format!("readStore: {e}"))?;
    READ_STORE.get_or_init(|| options.hosts.iter().map(ToString::to_string).collect::<Vec<_>>().join(","));
    let client = mongodb::Client::with_options(bounded(options)).map_err(|e| format!("readStore: {e}"))?;
    Ok(client.database(&settings.mongo_db))
}

/// What the worker has prepared, as this process saw it last: both stay true once they are.
#[derive(Clone, Default)]
pub struct Gate(Arc<(AtomicBool, AtomicBool)>);

impl Gate {
    async fn rows_upgraded(&self, app: &AppState) -> Result<bool, ApiError> {
        if !self.0.0.load(Ordering::Relaxed) && crate::rows::upgraded(&app.db, crate::READ_MODELS).await? {
            self.0.0.store(true, Ordering::Relaxed);
        }
        Ok(self.0.0.load(Ordering::Relaxed))
    }

    async fn subscriptions_placed(&self, app: &AppState) -> Result<bool, ApiError> {
        if !self.0.1.load(Ordering::Relaxed) && app.subscriptions.placed().await? {
            self.0.1.store(true, Ordering::Relaxed);
        }
        Ok(self.0.1.load(Ordering::Relaxed))
    }

    /// Whether the rows are upgraded and the start positions are stored.
    pub async fn is_open(&self, app: &AppState) -> Result<bool, ApiError> {
        Ok(self.rows_upgraded(app).await? && self.subscriptions_placed(app).await?)
    }
}

/// Before the rows are upgraded a query would leave some out, and a command taken before the subscriptions know where
/// they start would be stored without its reactions.
pub async fn started(State(app): State<AppState>, request: Request, next: Next) -> Response {
    if matches!(request.uri().path(), "/health" | "/health/subscriptions" | "/health/ready") {
        return next.run(request).await;
    }
    let command = request.method() == Method::POST;
    let ready = async { Ok::<_, ApiError>(app.gate.rows_upgraded(&app).await? && (!command || app.gate.subscriptions_placed(&app).await?)) };
    match ready.await {
        Ok(true) => next.run(request).await,
        Ok(false) => ApiError::starting().into_response(),
        Err(error) => error.into_response(),
    }
}

/// Exit codes of 1001 M16.
pub const EXIT_USAGE: u8 = 64;
pub const EXIT_MISCONFIGURED: u8 = 78;

/// Where the worker writes its heartbeat, as `ops status --alive` reads it.
pub const HEARTBEAT: &str = "/tmp/esdm-worker.alive";
pub const BEAT_EVERY: Duration = Duration::from_secs(5);
/// The worker's beat in the read store, which `/health` of another process reads.
pub const HEARTBEATS: &str = "heartbeats";
pub const WORKER_BEAT_EVERY: Duration = Duration::from_secs(10);
/// A worker whose loop makes no turn for so long ends itself.
pub const STANDS_STILL: Duration = Duration::from_secs(30);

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

/// A store host must resolve at boot; one that does not is a setting to fix, whatever the name server says of it.
pub async fn resolves(host: &str, port: u16) -> Result<(), Failure> {
    let unknown = |why: String| Failure { misconfigured: true, ..Failure::fatal(format!("{host} does not resolve: {why}")) };
    match tokio::net::lookup_host((host, port)).await {
        Ok(mut found) => found.next().map(|_| ()).ok_or_else(|| unknown("no address".to_owned())),
        Err(error) => Err(unknown(error.to_string())),
    }
}

/// Why a process ends before it does its work, and the exit code that says so.
#[derive(Debug)]
pub struct Refused {
    pub exit: u8,
    pub message: String,
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// A text alone names a setting no later try gets past.
impl From<String> for Refused {
    fn from(message: String) -> Self {
        Self { exit: EXIT_MISCONFIGURED, message }
    }
}

/// Runs a boot step until it passes: a configuration error ends the boot, and so does the third failure that is no
/// outage; an outage is waited out with the M5 pace.
pub async fn until_up<T, F, Fut>(step: &str, mut probe: F) -> Result<T, Refused>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, Failure>>,
{
    let mut failures = 0;
    for attempt in 1.. {
        let failure = match probe().await {
            Ok(value) => return Ok(value),
            Err(failure) => failure,
        };
        let message = format!("{step}: {}", failure.message);
        if failure.misconfigured {
            return Err(message.into());
        }
        failures += usize::from(!failure.is_transient());
        if failures >= DETERMINISTIC_ATTEMPTS {
            return Err(Refused { exit: 1, message });
        }
        let wait = delay(attempt);
        tracing::warn!(step, error = %failure.message, failures, ?wait, "store not up yet, probing again");
        tokio::time::sleep(wait).await;
    }
    unreachable!("the probes never run out")
}

/// M16 `probe_stores` (D4): an authenticated call to every store, so a wrong token, password or
/// database name ends the boot with exit 78 instead of an app that answers and does nothing.
pub async fn probe_stores(app: &AppState, read_store_url: &str) -> Result<(), Refused> {
    app.store.probe().await?;
    let options = ClientOptions::parse(read_store_url).await.map_err(|e| format!("readStore: {e}"))?;
    until_up("readStore", || async {
        for host in &options.hosts {
            if let mongodb::options::ServerAddress::Tcp { host, port } = host {
                resolves(host, port.unwrap_or(27017)).await?;
            }
        }
        // Listing the app's collections needs its credentials, where a ping does not.
        app.db.list_collection_names().await.map(|_| ()).map_err(Failure::from)
    })
    .await
}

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

/// The heartbeat file, `$OPS_HEARTBEAT` or the default.
pub fn heartbeat_file() -> String {
    std::env::var("OPS_HEARTBEAT").unwrap_or_else(|_| HEARTBEAT.to_owned())
}

/// The signs of life of a worker, from the boot probe on: the time in the heartbeat file and in the read store. Both
/// end with this value, so `ops status --alive` fails at once when the worker does.
pub struct Beats {
    tasks: Vec<JoinHandle<()>>,
    file: String,
}

impl Beats {
    pub fn start(db: &Database, file: String) -> Self {
        let turns = Arc::new(AtomicU64::new(0));
        let seen = Arc::downgrade(&turns);
        std::thread::spawn(move || watch(|| seen.upgrade().map(|turns| turns.load(Ordering::SeqCst))));
        let turning = async move {
            loop {
                turns.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        };
        let path = file.clone();
        let filed = async move {
            let mut every = tokio::time::interval(BEAT_EVERY);
            loop {
                every.tick().await;
                if let Err(error) = std::fs::write(&path, chrono::Utc::now().to_rfc3339()) {
                    tracing::warn!(file = %path, %error, "heartbeat not written");
                }
            }
        };
        let beats = db.collection::<Document>(HEARTBEATS);
        let stored = async move {
            let mut every = tokio::time::interval(WORKER_BEAT_EVERY);
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                every.tick().await;
                // By the clock of the read store, which all processes share.
                if let Err(error) = beats.update_one(doc! { "_id": "worker" }, doc! { "$currentDate": { "at": true } }).upsert(true).answered().await {
                    tracing::warn!(%error, "heartbeat not stored");
                }
            }
        };
        Self { tasks: vec![tokio::spawn(turning), tokio::spawn(filed), tokio::spawn(stored)], file }
    }
}

impl Drop for Beats {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        clear_heartbeat(&self.file);
    }
}

/// Beside the loop, in a thread of its own. It counts its own turns, so a paused process is not ended for the pause.
fn watch(turns: impl Fn() -> Option<u64>) {
    let (mut last, mut still) = (None, 0);
    while let Some(now) = turns() {
        still = if last == Some(now) { still + 1 } else { 0 };
        last = Some(now);
        if still >= STANDS_STILL.as_secs() {
            tracing::error!(critical = true, "the worker stood still for {still} s and ends");
            std::process::exit(1);
        }
        std::thread::sleep(Duration::from_secs(1));
    }
}

/// Waits for the worker's tasks: each runs until the worker stops, and one that ends before that ends the process.
pub async fn work(mut tasks: Vec<JoinHandle<()>>, stopping: &Ended) -> Result<(), String> {
    if tasks.is_empty() {
        stopping.ended().await;
    }
    while !tasks.is_empty() {
        let (ended, index, _) = futures::future::select_all(&mut tasks).await;
        drop(tasks.swap_remove(index));
        let cause = match ended {
            Ok(()) if stopping.is_ended() => continue,
            Ok(()) => "it returned".to_owned(),
            Err(error) => Failure::from(error).message,
        };
        for task in tasks {
            task.abort();
        }
        return Err(format!("a feed task ended: {cause}"));
    }
    Ok(())
}

/// Serves until the process stops: then it takes no new connection, and the requests it has may finish.
pub async fn serve(router: axum::Router, address: &str, stopping: &Ended) -> Result<(), String> {
    let listener = tokio::net::TcpListener::bind(address).await.map_err(|e| format!("{address}: {e}"))?;
    tracing::info!(address, "listening");
    let stop = stopping.clone();
    let served = axum::serve(listener, router).with_graceful_shutdown(async move { stop.ended().await });
    served.await.map_err(|e| e.to_string())
}

/// Runs the parts of a process until one of them ends it or it is told to stop; what runs then may finish up to the deadline.
pub async fn run(db: &Database, stopping: &Ended, told: impl Future<Output = ()>, parts: impl Future<Output = Result<(), String>>) -> Result<(), String> {
    let mut parts = std::pin::pin!(parts);
    tokio::select! {
        ended = &mut parts => return ended,
        () = told => {}
    }
    tracing::info!("told to stop");
    stopping.end();
    // A moment more for the last save of the cursors.
    let finished = match tokio::time::timeout(STOP_DEADLINE, &mut parts).await {
        Ok(ended) => ended,
        Err(_) => {
            tracing::warn!("what still runs is given up");
            tokio::time::timeout(Duration::from_secs(1), parts).await.unwrap_or(Ok(()))
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(1), db.client().clone().shutdown().immediate(true)).await;
    finished
}

/// The signals that end a container or a run by hand.
pub async fn shutdown() {
    use tokio::signal::unix::{SignalKind, signal};
    match signal(SignalKind::terminate()) {
        Ok(mut terminated) => tokio::select! {
            _ = terminated.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        },
        Err(_) => drop(tokio::signal::ctrl_c().await),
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
