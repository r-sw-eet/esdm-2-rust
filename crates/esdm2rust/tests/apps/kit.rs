//! What every family test shares: the vectors, the stores and an app on them.

use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicU8, Ordering};
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::http::{HeaderMap, Request};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tower::ServiceExt;

use crate::kit_store::{event_store, settings};
use crate::{AppState, Settings};

pub struct Case {
    pub id: String,
    pub input: Value,
    pub expect: Value,
}

pub struct Suite {
    pub name: String,
    pub data: Value,
    pub cases: Vec<Case>,
}

pub fn env(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set: run the tests with scripts/test.sh"))
}

pub fn on_postgres() -> bool {
    env("APP_TARGET") == "rust-postgres"
}

/// Reads a vector file whose every field the runner knows; anything else would go unchecked.
pub fn load(name: &str, input: &[&str], expect: &[&str]) -> Suite {
    let file = format!("{}/vectors/{name}.json", env("FAMILY_DIR"));
    let mut read: Value = serde_json::from_str(&std::fs::read_to_string(&file).expect(&file)).expect(&file);
    assert_eq!(read["suite"], name);
    let known = |value: &Value, names: &[&str], at: &str| {
        for key in value.as_object().expect(at).keys() {
            assert!(names.contains(&key.as_str()), "{name}: the runner does not know {at}.{key}");
        }
    };
    known(&read, &["suite", "function", "description", "data", "cases"], "suite");
    let cases: Vec<Case> = read["cases"]
        .as_array()
        .expect("cases")
        .iter()
        .map(|c| {
            known(c, &["id", "input", "expect"], "case");
            known(&c["input"], input, "input");
            known(&c["expect"], &[&["value"], expect].concat(), "expect");
            Case { id: c["id"].as_str().expect("an id").to_owned(), input: c["input"].clone(), expect: c["expect"].clone() }
        })
        .collect();
    assert!(!cases.is_empty(), "{name} has no cases");
    Suite { name: name.to_owned(), data: read["data"].take(), cases }
}

/// Equality of JSON values: the order of the fields does not count, 1 and 1.0 are one number.
pub fn same(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x == y || x.as_f64() == y.as_f64(),
        (Value::Array(x), Value::Array(y)) => x.len() == y.len() && x.iter().zip(y).all(|(x, y)| same(x, y)),
        (Value::Object(x), Value::Object(y)) => x.len() == y.len() && x.iter().all(|(k, x)| y.get(k).is_some_and(|y| same(x, y))),
        _ => a == b,
    }
}

pub fn report(suite: &str, failures: &[String], asked: usize) {
    assert!(asked > 0, "{suite} asked nothing");
    assert!(failures.is_empty(), "{} of {asked} of {suite} failed:\n{}", failures.len(), failures[..failures.len().min(60)].join("\n"));
}

/// Asks every case and tells each failure; the answer has the form of `expect`.
pub fn check<'a>(name: &str, cases: impl IntoIterator<Item = &'a Case>, mut answer: impl FnMut(&Case) -> Value) {
    let mut failures = Vec::new();
    let mut asked = 0;
    for case in cases {
        asked += 1;
        let got = answer(case);
        let mut want = case.expect.clone();
        let tolerance = want.as_object_mut().and_then(|w| w.remove("tolerance")).and_then(|t| t.as_f64());
        let near = tolerance.is_some_and(|t| (got["value"].as_f64().unwrap_or(f64::NAN) - want["value"].as_f64().unwrap_or(f64::NAN)).abs() <= t);
        if !near && !same(&got, &want) {
            failures.push(format!("{name}/{}: got {got}, want {want}", case.id));
        }
    }
    report(name, &failures, asked);
}

pub fn text<'a>(value: &'a Value, field: &str) -> &'a str {
    value[field].as_str().unwrap_or_else(|| panic!("no text {field} in {value}"))
}

pub fn value(value: impl Into<Value>) -> Value {
    json!({ "value": value.into() })
}

/// An EventSourcingDB of one test, whose first event has the id 0.
pub struct Container(String);

impl Container {
    fn docker(args: &[&str]) -> String {
        let out = Command::new("docker").args(args).output().expect("docker");
        assert!(out.status.success(), "docker {}: {}", args[0], String::from_utf8_lossy(&out.stderr));
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    pub async fn eventsourcingdb() -> (Self, String) {
        Self::event_store(&["--rm"], &env("ESDM_IT_ESDB_TOKEN"), &["--data-directory-temporary"]).await
    }

    /// The token of a store that keeps its events over a restart, which has to be a long one.
    pub const LASTING_TOKEN: &str = "a-token-of-at-least-32-characters";

    /// An EventSourcingDB that keeps its events over a restart, with more options of `docker run`.
    pub async fn lasting(options: &[&str]) -> (Self, String) {
        Self::event_store(options, Self::LASTING_TOKEN, &["--data-directory", "/tmp"]).await
    }

    async fn event_store(options: &[&str], token: &str, data: &[&str]) -> (Self, String) {
        let name = format!("{}-esdb-{}", std::env::var("ESDM_IT_PREFIX").unwrap_or_else(|_| "esdm-rust-it".to_owned()), uuid::Uuid::new_v4().simple());
        let token = format!("--api-token={token}");
        let first = ["run", "-d", "--name", &name, "-p", "127.0.0.1::3000"];
        let last = ["thenativeweb/eventsourcingdb:1.3.0", "run", &token, "--http-enabled", "--https-enabled=false"];
        Self::docker(&[&first, options, &last, data].concat());
        let container = Self(name);
        let url = container.store_url().await;
        (container, url)
    }

    /// The URL of the running store, once it answers.
    async fn store_url(&self) -> String {
        let port = Self::docker(&["port", &self.0, "3000/tcp"]);
        let address = port.lines().next().expect("a port").to_owned();
        eventually("EventSourcingDB answers", || async { answers_ping(&address).await }).await;
        format!("http://{address}")
    }

    pub async fn restarted(&self) -> String {
        Self::docker(&["restart", &self.0]);
        self.store_url().await
    }
}

impl Container {
    /// A PostgreSQL that lets every login in without a password.
    pub async fn open_postgres() -> (Self, String) {
        let name = format!("{}-pg-{}", std::env::var("ESDM_IT_PREFIX").unwrap_or_else(|_| "esdm-rust-it".to_owned()), uuid::Uuid::new_v4().simple());
        let image = "postgres:16-alpine";
        Self::docker(&["run", "-d", "--rm", "--name", &name, "-p", "127.0.0.1::5432", "--tmpfs", "/var/lib/postgresql/data", "-e", "POSTGRES_HOST_AUTH_METHOD=trust", "-e", "POSTGRES_USER=app", image]);
        let container = Self(name);
        let port = Self::docker(&["port", &container.0, "5432/tcp"]);
        (container, port.lines().next().expect("a port").to_owned())
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        let _ = Command::new("docker").args(["rm", "-f", "-v", &self.0]).output();
    }
}

async fn answers_ping(address: &str) -> bool {
    let Ok(mut stream) = tokio::net::TcpStream::connect(address).await else { return false };
    let ask = format!("GET /api/v2/system/ping HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
    let mut answer = String::new();
    stream.write_all(ask.as_bytes()).await.is_ok() && stream.read_to_string(&mut answer).await.is_ok() && answer.starts_with("HTTP/1.1 200")
}

/// Waits until the condition holds, at most 30 s.
pub async fn eventually<F: Future<Output = bool>>(what: &str, mut holds: impl FnMut() -> F) {
    let end = Instant::now() + Duration::from_secs(30);
    while !holds().await {
        assert!(Instant::now() < end, "not within 30 s: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Settings on stores no other test uses.
pub async fn fresh() -> (Settings, Option<Container>) {
    let name = format!("t{}", uuid::Uuid::new_v4().simple());
    let (url, token, container) = event_store(&name).await;
    (settings(url, token, env("ESDM_IT_MONGO_URL"), name), container)
}

/// A connection in the plain or over TLS.
pub trait Duplex: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Duplex for T {}
pub type Line = Box<dyn Duplex>;

/// The server's side of TLS, with the certificate the apps trust or the one of `other-`.
pub async fn secured(client: tokio::net::TcpStream, from: &str) -> Option<Line> {
    use tokio_rustls::rustls::pki_types::pem::PemObject;
    use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
    use tokio_rustls::rustls::{ServerConfig, crypto::aws_lc_rs};
    let file = |name: &str| format!("{}/{from}{name}", env("TLS_DIR"));
    let certificate = CertificateDer::from_pem_file(file("cert.pem")).expect("a certificate");
    let key = PrivateKeyDer::from_pem_file(file("key.pem")).expect("a key");
    let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider())).with_safe_default_protocol_versions().expect("versions");
    let config = config.with_no_client_auth().with_single_cert(vec![certificate], key).expect("a server");
    let line = tokio_rustls::TlsAcceptor::from(Arc::new(config)).accept(client).await.ok()?;
    Some(Box::new(line))
}

/// A TCP proxy in front of a store: it counts what the app sends, and can cut or hold the line.
#[derive(Clone)]
pub struct Proxy {
    pub address: String,
    sent: Arc<AtomicU64>,
    mode: Arc<AtomicU8>,
    rule: Arc<std::sync::Mutex<Option<Rule>>>,
    target: Arc<std::sync::Mutex<String>>,
    /// The number of the next connection; those below `frozen` pass no byte, those below `gone` end.
    next: Arc<AtomicU64>,
    frozen: Arc<AtomicU64>,
    gone: Arc<AtomicU64>,
    /// How many milliseconds later the app gets what the store sends.
    late: Arc<AtomicU64>,
    opened: Arc<tokio::sync::Notify>,
    /// The connections come over TLS, after the request for it that PostgreSQL clients send first.
    tls: bool,
}

/// What becomes of the bytes one side sent; `true` is the app's side.
type Rule = Box<dyn FnMut(bool, &[u8]) -> Act + Send>;

pub enum Act {
    Pass,
    /// So many of the bytes pass, then this connection ends.
    Break(usize),
    /// Other bytes pass in their place.
    Instead(Vec<u8>),
    /// These bytes pass so much later.
    Wait(Duration),
    /// From these bytes on nothing passes on this connection, until `open`.
    Stall,
    /// From these bytes on nothing passes on any connection, until `open`.
    Hold,
}

const OPEN: u8 = 0;
const CUT: u8 = 1;
const HELD: u8 = 2;

impl Proxy {
    /// A proxy for the host and port of `url`, and the URL of the store behind it.
    pub async fn before(url: &str) -> (Self, String) {
        Self::made(url, false).await
    }

    pub async fn with_tls(url: &str) -> (Self, String) {
        Self::made(url, true).await
    }

    async fn made(url: &str, tls: bool) -> (Self, String) {
        let rest = url.split_once("://").expect("a URL").1;
        let host = rest.rsplit_once('@').map_or(rest, |(_, host)| host).split('/').next().expect("a host").to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let address = listener.local_addr().expect("an address").to_string();
        let proxy = Self { address: address.clone(), sent: Arc::default(), mode: Arc::default(), rule: Arc::default(), target: Arc::new(std::sync::Mutex::new(host.clone())), next: Arc::default(), frozen: Arc::default(), gone: Arc::default(), late: Arc::default(), opened: Arc::default(), tls };
        let serving = proxy.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let (proxy, target) = (serving.clone(), serving.target.lock().expect("the target").clone());
                let number = proxy.next.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    if proxy.mode.load(Ordering::SeqCst) == CUT {
                        return;
                    }
                    let Ok(server) = tokio::net::TcpStream::connect(target).await else { return };
                    let Some(client) = proxy.line(client).await else { return };
                    let (from_client, to_client) = tokio::io::split(client);
                    let (from_server, to_server) = tokio::io::split(server);
                    tokio::select! {
                        () = proxy.clone().pass(from_client, to_server, true, number) => {}
                        () = proxy.clone().pass(from_server, to_client, false, number) => {}
                        () = proxy.ended(number) => {}
                    }
                });
            }
        });
        (proxy, url.replacen(&host, &address, 1))
    }

    async fn line(&self, mut client: tokio::net::TcpStream) -> Option<Line> {
        if self.tls {
            client.read_exact(&mut [0; 8]).await.ok()?;
            client.write_all(b"S").await.ok()?;
            return secured(client, "").await;
        }
        Some(Box::new(client))
    }

    async fn pass(self, mut from: impl AsyncRead + Unpin, mut to: impl AsyncWrite + Unpin, counted: bool, number: u64) {
        let mut buffer = vec![0; 65_536];
        loop {
            let read = tokio::select! {
                read = from.read(&mut buffer) => read,
                () = self.until(CUT) => return,
            };
            let Ok(size @ 1..) = read else { return };
            if counted {
                self.sent.fetch_add(size as u64, Ordering::SeqCst);
            }
            let act = self.rule.lock().expect("the rule").as_mut().map_or(Act::Pass, |rule| rule(counted, &buffer[..size]));
            let mut other = None;
            match act {
                Act::Pass => {}
                Act::Instead(bytes) => other = Some(bytes),
                Act::Break(whole) => {
                    let _ = to.write_all(&buffer[..whole]).await;
                    let _ = to.flush().await;
                    return;
                }
                Act::Wait(time) => tokio::time::sleep(time).await,
                Act::Hold => self.hold(),
                Act::Stall => {
                    self.opened.notified().await;
                }
            }
            if number < self.frozen.load(Ordering::SeqCst) {
                std::future::pending::<()>().await;
            }
            if !counted {
                tokio::time::sleep(Duration::from_millis(self.late.load(Ordering::SeqCst))).await;
            }
            while self.mode.load(Ordering::SeqCst) == HELD {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            if self.mode.load(Ordering::SeqCst) == CUT || to.write_all(other.as_deref().unwrap_or(&buffer[..size])).await.is_err() || to.flush().await.is_err() {
                return;
            }
        }
    }

    async fn ended(&self, number: u64) {
        while number >= self.gone.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Every connection of now stays open and passes no byte any more, while new ones work.
    pub fn freeze(&self) {
        self.frozen.store(self.next.load(Ordering::SeqCst), Ordering::SeqCst);
    }

    /// The silent connections end.
    pub fn drop_frozen(&self) {
        self.gone.store(self.frozen.load(Ordering::SeqCst), Ordering::SeqCst);
    }

    pub fn delay(&self, millis: u64) {
        self.late.store(millis, Ordering::SeqCst);
    }

    /// New connections go to the store at this URL.
    pub fn leads_to(&self, url: &str) {
        *self.target.lock().expect("the target") = url.split_once("://").expect("a URL").1.to_owned();
    }

    pub fn connections(&self) -> u64 {
        self.next.load(Ordering::SeqCst)
    }

    async fn until(&self, mode: u8) {
        while self.mode.load(Ordering::SeqCst) != mode {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    pub fn rule(&self, rule: impl FnMut(bool, &[u8]) -> Act + Send + 'static) {
        *self.rule.lock().expect("the rule") = Some(Box::new(rule));
    }

    pub fn no_rule(&self) {
        *self.rule.lock().expect("the rule") = None;
    }

    pub fn cut(&self) {
        self.mode.store(CUT, Ordering::SeqCst);
    }

    pub fn hold(&self) {
        self.mode.store(HELD, Ordering::SeqCst);
    }

    pub fn open(&self) {
        self.mode.store(OPEN, Ordering::SeqCst);
        self.opened.notify_waiters();
    }

    /// The bytes the app sent so far.
    pub fn sent(&self) -> u64 {
        self.sent.load(Ordering::SeqCst)
    }
}

pub struct Answer {
    pub status: u16,
    pub headers: HeaderMap,
    pub text: String,
}

impl Answer {
    pub fn json(&self) -> Value {
        serde_json::from_str(&self.text).unwrap_or_else(|e| panic!("{e}: {}", self.text))
    }

    pub fn code(&self) -> String {
        self.json()["details"]["errorCode"].as_str().unwrap_or_default().to_owned()
    }

    /// The status and the error code, to compare in one line.
    pub fn refusal(&self) -> (u16, String) {
        (self.status, self.code())
    }

    pub fn header(&self, name: &str) -> &str {
        self.headers.get(name).and_then(|v| v.to_str().ok()).unwrap_or_default()
    }
}

/// The app in this process, on stores of its own.
pub struct App {
    pub state: AppState,
    pub settings: Settings,
    container: Option<Container>,
}

impl App {
    /// The app ready for commands: its indexes and the start positions of its subscriptions are there.
    pub async fn ready() -> Self {
        let app = Self::starting().await;
        app.place().await;
        app
    }

    pub async fn starting() -> Self {
        let (settings, container) = fresh().await;
        Self::on(settings, container).await
    }

    pub async fn on(settings: Settings, container: Option<Container>) -> Self {
        let state = crate::stores(&settings).await.expect("the stores");
        crate::app::probe_stores(&state, &settings.mongo_url).await.expect("the stores answer");
        crate::indexes(&state).await.expect("the indexes");
        Self { state, settings, container }
    }

    /// What the worker does before it reads its feeds.
    pub async fn place(&self) {
        crate::prepare(&self.state).await.expect("a prepared read store");
    }

    pub async fn send(&self, request: Request<Body>) -> Answer {
        answer(crate::router(self.state.clone()), request).await
    }

    pub async fn post(&self, path: &str, body: &Value) -> Answer {
        self.post_text(path, &body.to_string(), &[]).await
    }

    pub async fn post_text(&self, path: &str, body: &str, headers: &[(&str, &str)]) -> Answer {
        let mut request = Request::post(path).header("content-type", "application/json");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        self.send(request.body(Body::from(body.to_owned())).expect("a request")).await
    }

    /// The app with another client of its read store.
    pub async fn watched(mut self) -> (Self, Watched) {
        let store = Watched::on(&self.settings).await;
        self.state.db = store.db.clone();
        (self, store)
    }

    pub async fn get(&self, path: &str) -> Answer {
        self.send(Request::get(path).body(Body::empty()).expect("a request")).await
    }

    /// A path of the domain console, which a deployed app does not serve.
    pub async fn console(&self, path: &str) -> Answer {
        answer(crate::served(crate::dev::router(), self.state.clone()), Request::get(path).body(Body::empty()).expect("a request")).await
    }

    /// Every stored event, oldest first.
    pub async fn events(&self) -> Vec<Stored> {
        let mut events: Vec<Stored> = self.state.store.recent(100_000).await.expect("the events").iter().map(|(event, _)| Stored::of(event)).collect();
        events.reverse();
        events
    }
}

pub async fn answer(router: axum::Router, request: Request<Body>) -> Answer {
    let response = router.oneshot(request).await.expect("an answer");
    let (head, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX).await.expect("a body");
    Answer { status: head.status.as_u16(), headers: head.headers, text: String::from_utf8(bytes.to_vec()).expect("text") }
}

#[derive(Debug)]
pub struct Stored {
    pub id: String,
    pub subject: String,
    pub ty: String,
    pub data: Value,
    pub correlation: Value,
    pub causation: Value,
}

impl Stored {
    pub fn position(&self) -> i64 {
        self.id.parse().expect("a position")
    }

    fn of(event: &crate::store::Event) -> Self {
        let meta = &event.data()["nimbusMeta"];
        Self {
            id: event.id().to_owned(),
            subject: event.subject().to_owned(),
            ty: event.ty().to_owned(),
            data: event.data()["payload"].clone(),
            correlation: meta["correlationid"].clone(),
            causation: meta["causationid"].clone(),
        }
    }
}

/// What the app logged since `recorded` was called.
#[derive(Clone, Default)]
pub struct Log(Arc<std::sync::Mutex<Vec<u8>>>);

impl Log {
    pub fn lines(&self) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().expect("the log")).lines().map(str::to_owned).collect()
    }
}

impl std::io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("the log").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Each test is a process of its own, so one global subscriber records all of it.
pub fn recorded() -> Log {
    let log = Log::default();
    let writer = log.clone();
    tracing_subscriber::fmt().with_ansi(false).with_writer(move || writer.clone()).init();
    log
}

/// The read store as a client of its own: what it sends is recorded, and the server can be told to fail it alone.
pub struct Watched {
    pub db: mongodb::Database,
    name: String,
    sent: Arc<std::sync::Mutex<Vec<(String, mongodb::bson::Document)>>>,
    answers: Arc<std::sync::Mutex<Vec<mongodb::bson::Document>>>,
}

impl Watched {
    pub async fn on(settings: &Settings) -> Self {
        Self::at(&settings.mongo_url, &settings.mongo_db, |_, _| {}).await
    }

    /// A client for `url` that tells each command before it is sent.
    pub async fn at(url: &str, db: &str, tell: impl Fn(&str, &mongodb::bson::Document) + Send + Sync + 'static) -> Self {
        let name = format!("w{}", uuid::Uuid::new_v4().simple());
        let sent = Arc::<std::sync::Mutex<Vec<_>>>::default();
        let recorded = sent.clone();
        let answers = Arc::<std::sync::Mutex<Vec<_>>>::default();
        let answered = answers.clone();
        let mut options = mongodb::options::ClientOptions::parse(url).await.expect("options");
        options.app_name = Some(name.clone());
        options.command_event_handler = Some(mongodb::event::EventHandler::callback(move |event| match event {
            mongodb::event::command::CommandEvent::Started(started) => {
                tell(&started.command_name, &started.command);
                recorded.lock().expect("the commands").push((started.command_name, started.command));
            }
            mongodb::event::command::CommandEvent::Succeeded(done) => answered.lock().expect("the answers").push(done.reply),
            _ => {}
        }));
        let client = mongodb::Client::with_options(crate::app::bounded(options)).expect("a client");
        Self { db: client.database(db), name, sent, answers }
    }

    /// The commands of this name sent since the last call.
    pub fn taken(&self, command: &str) -> Vec<mongodb::bson::Document> {
        std::mem::take(&mut *self.sent.lock().expect("the commands")).into_iter().filter(|(name, _)| name == command).map(|(_, c)| c).collect()
    }

    /// Every command sent since the last call.
    pub fn all(&self) -> Vec<mongodb::bson::Document> {
        std::mem::take(&mut *self.sent.lock().expect("the commands")).into_iter().map(|(_, c)| c).collect()
    }

    /// The rows of this collection the store returned since the last call; the two halves of a page count as rows.
    pub fn rows(&self, collection: &str) -> Vec<mongodb::bson::Document> {
        let namespace = format!("{}.{collection}", self.db.name());
        let cursors = std::mem::take(&mut *self.answers.lock().expect("the answers")).into_iter().filter_map(|answer| answer.get_document("cursor").ok().cloned());
        let batch = |cursor: &mongodb::bson::Document| cursor.get_array("firstBatch").or_else(|_| cursor.get_array("nextBatch")).cloned().unwrap_or_default();
        let rows = cursors.filter(|cursor| cursor.get_str("ns") == Ok(&namespace)).flat_map(|cursor| batch(&cursor));
        rows.filter_map(|row| row.as_document().cloned())
            .filter_map(|row| match row.get("items").or_else(|| row.get("ranked")) {
                Some(of_the_page) => of_the_page.as_document().cloned(),
                None => (!row.contains_key("total")).then_some(row),
            })
            .collect()
    }

    /// The next `times` of these commands lose their connection before they are answered.
    pub async fn lose(&self, commands: &[&str], times: i32) {
        self.fail(mongodb::bson::doc! { "failCommands": commands, "closeConnection": true, "appName": &self.name }, times).await;
    }

    /// The next `times` of these commands run `millis` later than they were sent.
    pub async fn delay(&self, commands: &[&str], times: i32, millis: i32) {
        self.fail(mongodb::bson::doc! { "failCommands": commands, "blockConnection": true, "blockTimeMS": millis, "appName": &self.name }, times).await;
    }

    /// The next `times` of these commands are refused with this error code.
    pub async fn refuse(&self, commands: &[&str], times: i32, code: i32) {
        self.fail(mongodb::bson::doc! { "failCommands": commands, "errorCode": code, "appName": &self.name }, times).await;
    }

    /// These commands lose their connection once `passed` of them were answered, until `heal`.
    pub async fn lose_after(&self, passed: i32, commands: &[&str]) {
        self.point(mongodb::bson::doc! { "skip": passed }, mongodb::bson::doc! { "failCommands": commands, "closeConnection": true, "appName": &self.name }).await;
    }

    pub async fn heal(&self) {
        self.point("off", mongodb::bson::doc! {}).await;
    }

    async fn fail(&self, data: mongodb::bson::Document, times: i32) {
        self.point(mongodb::bson::doc! { "times": times }, data).await;
    }

    async fn point(&self, mode: impl Into<mongodb::bson::Bson>, data: mongodb::bson::Document) {
        one_fail_point();
        let point = mongodb::bson::doc! { "configureFailPoint": "failCommand", "mode": mode.into(), "data": data };
        self.db.client().database("admin").run_command(point).await.expect("a fail point");
    }
}

/// The error the driver makes of a server error with this code and these labels.
pub async fn server_error(settings: &Settings, code: i32, labels: &[String]) -> mongodb::error::Error {
    let (asking, telling) = (Watched::on(settings).await, Watched::on(settings).await);
    let mut data = mongodb::bson::doc! { "failCommands": ["find"], "errorCode": code, "appName": &asking.name };
    if !labels.is_empty() {
        data.insert("errorLabels", labels);
    }
    telling.fail(data, 2).await;
    let error = asking.db.collection::<mongodb::bson::Document>("rows").find_one(mongodb::bson::doc! {}).await.expect_err("a server error");
    telling.db.client().database("admin").run_command(mongodb::bson::doc! { "configureFailPoint": "failCommand", "mode": "off" }).await.expect("no fail point");
    error
}

/// The server has one fail point for all its clients, so one test at a time uses it.
fn one_fail_point() {
    static HELD: std::sync::OnceLock<std::fs::File> = std::sync::OnceLock::new();
    HELD.get_or_init(|| {
        let file = std::fs::File::create(std::env::temp_dir().join("esdm-it-fail-point.lock")).expect("a lock file");
        file.lock().expect("the fail point");
        file
    });
}

/// The app on this event store and a client of the read store that has one connection.
pub async fn one_connection(store: crate::store::Store, settings: &Settings) -> AppState {
    let mut options = crate::app::bounded(mongodb::options::ClientOptions::parse(&settings.mongo_url).await.expect("options"));
    options.max_pool_size = Some(1);
    let db = mongodb::Client::with_options(options).expect("a client").database(&settings.mongo_db);
    AppState { store, subscriptions: crate::registry(&db), db, gate: crate::app::Gate::default() }
}

/// The read model as it is stored, under its name in the store.
pub fn read_model(collection: &str) -> &'static crate::rows::ReadModel {
    crate::READ_MODELS.iter().find(|m| m.collection == collection).expect("a read model")
}

/// Puts these rows into a read model, with the fields the app derives from them, instead of those that are there.
pub async fn fill(db: &mongodb::Database, collection: &str, rows: &[Value]) {
    let model = read_model(collection);
    model.rows(db).delete_many(mongodb::bson::doc! {}).await.expect("no rows");
    let stored = rows.iter().enumerate().map(|(i, row)| {
        let mut row = crate::projection::document(row.clone());
        if let Some(derived) = &model.derived {
            row.extend((derived.of)(&row));
        }
        row.insert("_id", row.get(model.columns[0]).cloned());
        row.insert("_position", i as i64 + 1);
        row
    });
    let stored: Vec<_> = stored.collect();
    if !stored.is_empty() {
        model.rows(db).insert_many(stored).await.expect("rows");
    }
    if let Some(settle) = model.derived.as_ref().and_then(|d| d.settle) {
        settle(db.clone()).await.expect("a vocabulary");
    }
}

/// The answer of a query in the form of the vectors: the ids of the page, the total, the facets and the hits, or the refusal.
pub async fn asked(app: &App, query: &str, request: &str) -> Value {
    let answer = app.get(&format!("/listing/{query}?{request}")).await;
    let mut body = answer.json();
    if answer.status != 200 {
        let details = &body["details"];
        return json!({ "error": body["error"], "errorCode": details["errorCode"], "query": details["query"], "parameter": details["parameter"] });
    }
    let items = body.as_object_mut().and_then(|b| b.remove("items")).expect("items");
    body["ids"] = items.as_array().expect("items").iter().map(|row| row["id"].clone()).collect();
    value(body)
}

/// The parts of a request that are not empty, as its query text.
pub fn joined(parts: &[&str]) -> String {
    parts.iter().filter(|p| !p.is_empty()).copied().collect::<Vec<_>>().join("&")
}

/// A value of a request, read back from its query text.
pub fn parameter(request: &str, name: &str) -> Option<String> {
    url::form_urlencoded::parse(request.as_bytes()).find(|(key, _)| key == name).map(|(_, value)| value.into_owned())
}

/// The part of a full order that a page shows.
pub fn page_of(ids: &Value, page: &str, size: usize) -> Vec<Value> {
    let number = |name: &str, default: usize| parameter(page, name).map_or(default, |n| n.parse().expect("a number"));
    let (page, size) = (number("page", 1), number("pageSize", size));
    ids.as_array().expect("ids").iter().skip((page - 1) * size).take(size).cloned().collect()
}

/// The sort order and the page of every request, for each case: those of the sample, or all of them.
pub fn places(suite: &Suite, sample: bool, count: impl Fn(&Case) -> (usize, usize)) -> Vec<(usize, usize, usize)> {
    let of = |id: &Value| suite.cases.iter().position(|c| *id == c.id.as_str()).expect("a case");
    let index = |v: &Value| usize::try_from(v.as_u64().expect("an index")).expect("an index");
    if sample {
        return suite.data["sample"].as_array().expect("a sample").iter().map(|s| (of(&s["case"]), index(&s["order"]), index(&s["page"]))).collect();
    }
    let every = suite.cases.iter().enumerate().map(|(i, c)| (i, count(c)));
    every.flat_map(|(i, (orders, pages))| (0..orders).flat_map(move |o| (0..pages).map(move |p| (i, o, p)))).collect()
}

/// Runs a step of another writer to its end while this thread waits, from inside code that is not async.
pub fn aside<F: Future<Output = ()> + Send + 'static>(settings: &Settings, step: impl FnOnce(mongodb::Database) -> F + Send + 'static) {
    let (url, name) = (settings.mongo_url.clone(), settings.mongo_db.clone());
    let run = async move { step(mongodb::Client::with_uri_str(url).await.expect("a client").database(&name)).await };
    let runtime = || tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime");
    std::thread::spawn(move || runtime().block_on(run)).join().expect("the other writer");
}

/// An event of no model, to put into the log as it is.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Fact {
    ty: String,
    payload: Value,
}

impl crate::store::DomainEvent for Fact {
    fn to_wire(&self) -> (String, Value) {
        (self.ty.clone(), self.payload.clone())
    }

    fn from_wire(ty: &str, payload: &Value) -> Option<Self> {
        Some(fact(ty, payload.clone()))
    }
}

pub fn fact(ty: &str, payload: Value) -> Fact {
    Fact { ty: ty.to_owned(), payload }
}

/// An event as an older model stored it, whatever its schema says today.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct Older(pub Fact);

impl crate::store::DomainEvent for Older {
    fn to_wire(&self) -> (String, Value) {
        self.0.to_wire()
    }

    fn from_wire(ty: &str, payload: &Value) -> Option<Self> {
        Fact::from_wire(ty, payload).map(Self)
    }

    fn written(&self) -> Result<(String, Value), crate::error::ApiError> {
        Ok(self.to_wire())
    }
}

/// Stores one event under the preconditions.
pub async fn store_fact(store: &crate::store::Store, subject: &str, fact: Fact, preconditions: Vec<crate::store::Precondition>) -> Result<(), crate::store::AppendError> {
    store.append(subject, &[fact], preconditions, "corr", None).await
}

/// What a call came to: `ok`, `transient`, `misconfigured` or `counted`, and how long it took.
pub async fn judged<T>(call: impl Future<Output = Result<T, crate::failure::Failure>>) -> (&'static str, Duration) {
    let from = Instant::now();
    let kind = match call.await {
        Ok(_) => "ok",
        Err(failure) if failure.misconfigured => "misconfigured",
        Err(failure) if failure.is_transient() => "transient",
        Err(_) => "counted",
    };
    (kind, from.elapsed())
}

/// The app as a process of its own.
pub struct Ended {
    pub code: i32,
    pub out: String,
    pub err: String,
}

impl Ended {
    pub fn json(&self) -> Value {
        serde_json::from_str(&self.out).unwrap_or_else(|e| panic!("{e}: {} / {}", self.out, self.err))
    }
}

pub fn process(settings: &Settings, args: &[&str], env_: &[(&str, &str)]) -> tokio::process::Command {
    let mut command = tokio::process::Command::new(env("APP_BIN"));
    let outside = std::env::vars().filter(|(name, _)| name.ends_with("_BASE_URL"));
    command.args(args).env_clear().envs(outside).envs(crate::kit_store::env_of(settings)).envs(env_.iter().copied()).kill_on_drop(true);
    command.stdin(std::process::Stdio::null()).stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped());
    command
}

/// One request to a process of the app on a connection of its own; nothing when it got no whole answer.
pub async fn asks(port: u16, method: &str, path: &str, body: &str) -> Option<(u16, String)> {
    let mut line = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.ok()?;
    let head = format!("{method} {path} HTTP/1.1\r\nhost: app\r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}", body.len());
    line.write_all(head.as_bytes()).await.ok()?;
    let mut told = Vec::new();
    line.read_to_end(&mut told).await.ok()?;
    let told = String::from_utf8_lossy(&told).into_owned();
    let (head, body) = told.split_once("\r\n\r\n")?;
    Some((head.split(' ').nth(1)?.parse().ok()?, body.to_owned()))
}

pub fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0").and_then(|l| l.local_addr()).expect("a port").port()
}

/// Tells a process of the app to stop, as Docker does.
pub fn terminate(child: &tokio::process::Child) {
    let pid = child.id().expect("a running process").to_string();
    assert!(Command::new("kill").args(["-TERM", &pid]).status().expect("kill").success());
}

/// Runs the app to its end, at most 60 s.
pub async fn ran(settings: &Settings, args: &[&str], env_: &[(&str, &str)]) -> Ended {
    let output = tokio::time::timeout(Duration::from_secs(60), process(settings, args, env_).output()).await.expect("an end within 60 s").expect("a run");
    let text = |bytes: Vec<u8>| String::from_utf8(bytes).expect("text");
    Ended { code: output.status.code().unwrap_or(-1), out: text(output.stdout), err: text(output.stderr) }
}

pub async fn ops(settings: &Settings, args: &[&str]) -> Ended {
    ran(settings, &[&["ops"], args].concat(), &[]).await
}
