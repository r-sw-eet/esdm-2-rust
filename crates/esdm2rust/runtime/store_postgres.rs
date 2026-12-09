//! The event store on PostgreSQL: one `eventstore` table, where `id` is the global order and
//! `playhead` the per-subject version that a unique constraint guards.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures::Stream;
use serde_json::{Map, Value, json};
use sqlx::postgres::{PgConnectOptions, PgConnection, PgListener, PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{Connection, Row};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use crate::error::ApiError;
use crate::failure::Failure;

const CREATE_TABLE: &str = "CREATE TABLE IF NOT EXISTS eventstore (
    id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    subject          TEXT        NOT NULL,
    playhead         BIGINT      NOT NULL,
    type             TEXT        NOT NULL,
    source           TEXT        NOT NULL,
    correlation_id   TEXT,
    payload          JSONB       NOT NULL,
    recorded_on      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    causation_id     TEXT,
    predecessor_hash TEXT,
    hash             TEXT,
    hash_version     INTEGER,
    CONSTRAINT eventstore_subject_playhead UNIQUE (subject, playhead)
)";
const OWN_COLUMNS: [&str; 8] = ["id", "subject", "playhead", "type", "source", "correlation_id", "payload", "recorded_on"];
/// Columns that tables of earlier releases lack.
const ADDED_COLUMNS: [(&str, &str); 4] = [("causation_id", "TEXT"), ("predecessor_hash", "TEXT"), ("hash", "TEXT"), ("hash_version", "INTEGER")];

/// The log's own indexes: name, the definition from `USING` on as `pg_indexes` shows it, and the statement where one makes it.
const INDEXES: [(&str, &str, Option<&str>); 3] = [
    ("eventstore_subject_playhead", "USING btree (subject, playhead)", None),
    ("eventstore_type_idx", "USING btree (type, id)", Some("CREATE INDEX IF NOT EXISTS eventstore_type_idx ON eventstore (type, id)")),
    ("eventstore_payload", "USING gin (payload jsonb_path_ops)", Some("CREATE INDEX IF NOT EXISTS eventstore_payload ON eventstore USING gin (payload jsonb_path_ops)")),
];

/// The one formula of the chain, version 1: the trigger writes with it, `verify` reads with it.
macro_rules! hash_of {
    ($row:literal) => {
        concat!(
            "encode(sha256(convert_to(jsonb_build_array(", $row, ".predecessor_hash, ", $row, ".id, ", $row, ".subject, ", $row, ".type, ",
            $row, ".source, ", $row, ".correlation_id, ", $row, ".causation_id, ", $row, ".payload, to_char(", $row,
            ".recorded_on AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'))::text, 'UTF8')), 'hex')"
        )
    };
}

/// The triggers of a table fire in the order of their names: the one of an older release, made again when
/// that release boots, sorts before this one, so this one writes last.
const TRIGGER: &str = "eventstore_hash_chain_v1";
const OLDER_TRIGGER: &str = "eventstore_hash_chain";

/// Name, arguments with the result, body. Each release calls the functions of its own version, so a changed
/// body needs a new version in its name.
const FUNCTIONS: [(&str, &str, &str); 3] = [
    (
        TRIGGER,
        "() RETURNS trigger",
        concat!(
            "
BEGIN
    SELECT hash INTO NEW.predecessor_hash FROM eventstore WHERE id < NEW.id ORDER BY id DESC LIMIT 1;
    NEW.predecessor_hash := COALESCE(NEW.predecessor_hash, repeat('0', 64));
    NEW.recorded_on := COALESCE(NEW.recorded_on, clock_timestamp());
    NEW.hash_version := 1;
    NEW.hash := ",
            hash_of!("NEW"),
            ";
    RETURN NEW;
END "
        ),
    ),
    (
        "eventstore_append_v1",
        "(item JSONB) RETURNS VOID",
        "
DECLARE
    p JSONB;
    head BIGINT;
BEGIN
    FOR p IN SELECT * FROM jsonb_array_elements(item -> 'preconditions') LOOP
        IF p ? 'playhead' THEN
            SELECT COALESCE(MAX(playhead), 0) INTO head FROM eventstore WHERE subject = p ->> 'subject';
            IF head <> (p ->> 'playhead')::BIGINT THEN
                RAISE EXCEPTION USING ERRCODE = 'ES409', MESSAGE = format('subject %s is at %s, not at %s', p ->> 'subject', head, p ->> 'playhead');
            END IF;
        ELSIF EXISTS (
            SELECT 1 FROM eventstore s, jsonb_array_elements(p -> 'clauses') c
            WHERE s.id > (p ->> 'after')::BIGINT AND s.type = c ->> 'type' AND s.payload @> (c -> 'data')
        ) THEN
            RAISE EXCEPTION USING ERRCODE = 'ES409', MESSAGE = format('a consistency boundary moved on after %s', p ->> 'after');
        END IF;
    END LOOP;
    SELECT COALESCE(MAX(playhead), 0) INTO head FROM eventstore WHERE subject = item ->> 'subject';
    INSERT INTO eventstore (subject, playhead, type, source, correlation_id, payload, causation_id)
        SELECT item ->> 'subject', head + e.n, e.event ->> 'type', item ->> 'source', item ->> 'correlation', e.event -> 'payload', item ->> 'causation'
        FROM jsonb_array_elements(item -> 'events') WITH ORDINALITY AS e(event, n)
        ORDER BY e.n;
    PERFORM pg_notify('eventstore', item ->> 'origin');
END ",
    ),
    (
        // Appends that queued while the last commit ran share one transaction and one WAL flush. Each has
        // a subtransaction of its own, so a refused one leaves the others in.
        "eventstore_append_batch_v1",
        "(items JSONB, lock_key BIGINT) RETURNS JSONB",
        "
DECLARE
    item JSONB;
    results JSONB := '[]'::jsonb;
BEGIN
    PERFORM pg_advisory_xact_lock(lock_key);
    FOR item IN SELECT * FROM jsonb_array_elements(items) LOOP
        BEGIN
            PERFORM eventstore_append_v1(item);
            results := results || jsonb_build_array(NULL::jsonb);
        EXCEPTION WHEN OTHERS THEN
            results := results || jsonb_build_array(jsonb_build_object('state', SQLSTATE, 'message', SQLERRM));
        END;
    END LOOP;
    RETURN results;
END ",
    ),
];

/// What the database holds of the schema, read without a lock on the table.
const CATALOG: &str = "
WITH store AS (SELECT to_regclass(quote_ident(current_schema()) || '.eventstore')::oid AS oid),
fields AS (SELECT a.attname, a.attnotnull FROM pg_attribute a, store WHERE a.attrelid = store.oid AND a.attnum > 0 AND NOT a.attisdropped)
SELECT jsonb_build_object(
    'present', (SELECT oid IS NOT NULL FROM store),
    'columns', (SELECT COALESCE(jsonb_object_agg(attname, attnotnull), '{}') FROM fields),
    'triggers', (SELECT COALESCE(jsonb_agg(t.tgname), '[]') FROM pg_trigger t, store WHERE t.tgrelid = store.oid AND NOT t.tgisinternal),
    'functions', (SELECT COALESCE(jsonb_object_agg(p.proname, p.prosrc), '{}') FROM pg_proc p
        WHERE p.pronamespace = current_schema()::regnamespace AND p.proname LIKE 'eventstore%'),
    'indexes', (SELECT COALESCE(jsonb_object_agg(indexname, jsonb_build_array(tablename, indexdef)), '{}') FROM pg_indexes
        WHERE schemaname = current_schema() AND indexname LIKE 'eventstore%')
)";

#[derive(Debug, serde::Deserialize)]
pub struct Catalog {
    present: bool,
    /// Each column and whether it is NOT NULL.
    columns: HashMap<String, bool>,
    triggers: Vec<String>,
    functions: HashMap<String, String>,
    /// Each index with its table and its definition.
    indexes: HashMap<String, (String, String)>,
}

impl Catalog {
    /// What no schema statement mends: a table or an index of the name that is not the event store's.
    fn problems(&self) -> Vec<String> {
        let mut problems = Vec::new();
        for (name, shape, made) in INDEXES {
            match self.indexes.get(name) {
                Some((table, definition)) if table != "eventstore" || !definition.ends_with(shape) => {
                    problems.push(format!("index {name} is not the event store's: {definition}"));
                }
                None if self.present && made.is_none() => problems.push(format!("index {name} is missing")),
                _ => {}
            }
        }
        if self.present {
            let lacking: Vec<&str> = OWN_COLUMNS.into_iter().filter(|name| !self.columns.contains_key(*name)).collect();
            if !lacking.is_empty() {
                problems.push(format!("table eventstore has no column {}", lacking.join(", ")));
            }
        }
        problems
    }

    /// The statements from here to this release, each harmless when another process was first.
    fn missing(&self) -> Vec<String> {
        let mut statements = Vec::new();
        if self.present {
            let mut changes: Vec<String> =
                ADDED_COLUMNS.into_iter().filter(|(name, _)| !self.columns.contains_key(*name)).map(|(name, ty)| format!("ADD COLUMN IF NOT EXISTS {name} {ty}")).collect();
            if self.columns.get("correlation_id") == Some(&true) {
                changes.push("ALTER COLUMN correlation_id DROP NOT NULL".to_owned());
            }
            if !changes.is_empty() {
                statements.push(format!("ALTER TABLE eventstore {}", changes.join(", ")));
            }
        } else {
            statements.push(CREATE_TABLE.to_owned());
        }
        statements.extend(INDEXES.iter().filter(|(name, ..)| !self.indexes.contains_key(*name)).filter_map(|(_, _, made)| made.map(str::to_owned)));
        for (name, head, body) in FUNCTIONS {
            if self.functions.get(name).map(String::as_str) != Some(body) {
                statements.push(format!("CREATE OR REPLACE FUNCTION {name}{head} AS $${body}$$ LANGUAGE plpgsql"));
            }
        }
        if !self.triggers.iter().any(|t| t == TRIGGER) {
            statements.push(format!("CREATE OR REPLACE TRIGGER {TRIGGER} BEFORE INSERT ON eventstore FOR EACH ROW EXECUTE FUNCTION {TRIGGER}()"));
        }
        if self.triggers.iter().any(|t| t == OLDER_TRIGGER) {
            statements.push(format!("DROP TRIGGER IF EXISTS {OLDER_TRIGGER} ON eventstore"));
        }
        statements
    }
}

/// One page of the chain: its rows, its last id and hash, the first bad row and the rows that count.
const VERIFY: &str = concat!(
    "
WITH page AS (SELECT id, subject, type, source, correlation_id, causation_id, payload, recorded_on, predecessor_hash, hash, hash_version FROM eventstore WHERE id > $1 AND id <= $2 ORDER BY id LIMIT $5),
chain AS (
    SELECT id, hash, $4 OR COALESCE(bool_or(hash_version = 1) OVER (ORDER BY id), false) AS sealed,
        hash_version IS DISTINCT FROM 1 OR hash IS DISTINCT FROM ",
    hash_of!("page"),
    "
        OR predecessor_hash IS DISTINCT FROM COALESCE(lag(hash, 1, $3) OVER (ORDER BY id), repeat('0', 64)) AS bad
    FROM page
)
SELECT count(*), COALESCE(max(id), 0), (array_agg(hash ORDER BY id DESC))[1], min(id) FILTER (WHERE sealed AND bad), count(*) FILTER (WHERE sealed) FROM chain"
);

/// Up to `APPEND_BATCH` appends in one transaction and one round trip, each with its own result.
const APPEND: &str = "SELECT eventstore_append_batch_v1($1, $2)";
/// Appends one group commit takes; PostgreSQL keeps 64 subtransactions per transaction in memory.
pub const APPEND_BATCH: usize = 32;
/// The SQLSTATE `eventstore_append_v1` raises when a precondition does not hold.
const PRECONDITION_FAILED: &str = "ES409";

/// Every append takes this lock, so ids commit in order: a feed reading `id > cursor` never skips
/// a row that commits late, and the hash chain stays one line.
pub const APPEND_LOCK: i64 = 4711;
/// Boots of several processes create the schema one at a time.
pub const SCHEMA_LOCK: i64 = 4712;
/// A schema statement that waits for a table holds up every statement behind it, so it gives up early.
pub const SCHEMA_LOCK_TIMEOUT: Duration = Duration::from_secs(2);
/// The server ends a transaction that is idle this long, so a process that stands still cannot keep the append lock.
pub const IDLE_TRANSACTION: Duration = Duration::from_secs(5);
/// Rows of one read of `verify`.
pub const VERIFY_PAGE: i64 = 5_000;
const COLUMNS: &str = "id, subject, playhead, type, correlation_id, payload, recorded_on, causation_id";
pub const FEED_PAGE: i64 = 100;
/// A page ends with the event that brings its payloads to this size, so a log of large events never fills the memory.
pub const FEED_PAGE_BYTES: i64 = 8_388_608;
/// An open feed has read its first page already.
pub const SETTLES: Duration = Duration::ZERO;
/// A feed polls this often when no notification arrives, e.g. after a lost listener connection.
pub const POLL: Duration = Duration::from_secs(2);
/// Connections of commands and queries; one of them is the append queue's own.
pub const PG_POOL: u32 = 10;
/// Connections of the feeds' own pool, so a busy feed never takes a request's connection.
pub const FEED_CONNECTIONS: u32 = 3;
/// A read that gets no answer in time is an outage, so nothing waits unseen for a gone store.
pub const READ_DEADLINE: Duration = Duration::from_secs(10);
/// An append, with its wait for the append lock, gets twice that.
pub const WRITE_DEADLINE: Duration = Duration::from_secs(20);
/// A connection that is not handed out in time fails below the read deadline, so a refused
/// credential surfaces as itself, never as a timed-out read.
pub const PG_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// A connection that was idle for longer is asked whether it still lives before it is used.
const TRUSTED_FOR: Duration = Duration::from_secs(1);
/// And one that was idle for so long is opened anew: a firewall may have dropped it without a word.
const IDLE_FOR: Duration = Duration::from_secs(600);

/// The connections of one kind to the server. A statement the app has given up may still run there: its connection keeps
/// its place until the server has ended it, so a blocked server never sees more connections than there are places.
#[derive(Clone)]
struct Lines {
    options: PgConnectOptions,
    places: Arc<Semaphore>,
    idle: Arc<Mutex<Vec<Line>>>,
    /// After this time the server ends a statement itself.
    statements: Duration,
    /// Connections that are older than the newest silent or read-only one are replaced, those of the other kinds too.
    age: Arc<AtomicU64>,
}

struct Line {
    connection: PgConnection,
    age: u64,
    used: Instant,
}

/// A connection in use, with its place.
struct Lent<'a> {
    lines: &'a Lines,
    line: Option<Line>,
    place: Option<OwnedSemaphorePermit>,
    whole: bool,
}

impl Lines {
    fn new(options: &PgConnectOptions, places: u32, statements: Duration, age: &Arc<AtomicU64>) -> Self {
        let options = options.clone().options([("statement_timeout", statements.as_millis().to_string())]);
        Self { options, places: Arc::new(Semaphore::new(places as usize)), idle: Arc::default(), statements, age: age.clone() }
    }

    fn idle(&self) -> std::sync::MutexGuard<'_, Vec<Line>> {
        self.idle.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Every connection that is open now is replaced before its next use.
    fn replace(&self) {
        self.age.fetch_add(1, Ordering::SeqCst);
    }

    /// A connection of its own place: one that is idle and lives, or a new one.
    async fn lend(&self) -> Result<Lent<'_>, sqlx::Error> {
        let place = self.places.clone().acquire_owned().await.map_err(|_| sqlx::Error::PoolClosed)?;
        loop {
            let Some(mut line) = self.idle().pop() else { break };
            if line.age != self.age.load(Ordering::SeqCst) || line.used.elapsed() > IDLE_FOR {
                continue;
            }
            if line.used.elapsed() > TRUSTED_FOR {
                match tokio::time::timeout(PG_CONNECT_TIMEOUT, line.connection.ping()).await {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => continue,
                    Err(_) => {
                        self.replace();
                        continue;
                    }
                }
            }
            return Ok(Lent { lines: self, line: Some(line), place: Some(place), whole: false });
        }
        let age = self.age.load(Ordering::SeqCst);
        let connection = tokio::time::timeout(PG_CONNECT_TIMEOUT, PgConnection::connect_with(&self.options)).await.unwrap_or_else(|_| Err(no_answer(PG_CONNECT_TIMEOUT)))?;
        Ok(Lent { lines: self, line: Some(Line { connection, age, used: Instant::now() }), place: Some(place), whole: false })
    }
}

impl Lent<'_> {
    /// One statement. An error the server told leaves the connection in order; after any other one nobody knows.
    async fn call<T>(&mut self, call: impl AsyncFnOnce(&mut PgConnection) -> Result<T, sqlx::Error>) -> Result<T, sqlx::Error> {
        let line = self.line.as_mut().expect("held until the drop");
        line.used = Instant::now();
        let answer = call(&mut line.connection).await;
        self.whole = match &answer {
            Ok(_) => true,
            Err(sqlx::Error::Database(error)) => error.code().as_deref() != Some(READ_ONLY),
            Err(_) => {
                // The connection is gone, and with it its statement.
                self.line = None;
                return answer;
            }
        };
        if !self.whole {
            self.lines.replace();
        }
        answer
    }
}

impl Drop for Lent<'_> {
    fn drop(&mut self) {
        let (Some(mut line), place) = (self.line.take(), self.place.take()) else { return };
        if self.whole {
            line.used = Instant::now();
            self.lines.idle().push(line);
            return;
        }
        // Given up while its statement ran: the place is free again once the server answered or has ended it itself.
        let over = (line.used + self.lines.statements + Duration::from_secs(1)).saturating_duration_since(Instant::now());
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                let _ = tokio::time::timeout(over, line.connection.ping()).await;
                drop((line, place));
            });
        }
    }
}

/// One statement on a connection of its own, both under `deadline`; no answer in time is an outage, and a call that
/// found no free place until then was never sent.
async fn within<T>(lines: &Lines, deadline: Duration, call: impl AsyncFnOnce(&mut PgConnection) -> Result<T, sqlx::Error>) -> Result<T, sqlx::Error> {
    let over = tokio::time::Instant::now() + deadline;
    let mut lent = tokio::time::timeout_at(over, lines.lend()).await.unwrap_or_else(|_| Err(no_answer(deadline)))?;
    tokio::time::timeout_at(over, lent.call(call)).await.unwrap_or_else(|_| {
        lines.replace();
        Err(no_answer(deadline))
    })
}

fn no_answer(deadline: Duration) -> sqlx::Error {
    sqlx::Error::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, format!("the event store gave no answer within {} s", deadline.as_secs())))
}

/// The ordered feed of every event after a cursor, as projections, policies and managers follow it.
pub type Feed = Pin<Box<dyn Stream<Item = Result<Event, Failure>> + Send>>;

/// One stored event, in the shape the EventSourcingDB target reads: `data` holds the payload and,
/// under `nimbusMeta`, the correlation id and the causation of a reaction's event.
#[derive(Debug, Clone)]
pub struct Event {
    position: i64,
    id: String,
    subject: String,
    ty: String,
    data: Value,
    time: DateTime<Utc>,
    playhead: i64,
    /// Empty in the rows of older releases, and where nobody asked for it.
    hash: String,
    bytes: usize,
}

impl Event {
    #[cfg(test)]
    #[allow(dead_code, reason = "only tests of a projection make an event of their own")]
    pub fn at(position: i64, ty: &str, subject: &str, payload: Value) -> Self {
        Self { position, id: position.to_string(), subject: subject.to_owned(), ty: ty.to_owned(), data: json!({ "payload": payload }), time: Utc::now(), playhead: 1, hash: String::new(), bytes: 0 }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn subject(&self) -> &str {
        &self.subject
    }

    pub fn ty(&self) -> &str {
        &self.ty
    }

    pub fn data(&self) -> &Value {
        &self.data
    }

    pub fn time(&self) -> &DateTime<Utc> {
        &self.time
    }

    pub fn hash(&self) -> &str {
        &self.hash
    }

    fn from_row(row: &PgRow) -> Result<Self, sqlx::Error> {
        let position: i64 = row.try_get("id")?;
        let Json(payload): Json<Value> = row.try_get("payload")?;
        let mut meta = json!({});
        if let Some(correlation) = row.try_get::<Option<String>, _>("correlation_id")? {
            meta["correlationid"] = json!(correlation);
        }
        if let Some(causation) = row.try_get::<Option<String>, _>("causation_id")? {
            meta["causationid"] = json!(causation);
        }
        Ok(Self {
            position,
            id: position.to_string(),
            subject: row.try_get("subject")?,
            ty: row.try_get("type")?,
            data: json!({ "payload": payload, "nimbusMeta": meta }),
            time: row.try_get("recorded_on")?,
            playhead: row.try_get("playhead")?,
            hash: String::new(),
            bytes: 0,
        })
    }
}

/// The bytes of an event's payload, as the store counted them.
pub fn payload_bytes(event: &Event) -> usize {
    event.bytes
}

/// The events of one subject, oldest first, plus the concurrency token: the subject's playhead.
pub struct Loaded<E> {
    pub events: Vec<E>,
    pub token: Option<String>,
    /// The reactions that caused events of the subject, see `caused_by`.
    pub causations: Vec<String>,
}

/// What an append requires of the store, checked inside its transaction under the append lock.
#[derive(Debug, Clone, PartialEq)]
pub enum Precondition {
    /// The subject has this many events.
    Playhead(String, i64),
    /// No event any of the clauses names was stored after the position (a consistency boundary).
    #[allow(dead_code, reason = "only consistency boundaries ask for it")]
    Unchanged { clauses: Vec<Clause>, after: i64 },
}

impl Precondition {
    fn json(&self) -> Value {
        match self {
            Self::Playhead(subject, playhead) => json!({ "subject": subject, "playhead": playhead }),
            Self::Unchanged { clauses, after } => json!({ "clauses": clauses, "after": after }),
        }
    }
}

/// Events of one type whose payload holds these fields.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct Clause {
    #[serde(rename = "type")]
    pub ty: &'static str,
    pub data: Map<String, Value>,
}

#[derive(Debug)]
pub enum AppendError {
    /// A lost race; the text names the precondition that did not hold.
    PreconditionFailed(String),
    Refused(ApiError),
    Store(sqlx::Error),
}

impl From<sqlx::Error> for AppendError {
    fn from(error: sqlx::Error) -> Self {
        Self::Store(error)
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(error: sqlx::Error) -> Self {
        tracing::error!(%error, "event store request failed");
        Self::unavailable("event store unavailable", transient(&error)).misconfigured(misconfigured(&error)).caused_by(&error)
    }
}

/// M1 `classify`: an outage reconnects for as long as it takes, anything else counts towards the halt.
pub fn classify(error: &sqlx::Error) -> Failure {
    Failure::of_store(transient(error), misconfigured(error), crate::error::chain(error))
}

/// What the store says of one link of a cause chain, when it is an error of the store.
pub fn known(link: &(dyn std::error::Error + 'static)) -> Option<Failure> {
    link.downcast_ref::<sqlx::Error>().map(classify)
}

/// Whether the server could not be reached, dropped the connection or asked for a retry.
fn transient(error: &sqlx::Error) -> bool {
    match error {
        // A TLS failure is a setting or an attack, never an outage (R6-7).
        sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed | sqlx::Error::WorkerCrashed => true,
        sqlx::Error::Database(error) => error.code().is_some_and(|c| transient_state(&c)),
        _ => false,
    }
}

/// The server takes no writes: it is a replica, or a primary that another one has replaced.
const READ_ONLY: &str = "25006";

/// Class 08 (connection) but a protocol violation, 57P01 to 57P03 (going down or starting), 53100 to 53300 (full),
/// 40001 and 40P01 (a lost transaction), 55P03, 25P03 and 57014 (it took too long), and a server that takes no writes.
fn transient_state(code: &str) -> bool {
    (code.starts_with("08") && code != "08P01") || matches!(code, "57P01" | "57P02" | "57P03" | "53100" | "53200" | "53300" | "40001" | "40P01" | "55P03" | "25P03" | "57014" | READ_ONLY)
}

/// Class 28 (credentials), a missing database, table, column or privilege, and 42P07 / 42710: the schema already holds a table,
/// index or object of a name the app's schema creates.
fn misconfigured_state(code: &str) -> bool {
    code.starts_with("28") || matches!(code, "3D000" | "42P01" | "42703" | "42501" | "42P07" | "42710")
}

/// A refusal of the app's own settings (D4): credentials (28xxx), the database (3D000), the schema (42P01).
fn misconfigured(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Database(error) => error.code().is_some_and(|c| misconfigured_state(&c)),
        sqlx::Error::Configuration(_) => true,
        _ => false,
    }
}

/// What the server said of one append of a batch, as the error it is when the append runs alone.
#[derive(Debug, serde::Deserialize)]
struct Refusal {
    state: String,
    message: String,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.message, self.state)
    }
}

impl std::error::Error for Refusal {}

impl sqlx::error::DatabaseError for Refusal {
    fn message(&self) -> &str {
        &self.message
    }

    fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
        Some(self.state.as_str().into())
    }

    fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self
    }

    fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
        self
    }

    fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
        self
    }

    fn kind(&self) -> sqlx::error::ErrorKind {
        sqlx::error::ErrorKind::Other
    }
}

/// One append waiting for its group commit, and where its result goes.
struct Queued {
    item: Value,
    /// Its caller has given up by then, so it is not sent any more.
    over: tokio::time::Instant,
    done: tokio::sync::oneshot::Sender<Result<(), AppendError>>,
}

impl Queued {
    fn is_wanted(&self) -> bool {
        self.over > tokio::time::Instant::now() && !self.done.is_closed()
    }
}

/// M1 `AppendQueue` (group commit): one queue per process and one batch in flight; whatever queues meanwhile goes into the next.
struct AppendQueue {
    /// One connection, kept from batch to batch, so an append is one round trip.
    lines: Lines,
}

impl AppendQueue {
    fn start(lines: Lines) -> tokio::sync::mpsc::UnboundedSender<Queued> {
        let (queued, mut waiting) = tokio::sync::mpsc::unbounded_channel::<Queued>();
        let queue = Self { lines };
        let appending = async move {
            let mut batch = Vec::with_capacity(APPEND_BATCH);
            while waiting.recv_many(&mut batch, APPEND_BATCH).await > 0 {
                queue.commit(std::mem::take(&mut batch)).await;
            }
        };
        tokio::spawn(async move {
            // No command can be stored without the queue, so the process does not go on without it.
            if let Err(panic) = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(appending)).await {
                tracing::error!(critical = true, error = %Failure::panicked(panic).message, "the append queue ended, and the process with it");
                std::process::exit(1);
            }
        });
        queued
    }

    async fn commit(&self, batch: Vec<Queued>) {
        // Halves of a batch the server refused as a whole: a payload it cannot read fails alone, and few commits more are made.
        let mut left = vec![batch];
        while let Some(mut batch) = left.pop() {
            match self.call(&mut batch).await {
                Ok(results) => {
                    for (queued, result) in batch.into_iter().zip(results) {
                        let _ = queued.done.send(result.map_or(Ok(()), |refusal| Err(refused(refusal))));
                    }
                }
                // After a lost answer nobody knows whether the batch is stored: sent again, it would refuse itself.
                Err(error) if batch.len() <= 1 || transient(&error) => {
                    for queued in batch {
                        let _ = queued.done.send(Err(AppendError::Store(again(&error))));
                    }
                }
                Err(_) => {
                    let behind = batch.split_off(batch.len() / 2);
                    left.extend([behind, batch]);
                }
            }
        }
    }

    /// Sends what is still wanted of the batch once there is a connection for it.
    async fn call(&self, batch: &mut Vec<Queued>) -> Result<Vec<Option<Refusal>>, sqlx::Error> {
        let Some(last) = batch.iter().map(|queued| queued.over).max() else { return Ok(Vec::new()) };
        let mut lent = tokio::time::timeout_at(last, self.lines.lend()).await.unwrap_or_else(|_| Err(no_answer(WRITE_DEADLINE)))?;
        batch.retain(Queued::is_wanted);
        if batch.is_empty() {
            lent.whole = true;
            return Ok(Vec::new());
        }
        let items: Vec<&Value> = batch.iter().map(|queued| &queued.item).collect();
        let call = lent.call(async |c| sqlx::query_scalar::<_, Json<Vec<Option<Refusal>>>>(APPEND).bind(Json(&items)).bind(APPEND_LOCK).fetch_one(c).await);
        let Json(results) = tokio::time::timeout(WRITE_DEADLINE, call).await.unwrap_or_else(|_| {
            self.lines.replace();
            Err(no_answer(WRITE_DEADLINE))
        })?;
        if results.iter().flatten().any(|refusal| refusal.state == READ_ONLY) {
            self.lines.replace();
        }
        if results.len() != items.len() {
            return Err(sqlx::Error::Protocol(format!("{} appends got {} results", items.len(), results.len())));
        }
        Ok(results)
    }
}

/// The failure of a whole batch for each of its appends.
fn again(failure: &sqlx::Error) -> sqlx::Error {
    match failure {
        sqlx::Error::Io(error) => sqlx::Error::Io(std::io::Error::new(error.kind(), error.to_string())),
        sqlx::Error::PoolTimedOut => sqlx::Error::PoolTimedOut,
        sqlx::Error::PoolClosed => sqlx::Error::PoolClosed,
        sqlx::Error::WorkerCrashed => sqlx::Error::WorkerCrashed,
        sqlx::Error::Configuration(error) => sqlx::Error::Configuration(error.to_string().into()),
        sqlx::Error::Database(error) => {
            sqlx::Error::Database(Box::new(Refusal { state: error.code().unwrap_or_default().into_owned(), message: error.message().to_owned() }))
        }
        other => sqlx::Error::Protocol(other.to_string()),
    }
}

fn refused(refusal: Refusal) -> AppendError {
    if refusal.state == PRECONDITION_FAILED {
        return AppendError::PreconditionFailed(refusal.message);
    }
    AppendError::Store(sqlx::Error::Database(Box::new(refusal)))
}

/// What `verify` found (section 9 of the family's contract).
#[derive(Debug, Default, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Chain {
    pub intact: bool,
    pub broken_at: Option<String>,
    pub checked: i64,
    pub unchecked: i64,
}

#[derive(Clone)]
pub struct Store {
    options: PgConnectOptions,
    pool: Lines,
    feeds: Lines,
    appends: tokio::sync::mpsc::UnboundedSender<Queued>,
    source: String,
    /// Tags this process's notifications, so its listener skips the appends it woke the feeds for.
    origin: Arc<str>,
    wake: Arc<watch::Sender<u64>>,
    /// Only a process with feeds listens.
    listens: Arc<Once>,
}

/// An empty password lets in whoever reaches a server that asks for none, so it is a setting nobody meant.
fn has_password(url: &str) -> bool {
    let url = url::Url::parse(url).ok();
    let given = url.as_ref().and_then(|url| url.password().map(str::to_owned).or_else(|| url.query_pairs().find(|(name, _)| name == "password").map(|(_, value)| value.into_owned())));
    given.or_else(|| std::env::var("PGPASSWORD").ok()).is_some_and(|password| !password.is_empty())
}

impl Store {
    /// The store at `url`; nothing is called before the first use, `prepare` makes the schema.
    pub fn at(url: &str, source: impl Into<String>) -> Result<Self, String> {
        Self::sized(url, source, PG_POOL - 1, FEED_CONNECTIONS)
    }

    /// `at` with other numbers of connections the requests and the feeds share.
    pub fn sized(url: &str, source: impl Into<String>, requests: u32, feeds: u32) -> Result<Self, String> {
        // With another default of the database a writer would check against a snapshot older than the append lock.
        let session = [("idle_in_transaction_session_timeout", IDLE_TRANSACTION.as_millis().to_string()), ("default_transaction_isolation", "read\\ committed".to_owned())];
        let options = url.parse::<PgConnectOptions>().map_err(|e| e.to_string())?.options(session);
        if !has_password(url) {
            return Err("DATABASE_URL has an empty password".to_owned());
        }
        let age = Arc::default();
        let [requests, feeds] = [requests, feeds].map(|places| Lines::new(&options, places, READ_DEADLINE, &age));
        let appends = AppendQueue::start(Lines::new(&options, 1, WRITE_DEADLINE, &age));
        Ok(Self {
            options,
            pool: requests,
            feeds,
            appends,
            source: source.into(),
            origin: uuid::Uuid::new_v4().to_string().into(),
            wake: Arc::new(watch::channel(0).0),
            listens: Arc::new(Once::new()),
        })
    }

    /// Both roles make the schema at boot. A complete one is only read: a schema statement would queue
    /// behind a long reader, and every statement of the app behind that.
    pub async fn prepare(&self) -> Result<(), Failure> {
        let Json(have) = within(&self.pool, READ_DEADLINE, async |c| sqlx::query_scalar::<_, Json<Catalog>>(CATALOG).fetch_one(c).await).await.map_err(|e| classify(&e))?;
        let problems = have.problems();
        if !problems.is_empty() {
            return Err(Failure { misconfigured: true, ..Failure::fatal(format!("the PostgreSQL schema: {}", problems.join("; "))) });
        }
        let missing = have.missing();
        if missing.is_empty() {
            return Ok(());
        }
        // One message without parameters is one transaction, so a lost connection leaves nothing half made. An index on a
        // large table outlasts every deadline: the server completes it, and the next try finds it done.
        let head = ["SELECT set_config('statement_timeout', '0', true)".to_owned(), format!("SELECT set_config('lock_timeout', '{}', true)", SCHEMA_LOCK_TIMEOUT.as_millis()), format!("SELECT pg_advisory_xact_lock({SCHEMA_LOCK})")];
        let script = [head.to_vec(), missing].concat().join(";\n");
        within(&self.pool, WRITE_DEADLINE, async |c| sqlx::raw_sql(&script).execute(c).await).await.map(|_| ()).map_err(|e| classify(&e))
    }

    pub async fn load<E: DomainEvent>(&self, subject: &str) -> Result<Loaded<E>, sqlx::Error> {
        let sql = format!("SELECT {COLUMNS} FROM eventstore WHERE subject = $1 ORDER BY playhead");
        let rows = within(&self.pool, READ_DEADLINE, async |c| sqlx::query(&sql).bind(subject).fetch_all(c).await).await?;
        let mut loaded = Loaded { events: Vec::new(), token: None, causations: Vec::new() };
        for row in &rows {
            let event = Event::from_row(row)?;
            if let Some(domain_event) = E::from_wire(event.ty(), &event.data()["payload"]) {
                loaded.events.push(domain_event);
            }
            if let Some(causation) = event.data()["nimbusMeta"]["causationid"].as_str() {
                loaded.causations.push(causation.to_owned());
            }
            loaded.token = Some(event.playhead.to_string());
        }
        Ok(loaded)
    }

    /// Whether the subject holds any event yet.
    #[allow(dead_code, reason = "only creates a consistency boundary checks ask")]
    pub async fn exists(&self, subject: &str) -> Result<bool, sqlx::Error> {
        within(&self.pool, READ_DEADLINE, async |c| sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM eventstore WHERE subject = $1)").bind(subject).fetch_one(c).await).await
    }

    /// Checks every precondition and appends, in a batch that other appends may share. New rows
    /// continue the subject's playhead. `causation` names the reaction that sent the command; it is
    /// stored with every event, so a replay of the reaction can tell that its effect is already there.
    pub async fn append<E: DomainEvent>(
        &self,
        subject: &str,
        events: &[E],
        preconditions: Vec<Precondition>,
        correlation_id: &str,
        causation: Option<&str>,
    ) -> Result<(), AppendError> {
        #[cfg(test)]
        hook::append_begins(subject).await;
        let rows = events.iter().map(DomainEvent::written).collect::<Result<Vec<_>, _>>().map_err(AppendError::Refused)?;
        let rows: Vec<Value> = rows.into_iter().map(|(ty, payload)| json!({ "type": ty, "payload": payload })).collect();
        for row in &rows {
            crate::otel::event_size(serde_json::to_vec(row).map_or(0, |bytes| bytes.len()));
        }
        let item = json!({
            "preconditions": preconditions.iter().map(Precondition::json).collect::<Vec<_>>(), "events": rows, "subject": subject,
            "source": self.source, "correlation": correlation_id, "causation": causation, "origin": &*self.origin,
        });
        crate::otel::store_call("writeEvents", self.enqueue(item)).await?;
        self.wake.send_modify(|n| *n = n.wrapping_add(1));
        Ok(())
    }

    async fn enqueue(&self, item: Value) -> Result<(), AppendError> {
        let (done, result) = tokio::sync::oneshot::channel();
        let over = tokio::time::Instant::now() + WRITE_DEADLINE;
        self.appends.send(Queued { item, over, done }).map_err(|_| sqlx::Error::WorkerCrashed)?;
        match tokio::time::timeout_at(over, result).await {
            Ok(answered) => answered.unwrap_or(Err(AppendError::Store(sqlx::Error::WorkerCrashed))),
            Err(_) => Err(AppendError::Store(no_answer(WRITE_DEADLINE))),
        }
    }

    /// M1 `query`: the events a boundary's clauses find, oldest first, as `(type, payload)`.
    #[allow(dead_code, reason = "only a consistency boundary reads by clauses")]
    pub async fn query(&self, clauses: &[Clause]) -> Result<Vec<(String, Value)>, sqlx::Error> {
        let wanted: Vec<String> = (0..clauses.len()).map(|i| format!("(type = ${} AND payload @> ${})", 2 * i + 1, 2 * i + 2)).collect();
        if wanted.is_empty() {
            return Ok(Vec::new());
        }
        let sql = format!("SELECT type, payload FROM eventstore WHERE {} ORDER BY id", wanted.join(" OR "));
        let read = clauses.iter().fold(sqlx::query_as::<_, (String, Json<Value>)>(&sql), |q, c| q.bind(c.ty).bind(Json(&c.data)));
        let rows = within(&self.pool, READ_DEADLINE, async |c| read.fetch_all(c).await).await?;
        Ok(rows.into_iter().map(|(ty, Json(payload))| (ty, payload)).collect())
    }

    /// One authenticated read of the app's own table; it makes nothing.
    pub async fn check(&self) -> Result<(), Failure> {
        within(&self.pool, READ_DEADLINE, async |c| sqlx::query("SELECT 1 FROM eventstore LIMIT 1").execute(c).await).await.map(|_| ()).map_err(|e| classify(&e))
    }

    /// The boot check (D4): the host resolves, the schema is in place, the app may read its table.
    pub async fn probe(&self) -> Result<(), crate::app::Refused> {
        crate::app::until_up("eventStore", || async {
            crate::app::resolves(self.options.get_host(), self.options.get_port()).await?;
            self.prepare().await?;
            self.check().await
        })
        .await
    }

    /// Computes the chain again from its first row of version 1 on; the rows of older releases before it are counted.
    /// It reads in pages up to the head at its start: one long read would hold up a schema change, and that all appends.
    pub async fn verify(&self) -> Result<Chain, Failure> {
        let head = self.head().await?.unwrap_or_default();
        let mut chain = Chain::default();
        let (mut after, mut before) = (0_i64, None::<String>);
        loop {
            let sealed = chain.checked > 0;
            let read = sqlx::query_as::<_, (i64, i64, Option<String>, Option<i64>, i64)>(VERIFY).bind(after).bind(head).bind(before).bind(sealed).bind(VERIFY_PAGE);
            let (rows, last, hash, broken, checked) = within(&self.pool, READ_DEADLINE, async |c| read.fetch_one(c).await).await.map_err(|e| classify(&e))?;
            chain.checked += checked;
            chain.unchecked += rows - checked;
            chain.broken_at = chain.broken_at.or(broken.map(|id| id.to_string()));
            if rows < VERIFY_PAGE {
                chain.intact = chain.broken_at.is_none();
                return Ok(chain);
            }
            (after, before) = (last, hash);
        }
    }

    /// Every event after `after` (all of them for `None`), then each new one as it is committed.
    pub async fn observe(&self, after: Option<i64>) -> Result<Feed, Failure> {
        let cursor = after.unwrap_or_default();
        self.listens.call_once(|| {
            tokio::spawn(listen(self.pool.options.clone(), self.pool.age.clone(), self.origin.clone(), Arc::downgrade(&self.wake)));
        });
        // The first page is read here, so an open feed means the store answered at the cursor.
        let first = page(&self.feeds, cursor).await?;
        let state = (self.feeds.clone(), cursor, VecDeque::<Event>::from(first), self.wake.subscribe());
        Ok(Box::pin(futures::stream::unfold(state, |(pool, mut cursor, mut buffer, mut wake)| async move {
            loop {
                if let Some(event) = buffer.pop_front() {
                    cursor = event.position;
                    return Some((Ok(event), (pool, cursor, buffer, wake)));
                }
                wake.borrow_and_update();
                match page(&pool, cursor).await {
                    Ok(rows) if rows.is_empty() => {
                        if let Ok(Err(_)) = tokio::time::timeout(POLL, wake.changed()).await {
                            tokio::time::sleep(POLL).await;
                        }
                    }
                    Ok(rows) => buffer.extend(rows),
                    Err(failure) => return Some((Err(failure), (pool, cursor, buffer, wake))),
                }
            }
        })))
    }

    /// M1 `head`: the position of the newest event in the store.
    pub async fn head(&self) -> Result<Option<i64>, Failure> {
        within(&self.pool, READ_DEADLINE, async |c| sqlx::query_scalar("SELECT MAX(id) FROM eventstore").fetch_one(c).await).await.map_err(|e| classify(&e))
    }

    /// M1 `hash_at`: the hash of the event at a position, when there is one.
    pub async fn hash_at(&self, id: &str) -> Result<Option<String>, Failure> {
        let Ok(position) = id.parse::<i64>() else { return Ok(None) };
        let read = sqlx::query_scalar::<_, Option<String>>("SELECT hash FROM eventstore WHERE id = $1").bind(position);
        within(&self.pool, READ_DEADLINE, async |c| read.fetch_optional(c).await).await.map(Option::flatten).map_err(|e| classify(&e))
    }

    /// The newest `count` events, newest first, each with its stored per-subject playhead.
    pub async fn recent(&self, count: usize) -> Result<Vec<(Event, Option<u64>)>, sqlx::Error> {
        let sql = format!("SELECT {COLUMNS} FROM eventstore ORDER BY id DESC LIMIT $1");
        let count = i64::try_from(count).unwrap_or(i64::MAX);
        let rows = within(&self.pool, READ_DEADLINE, async |c| sqlx::query(&sql).bind(count).fetch_all(c).await).await?;
        rows.iter()
            .map(|row| {
                let event = Event::from_row(row)?;
                let playhead = event.playhead.unsigned_abs();
                Ok((event, Some(playhead)))
            })
            .collect()
    }
}

/// The precondition that guards a write after `load`: the subject must still be at its playhead.
pub fn unchanged_since(subject: &str, token: Option<&str>) -> Precondition {
    Precondition::Playhead(subject.to_owned(), token.map_or(0, |playhead| playhead.parse().unwrap_or(-1)))
}

impl AppendError {
    /// A lost precondition on a create means the subject exists; on a mutate it means a race.
    pub fn into_api(self, on_precondition: impl FnOnce() -> ApiError) -> ApiError {
        match self {
            Self::PreconditionFailed(_) => on_precondition(),
            Self::Refused(error) => error,
            Self::Store(error) => error.into(),
        }
    }
}

/// The next events of a feed, up to `FEED_PAGE` of them or `FEED_PAGE_BYTES` of payload, and the newest of the log. Only the
/// payloads of the page are read for their size.
const PAGE: &str = "
WITH RECURSIVE ids AS (SELECT id, row_number() OVER (ORDER BY id) AS n FROM (SELECT id FROM eventstore WHERE id > $1 ORDER BY id LIMIT $2) next),
page AS (
    SELECT $1 AS id, 0::bigint AS n, 0::bigint AS bytes
    UNION ALL
    SELECT ids.id, ids.n, page.bytes + (SELECT octet_length(payload::text) FROM eventstore WHERE eventstore.id = ids.id)
    FROM page JOIN ids ON ids.n = page.n + 1 WHERE page.bytes < $3
)
SELECT (SELECT COALESCE(MAX(id), 0) FROM eventstore) AS head, page.n, page.bytes,
    e.id, e.subject, e.playhead, e.type, e.correlation_id, e.payload, e.recorded_on, e.causation_id, e.hash
FROM page LEFT JOIN eventstore e ON e.id = page.id AND page.n > 0 ORDER BY page.n";

async fn page(lines: &Lines, after: i64) -> Result<Vec<Event>, Failure> {
    let read = sqlx::query(PAGE).bind(after).bind(FEED_PAGE).bind(FEED_PAGE_BYTES);
    let rows = within(lines, READ_DEADLINE, async |c| read.fetch_all(c).await).await.map_err(|e| classify(&e))?;
    let head: i64 = rows.first().ok_or_else(|| Failure::fatal("a page of the feed has no head"))?.try_get("head").map_err(|e| classify(&e))?;
    // A restore may be over between two pages, without a call that failed.
    if head < after {
        return Err(crate::cursor::other_store(&format!("the feed is at {after}, and the newest event is {head}")));
    }
    let mut before = 0;
    let event = |row: &PgRow| {
        let sum: i64 = row.try_get("bytes")?;
        let bytes = usize::try_from(sum - before).unwrap_or_default();
        before = sum;
        Ok(Event { hash: row.try_get::<Option<String>, _>("hash")?.unwrap_or_default(), bytes, ..Event::from_row(row)? })
    };
    // The first row only opens the page, and the size in each row holds those before it.
    rows.iter().skip(1).map(event).collect::<Result<_, sqlx::Error>>().map_err(|e| classify(&e))
}

/// Wakes the feeds when another process appends; this process's own appends wake them directly.
/// The listener has its own connection, is replaced with the others, and ends with the store.
async fn listen(options: PgConnectOptions, age: Arc<AtomicU64>, origin: Arc<str>, wake: std::sync::Weak<watch::Sender<u64>>) {
    while wake.strong_count() > 0 {
        let opened = age.load(Ordering::SeqCst);
        let listening = async {
            // A pool of its own each time: the connection of the one before may never answer again.
            let pool = PgPoolOptions::new().max_connections(1).acquire_timeout(PG_CONNECT_TIMEOUT).connect_lazy_with(options.clone());
            let mut listener = PgListener::connect_with(&pool).await?;
            tokio::time::timeout(PG_CONNECT_TIMEOUT, listener.listen("eventstore")).await.unwrap_or_else(|_| Err(no_answer(PG_CONNECT_TIMEOUT)))?;
            while let Some(wake) = wake.upgrade().filter(|_| age.load(Ordering::SeqCst) == opened) {
                if let Ok(told) = tokio::time::timeout(POLL, listener.recv()).await
                    && told?.payload() != &*origin
                {
                    wake.send_modify(|n| *n = n.wrapping_add(1));
                }
            }
            Ok::<_, sqlx::Error>(())
        };
        if let Err(error) = listening.await {
            tracing::warn!(%error, "cannot listen for appends, polling");
        }
        tokio::time::sleep(POLL).await;
    }
}

#[cfg(test)]
#[allow(dead_code, reason = "only the tests of the store stand still with the lock")]
impl Store {
    /// An open transaction of the app that has the append lock and does nothing more.
    pub async fn hold_append_lock(&self) -> sqlx::Transaction<'static, sqlx::Postgres> {
        let pool = PgPoolOptions::new().connect_lazy_with(self.options.clone());
        let mut still = pool.begin().await.expect("a transaction");
        sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(APPEND_LOCK).execute(&mut *still).await.expect("the lock");
        still
    }
}

/// An error with this SQLSTATE as the server sends it.
#[cfg(test)]
#[allow(dead_code, reason = "only the tests of the failure rule make one")]
pub fn server_error(state: &str) -> sqlx::Error {
    sqlx::Error::Database(Box::new(Refusal { state: state.to_owned(), message: "told".to_owned() }))
}
