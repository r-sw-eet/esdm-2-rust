//! The event store on PostgreSQL: one `eventstore` table, where `id` is the global order and
//! `playhead` the per-subject version that a unique constraint guards.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use futures::Stream;
use serde_json::{Value, json};
use sqlx::postgres::{PgListener, PgPool, PgPoolOptions, PgRow};
use sqlx::types::Json;
use sqlx::{PgConnection, Postgres, QueryBuilder, Row};
use tokio::sync::watch;

use crate::error::ApiError;
use crate::failure::Failure;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS eventstore (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    subject        TEXT        NOT NULL,
    playhead       BIGINT      NOT NULL,
    type           TEXT        NOT NULL,
    source         TEXT        NOT NULL,
    correlation_id TEXT        NOT NULL,
    payload        JSONB       NOT NULL,
    recorded_on    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    causation_id   TEXT,
    CONSTRAINT eventstore_subject_playhead UNIQUE (subject, playhead)
);
ALTER TABLE eventstore ADD COLUMN IF NOT EXISTS causation_id TEXT;
CREATE INDEX IF NOT EXISTS eventstore_type_idx ON eventstore (type, id);
CREATE OR REPLACE FUNCTION eventstore_append(
    p_lock BIGINT, p_subjects TEXT[], p_heads BIGINT[], p_subject TEXT, p_events JSONB,
    p_source TEXT, p_correlation TEXT, p_origin TEXT
) RETURNS VOID LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    head BIGINT;
BEGIN
    -- Each statement below takes a fresh snapshot, so it sees what committed while we waited.
    PERFORM pg_advisory_xact_lock(p_lock);
    FOR i IN 1 .. COALESCE(array_length(p_subjects, 1), 0) LOOP
        SELECT COALESCE(MAX(playhead), 0) INTO head FROM eventstore WHERE subject = p_subjects[i];
        IF head <> p_heads[i] THEN
            RAISE EXCEPTION USING ERRCODE = 'ES409', MESSAGE = 'PRECONDITION_FAILED', DETAIL = p_subjects[i];
        END IF;
    END LOOP;
    SELECT COALESCE(MAX(playhead), 0) INTO head FROM eventstore WHERE subject = p_subject;
    INSERT INTO eventstore (subject, playhead, type, source, correlation_id, payload, causation_id)
        SELECT p_subject, head + e.n, e.event ->> 'type', p_source, p_correlation, e.event -> 'payload', e.event ->> 'causation'
        FROM jsonb_array_elements(p_events) WITH ORDINALITY AS e(event, n)
        ORDER BY e.n;
    PERFORM pg_notify('eventstore', p_origin);
END $$;
-- Group commit: appends that queued while the last commit ran share one transaction and one WAL
-- flush. Each runs in its own subtransaction, so a refused one leaves the others in.
CREATE OR REPLACE FUNCTION eventstore_append_batch(items JSONB, lock_key BIGINT) RETURNS JSONB LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    item JSONB;
    results JSONB := '[]'::jsonb;
    detail TEXT;
BEGIN
    PERFORM pg_advisory_xact_lock(lock_key);
    FOR item IN SELECT * FROM jsonb_array_elements(items) LOOP
        BEGIN
            PERFORM eventstore_append(
                lock_key,
                ARRAY(SELECT jsonb_array_elements_text(item -> 'subjects')),
                ARRAY(SELECT jsonb_array_elements_text(item -> 'heads')::BIGINT),
                item ->> 'subject', item -> 'events', item ->> 'source', item ->> 'correlation', item ->> 'origin'
            );
            results := results || jsonb_build_array(NULL::jsonb);
        EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS detail = PG_EXCEPTION_DETAIL;
            results := results || jsonb_build_array(jsonb_build_object('state', SQLSTATE, 'message', SQLERRM, 'detail', detail));
        END;
    END LOOP;
    RETURN results;
END $$;
";

/// One autocommit statement: lock, playhead checks, every insert and the notify run in the server.
const APPEND: &str = "SELECT eventstore_append($1, $2, $3, $4, $5, $6, $7, $8)";
/// Up to `APPEND_BATCH` appends in one transaction, each with its own result.
const APPEND_BATCH_CALL: &str = "SELECT eventstore_append_batch($1, $2)";
/// Appends one group commit takes; one batch is in flight, the next forms while it commits.
pub const APPEND_BATCH: usize = 32;
/// Connections for commands and queries, and the feeds' own.
const PG_POOL: u32 = 10;
/// The SQLSTATE `eventstore_append` raises when a playhead precondition fails.
const PRECONDITION_FAILED: &str = "ES409";

/// Every append takes this lock, so ids commit in order: a feed reading `id > cursor` never skips
/// a row that commits late, and a boundary check sees every committed event.
const APPEND_LOCK: i64 = 4711;
/// Boots of several processes create the schema one at a time.
const SCHEMA_LOCK: i64 = 4712;
const COLUMNS: &str = "id, subject, playhead, type, correlation_id, payload, recorded_on, causation_id";
const BATCH: i64 = 100;
/// A feed polls this often when no notification arrives, e.g. after a lost listener connection.
const POLL: Duration = Duration::from_secs(2);
/// Connections of the feeds' own pool, so a busy feed never takes a request's connection.
const FEED_CONNECTIONS: u32 = 3;
/// A read that gets no answer in time is an outage, so nothing waits unseen for a gone store.
const READ_DEADLINE: Duration = Duration::from_secs(10);
/// An append (with its boundary reads and its wait for the append lock) gets twice that.
const WRITE_DEADLINE: Duration = Duration::from_secs(20);
/// A connection that is not handed out in time fails below the read deadline, so a refused
/// credential surfaces as itself, never as a timed-out read.
const PG_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// `call` under `deadline`; no answer in time is a transient I/O failure, like a dropped connection.
async fn within<T>(deadline: Duration, call: impl Future<Output = Result<T, sqlx::Error>>) -> Result<T, sqlx::Error> {
    match tokio::time::timeout(deadline, call).await {
        Ok(answer) => answer,
        Err(_) => Err(no_answer(deadline)),
    }
}

fn no_answer(deadline: Duration) -> sqlx::Error {
    sqlx::Error::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, format!("the event store gave no answer within {} s", deadline.as_secs())))
}

/// A pool whose connections are handed out within `PG_CONNECT_TIMEOUT`.
fn pool_options(connections: u32) -> PgPoolOptions {
    PgPoolOptions::new().max_connections(connections).acquire_timeout(PG_CONNECT_TIMEOUT)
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
}

impl Event {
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

    fn from_row(row: &PgRow) -> Result<Self, sqlx::Error> {
        let position: i64 = row.try_get("id")?;
        let Json(payload): Json<Value> = row.try_get("payload")?;
        let correlation_id: String = row.try_get("correlation_id")?;
        let mut meta = json!({ "correlationid": correlation_id });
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
        })
    }
}

/// The events of one subject, oldest first, plus the concurrency token: the subject's playhead.
pub struct Loaded<E> {
    pub events: Vec<E>,
    pub token: Option<String>,
    /// The reactions that caused events of the subject, see `caused_by`.
    pub causations: Vec<String>,
}

/// What an append requires of the store, checked inside its transaction.
pub enum Precondition {
    Pristine(String),
    OnPlayhead(String, i64),
    #[allow(dead_code, reason = "only consistency boundaries guard an append")]
    Guarded(Box<dyn Guard>),
}

/// A check over stored events that must hold when the append commits (a consistency boundary).
pub trait Guard: Send + Sync {
    /// The `WHERE` condition over `eventstore` that selects the events the check reads.
    fn select(&self, query: &mut QueryBuilder<'static, Postgres>);
    fn judge(&self, stored: &[(String, Value)]) -> Result<(), ApiError>;
}

/// M1 `query`: the events a boundary's selector finds, oldest first, as `(type, payload)`; read
/// inside the append's transaction, under the append lock.
async fn query(tx: &mut sqlx::Transaction<'_, Postgres>, guard: &dyn Guard) -> Result<Vec<(String, Value)>, sqlx::Error> {
    let mut query = QueryBuilder::new("SELECT type, payload FROM eventstore WHERE ");
    guard.select(&mut query);
    query.push(" ORDER BY id");
    let mut stored = Vec::new();
    for row in query.build().fetch_all(&mut **tx).await? {
        let Json(payload): Json<Value> = row.try_get("payload")?;
        stored.push((row.try_get("type")?, payload));
    }
    Ok(stored)
}

#[derive(Debug)]
pub enum AppendError {
    PreconditionFailed,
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
    Failure { transient: transient(error), misconfigured: misconfigured(error), not_wired: false, message: crate::error::chain(error) }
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

/// Class 08 (connection) but a protocol violation, 57P01 to 57P03 (going down or starting), 53300 (too many
/// connections), 40001 and 40P01 (a lost transaction).
fn transient_state(code: &str) -> bool {
    (code.starts_with("08") && code != "08P01") || matches!(code, "57P01" | "57P02" | "57P03" | "53300" | "40001" | "40P01")
}

/// Class 28 (credentials), a missing database or table, and 42P07 / 42710: the schema already holds a table,
/// index or object of a name the app's schema creates.
fn misconfigured_state(code: &str) -> bool {
    code.starts_with("28") || matches!(code, "3D000" | "42P01" | "42P07" | "42710")
}

/// A refusal of the app's own settings (D4): credentials (28xxx), the database (3D000), the schema (42P01).
fn misconfigured(error: &sqlx::Error) -> bool {
    match error {
        sqlx::Error::Database(error) => error.code().is_some_and(|c| misconfigured_state(&c)),
        sqlx::Error::Configuration(_) => true,
        _ => false,
    }
}

/// One plain append waiting for its group commit, and where its result goes.
struct Queued {
    item: Value,
    done: tokio::sync::oneshot::Sender<Result<(), AppendError>>,
}

/// M1 `AppendQueue` (group commit): one queue per process; a drain takes up to `APPEND_BATCH`
/// waiting appends into one transaction and one store call; the next drain starts after the commit.
#[derive(Clone)]
struct AppendQueue {
    queued: tokio::sync::mpsc::UnboundedSender<Queued>,
}

impl AppendQueue {
    fn start(pool: PgPool) -> Self {
        let (queued, mut waiting) = tokio::sync::mpsc::unbounded_channel::<Queued>();
        tokio::spawn(async move {
            while let Some(first) = waiting.recv().await {
                let mut batch = vec![first];
                while batch.len() < APPEND_BATCH {
                    match waiting.try_recv() {
                        Ok(next) => batch.push(next),
                        Err(_) => break,
                    }
                }
                drain(&pool, batch).await;
            }
        });
        Self { queued }
    }

    async fn enqueue(&self, item: Value) -> Result<(), AppendError> {
        let (done, result) = tokio::sync::oneshot::channel();
        self.queued.send(Queued { item, done }).map_err(|_| AppendError::Store(sqlx::Error::PoolClosed))?;
        result.await.unwrap_or(Err(AppendError::Store(sqlx::Error::PoolClosed)))
    }
}

/// One group commit; a statement that fails as a whole is retried item by item, so each append
/// answers for itself.
async fn drain(pool: &PgPool, batch: Vec<Queued>) {
    let items: Vec<&Value> = batch.iter().map(|q| &q.item).collect();
    let answered = within(WRITE_DEADLINE, sqlx::query_scalar::<_, Json<Vec<Value>>>(APPEND_BATCH_CALL).bind(Json(&items)).bind(APPEND_LOCK).fetch_one(pool)).await;
    match answered {
        Ok(Json(results)) if results.len() == batch.len() => {
            for (queued, result) in batch.into_iter().zip(results) {
                let _ = queued.done.send(item_result(&result));
            }
        }
        Ok(_) => {
            for queued in batch {
                let _ = queued.done.send(Err(AppendError::Store(sqlx::Error::Protocol("the group commit answered a result per append it did not take".into()))));
            }
        }
        Err(error) if batch.len() == 1 => {
            let _ = batch.into_iter().next().map(|q| q.done.send(Err(error.into())));
        }
        Err(_) => {
            for queued in batch {
                Box::pin(drain(pool, vec![queued])).await;
            }
        }
    }
}

/// One append's answer from the group commit: `null`, or the SQLSTATE and message it failed with.
fn item_result(result: &Value) -> Result<(), AppendError> {
    let Some(state) = result["state"].as_str() else { return Ok(()) };
    if state == PRECONDITION_FAILED || state == "23505" {
        return Err(AppendError::PreconditionFailed);
    }
    let message = result["message"].as_str().unwrap_or_default();
    Err(AppendError::Store(sqlx::Error::Protocol(format!("{state}: {message}"))))
}

#[derive(Clone)]
pub struct Store {
    pool: PgPool,
    appends: AppendQueue,
    feeds: PgPool,
    source: String,
    /// Tags this process's notifications, so its listener skips the appends it woke the feeds for.
    origin: Arc<str>,
    wake: Arc<watch::Sender<u64>>,
}

/// The log's own indexes: name, unique, and the definition from `USING` on, as `pg_indexes` shows it.
const LOG_INDEXES: [(&str, bool, &str); 3] = [
    ("eventstore_pkey", true, "USING btree (id)"),
    ("eventstore_subject_playhead", true, "USING btree (subject, playhead)"),
    ("eventstore_type_idx", false, "USING btree (type, id)"),
];

/// Index names are per schema, so `IF NOT EXISTS` passes over a same-named index of another table
/// or over other columns; the log's own indexes must be on the log as defined, or the boot ends.
async fn indexes_in_place(pool: &PgPool) -> Result<(), sqlx::Error> {
    let found: Vec<(String, String)> =
        sqlx::query_as("SELECT indexname::text, indexdef FROM pg_indexes WHERE schemaname = current_schema() AND tablename = 'eventstore'").fetch_all(pool).await?;
    let wrong = misplaced_indexes(&found);
    if wrong.is_empty() {
        return Ok(());
    }
    Err(sqlx::Error::Configuration(format!("the event log lacks its indexes {wrong:?}; an index of that name is on another table or over other columns").into()))
}

fn misplaced_indexes(found: &[(String, String)]) -> Vec<&'static str> {
    let holds = |definition: &str, unique: bool, using: &str| definition.starts_with("CREATE UNIQUE INDEX") == unique && definition.ends_with(using);
    LOG_INDEXES
        .into_iter()
        .filter(|(name, unique, using)| !found.iter().any(|(n, definition)| n == name && holds(definition, *unique, using)))
        .map(|(name, ..)| name)
        .collect()
}

impl Store {
    /// Connects (waiting for the server to come up), creates the schema and starts the listener
    /// that wakes the feeds on every append. A setting no later try gets past fails at once (D4).
    pub async fn connect(url: &str, source: impl Into<String>) -> Result<Self, String> {
        let options: sqlx::postgres::PgConnectOptions = url.parse().map_err(|e: sqlx::Error| e.to_string())?;
        crate::app::resolves(options.get_host(), options.get_port()).await?;
        let pool = crate::app::until_up("event store", || async { pool_options(PG_POOL).connect(url).await.map_err(|e| classify(&e)) }).await?;
        Self::open(pool, url, source.into()).await.map_err(|e| e.to_string())
    }

    async fn open(pool: PgPool, url: &str, source: String) -> Result<Self, sqlx::Error> {
        let mut tx = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(SCHEMA_LOCK).execute(&mut *tx).await?;
        sqlx::raw_sql(SCHEMA).execute(&mut *tx).await?;
        tx.commit().await?;
        indexes_in_place(&pool).await?;
        let feeds = pool_options(FEED_CONNECTIONS).connect_lazy(url)?;
        let origin: Arc<str> = uuid::Uuid::new_v4().to_string().into();
        let wake = Arc::new(watch::channel(0).0);
        tokio::spawn(listen(url.to_owned(), origin.clone(), wake.clone()));
        let appends = AppendQueue::start(pool.clone());
        Ok(Self { pool, appends, feeds, source, origin, wake })
    }

    pub async fn load<E: DomainEvent>(&self, subject: &str) -> Result<Loaded<E>, sqlx::Error> {
        let rows = within(READ_DEADLINE, sqlx::query(&format!("SELECT {COLUMNS} FROM eventstore WHERE subject = $1 ORDER BY playhead")).bind(subject).fetch_all(&self.pool)).await?;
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
        within(READ_DEADLINE, sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM eventstore WHERE subject = $1)").bind(subject).fetch_one(&self.pool)).await
    }

    /// Checks every precondition and appends under the append lock, in one statement unless a
    /// guard must judge stored events first. New rows continue the subject's playhead.
    /// `causation` names the reaction that sent the command; it is stored with every event, so a
    /// replay of the reaction can tell that its effect is already there.
    pub async fn append<E: DomainEvent>(
        &self,
        subject: &str,
        events: &[E],
        preconditions: Vec<Precondition>,
        correlation_id: &str,
        causation: Option<&str>,
    ) -> Result<(), AppendError> {
        let rows: Vec<Value> = events
            .iter()
            .map(|event| {
                let (ty, payload) = event.written().map_err(AppendError::Refused)?;
                let row = json!({ "type": ty, "payload": whole_numbers(payload), "causation": causation });
                crate::otel::event_size(serde_json::to_vec(&row).map_or(0, |bytes| bytes.len()));
                Ok(row)
            })
            .collect::<Result<_, AppendError>>()?;
        let write = async {
            match tokio::time::timeout(WRITE_DEADLINE, self.append_now(subject, rows, preconditions, correlation_id)).await {
                Ok(appended) => appended,
                Err(_) => Err(no_answer(WRITE_DEADLINE).into()),
            }
        };
        crate::otel::store_call("writeEvents", write).await
    }

    async fn append_now(&self, subject: &str, rows: Vec<Value>, preconditions: Vec<Precondition>, correlation_id: &str) -> Result<(), AppendError> {
        if !preconditions.iter().any(|p| matches!(p, Precondition::Guarded(_))) {
            let (subjects, heads) = expected_heads(&preconditions);
            let item = json!({ "subjects": subjects, "heads": heads, "subject": subject, "events": rows, "source": self.source, "correlation": correlation_id, "origin": &*self.origin });
            self.appends.enqueue(item).await?;
        } else {
            let mut tx = self.pool.begin().await?;
            sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(APPEND_LOCK).execute(&mut *tx).await?;
            for precondition in &preconditions {
                match precondition {
                    Precondition::Pristine(on) if playhead(&mut tx, on).await? != 0 => return Err(AppendError::PreconditionFailed),
                    Precondition::OnPlayhead(on, expected) if playhead(&mut tx, on).await? != *expected => {
                        return Err(AppendError::PreconditionFailed);
                    }
                    Precondition::Guarded(guard) => {
                        let stored = query(&mut tx, guard.as_ref()).await?;
                        guard.judge(&stored).map_err(AppendError::Refused)?;
                    }
                    _ => {}
                }
            }
            // The lock is re-entrant, so the function's own lock call does not wait on ours.
            self.insert(&mut *tx, subject, &rows, &[], &[], correlation_id).await?;
            tx.commit().await?;
        }
        self.wake.send_modify(|n| *n = n.wrapping_add(1));
        Ok(())
    }

    async fn insert<'c>(
        &self,
        executor: impl sqlx::Executor<'c, Database = Postgres>,
        subject: &str,
        rows: &[Value],
        subjects: &[String],
        heads: &[i64],
        correlation_id: &str,
    ) -> Result<(), AppendError> {
        let appended = sqlx::query(APPEND)
            .bind(APPEND_LOCK)
            .bind(subjects)
            .bind(heads)
            .bind(subject)
            .bind(Json(rows))
            .bind(&self.source)
            .bind(correlation_id)
            .bind(&*self.origin)
            .execute(executor)
            .await;
        match appended {
            Ok(_) => Ok(()),
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some(PRECONDITION_FAILED) || error.is_unique_violation() => {
                Err(AppendError::PreconditionFailed)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// One authenticated read of the app's own table.
    pub async fn check(&self) -> Result<(), Failure> {
        within(READ_DEADLINE, sqlx::query("SELECT 1 FROM eventstore LIMIT 1").execute(&self.pool)).await.map(|_| ()).map_err(|e| classify(&e))
    }

    /// The boot check (D4): an authenticated read of the app's own table; `connect` resolved the host.
    pub async fn probe(&self) -> Result<(), String> {
        crate::app::until_up("event store", || self.check()).await
    }

    /// Every event after `after` (all of them for `None`), then each new one as it is committed.
    pub async fn observe(&self, after: Option<String>) -> Result<Feed, Failure> {
        let cursor: i64 = match after {
            // No later try reads this cursor, so it counts towards the halt.
            Some(id) => id.parse().map_err(|_| Failure::fatal(format!("the cursor {id} is no event id of this store")))?,
            None => 0,
        };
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

    /// M1 `head`: the id of the newest event in the store, where a subscription that starts at the end begins.
    pub async fn head(&self) -> Result<Option<String>, String> {
        let id: Option<i64> =
            within(READ_DEADLINE, sqlx::query_scalar("SELECT MAX(id) FROM eventstore").fetch_one(&self.pool)).await.map_err(|e| e.to_string())?;
        Ok(id.map(|id| id.to_string()))
    }

    /// The newest `count` events, newest first, each with its stored per-subject playhead.
    pub async fn recent(&self, count: usize) -> Result<Vec<(Event, u64)>, sqlx::Error> {
        let sql = format!("SELECT {COLUMNS} FROM eventstore ORDER BY id DESC LIMIT $1");
        let rows = within(READ_DEADLINE, sqlx::query(&sql).bind(i64::try_from(count).unwrap_or(i64::MAX)).fetch_all(&self.pool)).await?;
        rows.iter()
            .map(|row| {
                let event = Event::from_row(row)?;
                let playhead = event.playhead.unsigned_abs();
                Ok((event, playhead))
            })
            .collect()
    }
}

/// The precondition that guards a write after `load`: the subject must still be at its playhead.
pub fn unchanged_since(subject: &str, token: Option<&str>) -> Precondition {
    match token {
        Some(playhead) => Precondition::OnPlayhead(subject.to_owned(), playhead.parse().unwrap_or(-1)),
        None => Precondition::Pristine(subject.to_owned()),
    }
}

impl AppendError {
    /// A lost precondition on a create means the subject exists; on a mutate it means a race.
    pub fn into_api(self, on_precondition: impl FnOnce() -> ApiError) -> ApiError {
        match self {
            Self::PreconditionFailed => on_precondition(),
            Self::Refused(error) => error,
            Self::Store(error) => error.into(),
        }
    }
}

/// `250.0` as `250`: jsonb keeps a number's scale, where EventSourcingDB hands back the plain integer.
fn whole_numbers(value: Value) -> Value {
    match value {
        Value::Number(n) => match n.as_f64() {
            Some(f) if n.is_f64() && f.fract() == 0.0 && f.abs() < 9.0e15 => Value::from(f as i64),
            _ => Value::Number(n),
        },
        Value::Array(items) => Value::Array(items.into_iter().map(whole_numbers).collect()),
        Value::Object(fields) => Value::Object(fields.into_iter().map(|(k, v)| (k, whole_numbers(v))).collect()),
        other => other,
    }
}

/// The playhead each precondition expects of its subject: 0 for a pristine one.
fn expected_heads(preconditions: &[Precondition]) -> (Vec<String>, Vec<i64>) {
    preconditions
        .iter()
        .filter_map(|p| match p {
            Precondition::Pristine(on) => Some((on.clone(), 0)),
            Precondition::OnPlayhead(on, expected) => Some((on.clone(), *expected)),
            Precondition::Guarded(_) => None,
        })
        .unzip()
}

async fn playhead(tx: &mut PgConnection, subject: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT COALESCE(MAX(playhead), 0)::BIGINT FROM eventstore WHERE subject = $1").bind(subject).fetch_one(tx).await
}

/// One feed page under the deadline: a wait for a pooled connection or a silent server ends as an outage.
async fn page(pool: &PgPool, after: i64) -> Result<Vec<Event>, Failure> {
    within(READ_DEADLINE, batch(pool, after)).await.map_err(|e| classify(&e))
}

async fn batch(pool: &PgPool, after: i64) -> Result<Vec<Event>, sqlx::Error> {
    let rows = sqlx::query(&format!("SELECT {COLUMNS} FROM eventstore WHERE id > $1 ORDER BY id LIMIT $2"))
        .bind(after)
        .bind(BATCH)
        .fetch_all(pool)
        .await?;
    rows.iter().map(Event::from_row).collect()
}

/// Wakes the feeds when another process appends; this process's own appends wake them directly.
/// The listener has its own connection, outside the pool the requests share.
async fn listen(url: String, origin: Arc<str>, wake: Arc<watch::Sender<u64>>) {
    loop {
        match PgListener::connect(&url).await {
            Ok(mut listener) => match listener.listen("eventstore").await {
                Ok(()) => {
                    while let Ok(notification) = listener.recv().await {
                        if notification.payload() != &*origin {
                            wake.send_modify(|n| *n = n.wrapping_add(1));
                        }
                    }
                }
                Err(error) => tracing::warn!(%error, "cannot listen for appends, polling"),
            },
            Err(error) => tracing::warn!(%error, "cannot listen for appends, polling"),
        }
        tokio::time::sleep(POLL).await;
    }
}

/// The store the live tests run against, when `STORE_TEST_DATABASE_URL` names one.
#[cfg(test)]
pub async fn test_store() -> Option<Store> {
    let url = std::env::var("STORE_TEST_DATABASE_URL").ok()?;
    Some(Store::connect(&url, "https://esdm.io/test").await.expect("the test database is reachable"))
}

/// An event as the feed hands it out, built without a server.
#[cfg(test)]
#[allow(dead_code, reason = "only an app with policies tests its lanes")]
pub fn test_event(position: i64, subject: &str, ty: &str, payload: Value) -> Event {
    test_event_from(position, subject, ty, payload, "")
}

/// A test event that carries the correlation id of the request it came from.
#[cfg(test)]
#[allow(dead_code, reason = "only an app with policies replays an event")]
pub fn test_event_from(position: i64, subject: &str, ty: &str, payload: Value, correlation_id: &str) -> Event {
    Event {
        position,
        id: position.to_string(),
        subject: subject.to_owned(),
        ty: ty.to_owned(),
        data: json!({ "payload": payload, "nimbusMeta": { "correlationid": correlation_id } }),
        time: DateTime::<Utc>::UNIX_EPOCH,
        playhead: 1,
    }
}

/// Against a real server, only when `STORE_TEST_DATABASE_URL` names one; otherwise each test passes empty.
#[cfg(test)]
mod tests {
    use super::{misconfigured, misconfigured_state, transient, transient_state};

    #[test]
    fn sqlstates_are_classified_like_the_family() {
        for code in ["08000", "08003", "08006", "57P01", "57P02", "57P03", "53300", "40001", "40P01"] {
            assert!(transient_state(code), "{code} is transient");
        }
        // A protocol violation is no outage: a retry sends the same bytes again.
        assert!(!transient_state("08P01"));
        for code in ["28000", "28P01", "3D000", "42P01", "42P07", "42710"] {
            assert!(misconfigured_state(code) && !transient_state(code), "{code} is a configuration error");
        }
        assert!(!misconfigured_state("23505") && !transient_state("23505"), "a unique violation counts");
    }

    #[tokio::test]
    async fn a_server_that_is_not_there_counts_as_unreachable() {
        // Treating every store error as final would halt a subscription on a database restart.
        let error = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_secs(2))
            .connect("postgres://app:app@127.0.0.1:9/app")
            .await
            .unwrap_err();
        assert!(transient(&error), "{error:?}");
        assert!(crate::error::ApiError::from(error).is_transient());
        // A query the server refuses for good must not be retried without limit.
        assert!(!transient(&sqlx::Error::RowNotFound));
        assert!(!transient(&sqlx::Error::ColumnNotFound("x".into())));
        assert!(!misconfigured(&sqlx::Error::RowNotFound));
    }

    // R6-7: a broken connection is an outage; a protocol violation or a TLS failure counts.
    #[test]
    fn a_transport_failure_is_an_outage_but_a_protocol_violation_or_a_tls_failure_counts() {
        use std::io::{Error, ErrorKind};
        for kind in [ErrorKind::ConnectionRefused, ErrorKind::ConnectionReset, ErrorKind::ConnectionAborted, ErrorKind::BrokenPipe, ErrorKind::UnexpectedEof] {
            assert!(transient(&sqlx::Error::Io(Error::from(kind))), "{kind:?}");
        }
        assert!(!transient(&sqlx::Error::Protocol("unexpected message".into())));
        assert!(!transient(&sqlx::Error::Tls("certificate not trusted".into())));
    }

    #[tokio::test]
    async fn a_feed_read_against_a_silent_server_ends_as_an_outage_within_the_deadline() {
        // A server that takes the connection and never answers held the feed for the pool's 30 s wait and more.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("postgres://app:app@{}/app", silent.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = silent.accept().await {
                held.push(socket);
            }
        });
        let pool = sqlx::postgres::PgPoolOptions::new().max_connections(1).connect_lazy(&url).unwrap();
        let started = std::time::Instant::now();
        let failure = super::page(&pool, 0).await.unwrap_err();
        assert!(failure.transient, "{}", failure.message);
        assert!(started.elapsed() < super::READ_DEADLINE + std::time::Duration::from_secs(2), "the read waited {:?}", started.elapsed());
    }
}

#[cfg(test)]
mod live {
    use std::time::Duration;

    use serde::{Deserialize, Serialize};
    use serde_json::Value;

    use super::{APPEND_LOCK, AppendError, DomainEvent, Guard, Precondition, Store, classify, misconfigured, misplaced_indexes, transient, unchanged_since};
    use crate::error::ApiError;

    #[derive(Serialize, Deserialize)]
    #[serde(tag = "type", content = "payload")]
    enum Probe {
        #[serde(rename = "test.probe.hit")]
        Hit { key: String },
    }

    impl DomainEvent for Probe {}

    async fn store() -> Option<Store> {
        let url = std::env::var("STORE_TEST_DATABASE_URL").ok()?;
        Some(Store::connect(&url, "test").await.expect("the test database is reachable"))
    }

    #[test]
    fn a_log_index_over_other_columns_or_without_its_uniqueness_is_not_in_place() {
        let row = |name: &str, unique: bool, using: &str| (name.to_owned(), format!("CREATE {}INDEX {name} ON public.eventstore {using}", if unique { "UNIQUE " } else { "" }));
        let good = vec![row("eventstore_pkey", true, "USING btree (id)"), row("eventstore_subject_playhead", true, "USING btree (subject, playhead)"), row("eventstore_type_idx", false, "USING btree (type, id)")];
        assert!(misplaced_indexes(&good).is_empty());
        let mut other_columns = good.clone();
        other_columns[2] = row("eventstore_type_idx", false, "USING btree (type)");
        assert_eq!(misplaced_indexes(&other_columns), ["eventstore_type_idx"]);
        let mut not_unique = good.clone();
        not_unique[1] = row("eventstore_subject_playhead", false, "USING btree (subject, playhead)");
        assert_eq!(misplaced_indexes(&not_unique), ["eventstore_subject_playhead"]);
    }

    #[tokio::test]
    async fn a_leftover_index_of_the_logs_name_on_another_table_ends_the_boot() {
        let Ok(url) = std::env::var("STORE_TEST_DATABASE_URL") else { return };
        let schema = format!("stale_{}", uuid::Uuid::new_v4().simple());
        let admin = sqlx::PgPool::connect(&url).await.unwrap();
        sqlx::raw_sql(&format!("CREATE SCHEMA {schema}; CREATE TABLE {schema}.other (x INT); CREATE INDEX eventstore_type_idx ON {schema}.other (x);")).execute(&admin).await.unwrap();
        let scoped = format!("{url}{}options=-c%20search_path%3D{schema}", if url.contains('?') { '&' } else { '?' });
        let refused = tokio::time::timeout(Duration::from_secs(10), Store::connect(&scoped, "test")).await.expect("the boot ends, it does not wait");
        sqlx::raw_sql(&format!("DROP SCHEMA {schema} CASCADE")).execute(&admin).await.unwrap();
        assert!(refused.err().is_some_and(|e| e.contains("eventstore_type_idx")));
    }

    #[tokio::test]
    async fn a_leftover_index_of_the_logs_name_over_other_columns_ends_the_boot() {
        let Ok(url) = std::env::var("STORE_TEST_DATABASE_URL") else { return };
        let schema = format!("stale_{}", uuid::Uuid::new_v4().simple());
        let admin = sqlx::PgPool::connect(&url).await.unwrap();
        let leftover = format!("CREATE SCHEMA {schema}; CREATE TABLE {schema}.eventstore (id BIGINT PRIMARY KEY, type TEXT); CREATE INDEX eventstore_type_idx ON {schema}.eventstore (type);");
        sqlx::raw_sql(&leftover).execute(&admin).await.unwrap();
        let scoped = format!("{url}{}options=-c%20search_path%3D{schema}", if url.contains('?') { '&' } else { '?' });
        let refused = tokio::time::timeout(Duration::from_secs(10), Store::connect(&scoped, "test")).await.expect("the boot ends, it does not wait");
        sqlx::raw_sql(&format!("DROP SCHEMA {schema} CASCADE")).execute(&admin).await.unwrap();
        assert!(refused.err().is_some_and(|e| e.contains("eventstore_type_idx")));
    }

    #[tokio::test]
    async fn a_server_that_goes_down_or_asks_for_a_retry_is_an_outage_and_a_refusal_is_not() {
        let Some(store) = store().await else { return };
        // The server raises each state itself, so the driver hands it over as it does in the field.
        let raised = async |state: &str| {
            let raise = format!("DO $$ BEGIN RAISE EXCEPTION 'raised by the test' USING ERRCODE = '{state}'; END $$");
            sqlx::raw_sql(&raise).execute(&store.pool).await.expect_err("the statement raises")
        };
        // Counting one of these as a real failure would halt every subscription on a database restart or a lost race.
        for state in ["08000", "08003", "08006", "40001", "40P01", "57P01", "57P02", "57P03"] {
            let error = raised(state).await;
            assert!(transient(&error) && classify(&error).transient && !misconfigured(&error), "{state}: {error:?}");
        }
        for state in ["23505", "22P02", "42P01", "57014", "28P01", "28000", "3D000"] {
            let error = raised(state).await;
            assert!(!transient(&error) && !classify(&error).transient, "{state}: {error:?}");
        }
        // A configuration error is never transient (D4): the role exits at boot instead of waiting.
        for state in ["28P01", "28000", "3D000", "42P01"] {
            assert!(misconfigured(&raised(state).await), "{state}");
        }
        // A connection the server closed fails in the driver, with no state at all.
        let mut gone = store.pool.acquire().await.unwrap().detach();
        let _ = sqlx::query("SELECT pg_terminate_backend(pg_backend_pid())").execute(&mut gone).await;
        let error = sqlx::query("SELECT 1").execute(&mut gone).await.expect_err("the connection is closed");
        assert!(error.as_database_error().is_none() && transient(&error), "{error:?}");
    }

    /// A TCP hop that holds every forwarded chunk for `delay`, like a database across a network.
    async fn slow_proxy(url: &str, delay: Duration) -> String {
        let rest = &url[url.rfind('@').map_or(url.find("://").unwrap() + 3, |at| at + 1)..];
        let upstream = rest[..rest.find('/').unwrap_or(rest.len())].to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(server) = tokio::net::TcpStream::connect(&upstream).await else { continue };
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                tokio::spawn(pump(client_read, server_write, delay));
                tokio::spawn(pump(server_read, client_write, delay));
            }
        });
        url.replacen(&rest[..rest.find('/').unwrap_or(rest.len())], &format!("127.0.0.1:{port}"), 1)
    }

    async fn pump(mut from: tokio::net::tcp::OwnedReadHalf, mut to: tokio::net::tcp::OwnedWriteHalf, delay: Duration) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut buffer = vec![0u8; 64 * 1024];
        while let Ok(read) = from.read(&mut buffer).await {
            if read == 0 {
                break;
            }
            tokio::time::sleep(delay).await;
            if to.write_all(&buffer[..read]).await.is_err() {
                break;
            }
        }
        let _ = to.shutdown().await;
    }

    fn hit(key: &str) -> Vec<Probe> {
        vec![Probe::Hit { key: key.to_owned() }]
    }

    /// At most one hit per key; the read is slow, so an unlocked check would let both writers in.
    struct OneHit(String);

    impl Guard for OneHit {
        fn select(&self, query: &mut sqlx::QueryBuilder<'static, sqlx::Postgres>) {
            query.push("type = 'test.probe.hit' AND payload ->> 'key' = ").push_bind(self.0.clone());
        }

        fn judge(&self, stored: &[(String, Value)]) -> Result<(), ApiError> {
            std::thread::sleep(Duration::from_millis(200));
            if stored.is_empty() { Ok(()) } else { Err(ApiError::conflict("taken", &[])) }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_writers_at_one_playhead_cannot_both_append() {
        let Some(store) = store().await else { return };
        let subject = format!("/test/{}", uuid::Uuid::new_v4());
        store.append(&subject, &hit("a"), vec![unchanged_since(&subject, None)], "c", None).await.unwrap();
        let token = store.load::<Probe>(&subject).await.unwrap().token;
        // A store that numbered rows without checking the read playhead would accept both.
        let (b, c) = (hit("b"), hit("c"));
        let (a, b) = tokio::join!(
            store.append(&subject, &b, vec![unchanged_since(&subject, token.as_deref())], "c", None),
            store.append(&subject, &c, vec![unchanged_since(&subject, token.as_deref())], "c", None),
        );
        assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
        assert!(matches!(a.err().or(b.err()), Some(AppendError::PreconditionFailed)));
        assert_eq!(store.load::<Probe>(&subject).await.unwrap().token.as_deref(), Some("2"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_boundary_check_and_its_append_share_one_locked_transaction() {
        let Some(store) = store().await else { return };
        let key = uuid::Uuid::new_v4().to_string();
        let (one, two) = (format!("/test/{}", uuid::Uuid::new_v4()), format!("/test/{}", uuid::Uuid::new_v4()));
        let guarded = |subject: &str| vec![unchanged_since(subject, None), Precondition::Guarded(Box::new(OneHit(key.clone())))];
        // A check that ran before the transaction, or without the lock, would see no hit in either writer.
        let events = hit(&key);
        let (a, b) = tokio::join!(store.append(&one, &events, guarded(&one), "c", None), store.append(&two, &events, guarded(&two), "c", None));
        assert_eq!(usize::from(a.is_ok()) + usize::from(b.is_ok()), 1);
        assert!(matches!(a.err().or(b.err()), Some(AppendError::Refused(_))));
    }

    #[tokio::test]
    async fn a_whole_number_comes_back_without_a_fraction() {
        let Some(store) = store().await else { return };
        let subject = format!("/test/{}", uuid::Uuid::new_v4());
        let before = store.head().await.unwrap();
        #[derive(Serialize, Deserialize)]
        #[serde(tag = "type", content = "payload")]
        enum Paid {
            #[serde(rename = "test.probe.paid")]
            Paid { amount: f64, rate: f64 },
        }
        impl DomainEvent for Paid {}
        store.append(&subject, &[Paid::Paid { amount: 250.0, rate: 0.5 }], vec![unchanged_since(&subject, None)], "c", None).await.unwrap();
        let mut feed = store.observe(before).await.unwrap();
        loop {
            let event = futures::StreamExt::next(&mut feed).await.unwrap().unwrap();
            if event.subject() == subject {
                // jsonb keeps the scale, so an unnormalized 250.0 reads back as 250.0, not ESDB's 250.
                let payload = &event.data()["payload"];
                assert_eq!((payload["amount"].to_string().as_str(), payload["rate"].to_string().as_str()), ("250", "0.5"));
                break;
            }
        }
    }

    #[tokio::test]
    async fn more_live_feeds_than_pooled_connections_all_see_a_new_event() {
        let Some(store) = store().await else { return };
        let subject = format!("/test/{}", uuid::Uuid::new_v4());
        let head = store.head().await.unwrap();
        // A feed holds no connection between reads, so three times the feed pool still moves.
        let mut feeds = Vec::new();
        for _ in 0..3 * super::FEED_CONNECTIONS {
            feeds.push(store.observe(head.clone()).await.unwrap());
        }
        store.append(&subject, &[Probe::Hit { key: "k".into() }], Vec::new(), "c", None).await.unwrap();
        for mut feed in feeds {
            let seen = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if futures::StreamExt::next(&mut feed).await.unwrap().unwrap().subject() == subject {
                        break;
                    }
                }
            });
            seen.await.expect("a feed waited for a connection another feed held");
        }
    }

    #[tokio::test]
    async fn a_feed_resumes_after_its_cursor_in_global_order() {
        let Some(store) = store().await else { return };
        let subject = format!("/test/{}", uuid::Uuid::new_v4());
        let before = store.head().await.unwrap();
        store.append(&subject, &hit("x"), vec![unchanged_since(&subject, None)], "c", None).await.unwrap();
        store.append(&subject, &hit("y"), vec![unchanged_since(&subject, Some("1"))], "c", None).await.unwrap();
        let mut feed = store.observe(before).await.unwrap();
        let mut seen = Vec::new();
        while seen.len() < 2 {
            let event = futures::StreamExt::next(&mut feed).await.unwrap().unwrap();
            if event.subject() == subject {
                seen.push(event.data()["payload"]["key"].as_str().unwrap_or_default().to_owned());
            }
        }
        assert_eq!(seen, ["x", "y"]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn sixteen_writers_append_at_least_100_times_a_second_over_a_slow_network() {
        let Ok(url) = std::env::var("STORE_TEST_DATABASE_URL") else { return };
        let proxied = slow_proxy(&url, Duration::from_millis(5)).await;
        // Measure the round trips, not the disk: a busy host's fsync would stall either design alike.
        let separator = if proxied.contains('?') { '&' } else { '?' };
        let store = Store::connect(&format!("{proxied}{separator}options=-c%20synchronous_commit%3Doff"), "test").await.unwrap();
        // A client-driven transaction holds the append lock over ~5 round trips: about 20 appends/s here.
        let started = std::time::Instant::now();
        let writers = (0..16).map(|_| {
            let store = store.clone();
            tokio::spawn(async move {
                for _ in 0..50 {
                    let subject = format!("/test/{}", uuid::Uuid::new_v4());
                    store.append(&subject, &hit("w"), vec![unchanged_since(&subject, None)], "c", None).await.unwrap();
                }
            })
        });
        for writer in writers.collect::<Vec<_>>() {
            writer.await.unwrap();
        }
        let rate = 800.0 / started.elapsed().as_secs_f64();
        assert!(rate >= 100.0, "{rate:.0} appends/s");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_append_sees_a_commit_that_landed_while_it_waited_for_the_lock() {
        let Some(store) = store().await else { return };
        let (checked, target) = (format!("/test/{}", uuid::Uuid::new_v4()), format!("/test/{}", uuid::Uuid::new_v4()));
        let mut blocker = store.pool.begin().await.unwrap();
        sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(APPEND_LOCK).execute(&mut *blocker).await.unwrap();
        sqlx::query("INSERT INTO eventstore (subject, playhead, type, source, correlation_id, payload) VALUES ($1, 1, 'test.probe.hit', 'test', 'c', '{}')")
            .bind(&checked)
            .execute(&mut *blocker)
            .await
            .unwrap();
        let waiting = {
            let (store, checked, target) = (store.clone(), checked.clone(), target.clone());
            tokio::spawn(async move { store.append(&target, &hit("late"), vec![unchanged_since(&checked, None)], "c", None).await })
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        blocker.commit().await.unwrap();
        // One statement whose snapshot predates the lock (a single CTE) would still see `checked` pristine.
        assert!(matches!(waiting.await.unwrap(), Err(AppendError::PreconditionFailed)));
        assert_eq!(store.load::<Probe>(&target).await.unwrap().token, None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_listener_and_the_feeds_leave_the_request_pool_whole() {
        let Some(store) = store().await else { return };
        let _feed = store.observe(None).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        // A listener connected through the pool keeps one of its 10 connections for good.
        let acquires = (0..super::PG_POOL).map(|_| store.pool.acquire());
        let held = tokio::time::timeout(Duration::from_secs(5), futures::future::try_join_all(acquires)).await;
        assert!(matches!(held, Ok(Ok(ref connections)) if connections.len() == super::PG_POOL as usize));
    }

    /// A TCP hop to the real server that stops passing bytes (both ways) once `frozen` is set.
    async fn freezable_proxy(url: &str, frozen: std::sync::Arc<std::sync::atomic::AtomicBool>) -> String {
        let rest = &url[url.rfind('@').map_or(url.find("://").unwrap() + 3, |at| at + 1)..];
        let upstream = rest[..rest.find('/').unwrap_or(rest.len())].to_owned();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(server) = tokio::net::TcpStream::connect(&upstream).await else { continue };
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                tokio::spawn(freezable_pump(client_read, server_write, frozen.clone()));
                tokio::spawn(freezable_pump(server_read, client_write, frozen.clone()));
            }
        });
        url.replacen(&rest[..rest.find('/').unwrap_or(rest.len())], &format!("127.0.0.1:{port}"), 1)
    }

    async fn freezable_pump(mut from: tokio::net::tcp::OwnedReadHalf, mut to: tokio::net::tcp::OwnedWriteHalf, frozen: std::sync::Arc<std::sync::atomic::AtomicBool>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut buffer = vec![0u8; 64 * 1024];
        while let Ok(read) = from.read(&mut buffer).await {
            if read == 0 {
                break;
            }
            while frozen.load(std::sync::atomic::Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            if to.write_all(&buffer[..read]).await.is_err() {
                break;
            }
        }
    }

    /// Every store call against a server that stops answering mid-connection fails transient within
    /// its deadline (reads 10 s, the append with its boundary check 20 s), never hangs.
    #[tokio::test]
    async fn every_call_against_a_silent_store_fails_transient_within_its_deadline() {
        let Ok(url) = std::env::var("STORE_TEST_DATABASE_URL") else { return };
        let frozen = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let store = Store::connect(&freezable_proxy(&url, frozen.clone()).await, "test").await.unwrap();
        frozen.store(true, std::sync::atomic::Ordering::SeqCst);
        let bound = |deadline: Duration| deadline + Duration::from_secs(3);
        let read = |r: Result<(), sqlx::Error>| r.map_err(|e| transient(&e));
        let started = std::time::Instant::now();
        let (load, exists, head, recent, plain, guarded) = tokio::join!(
            tokio::time::timeout(bound(super::READ_DEADLINE), async { read(store.load::<Probe>("/silent/1").await.map(|_| ())) }),
            tokio::time::timeout(bound(super::READ_DEADLINE), async { read(store.exists("/silent/1").await.map(|_| ())) }),
            tokio::time::timeout(bound(super::READ_DEADLINE), async { store.head().await.map(|_| ()).map_err(|_| true) }),
            tokio::time::timeout(bound(super::READ_DEADLINE), async { read(store.recent(5).await.map(|_| ())) }),
            tokio::time::timeout(bound(super::WRITE_DEADLINE), async { store.append("/silent/2", &hit("a"), vec![], "c", None).await }),
            tokio::time::timeout(bound(super::WRITE_DEADLINE), async { store.append("/silent/3", &hit("b"), vec![Precondition::Guarded(Box::new(OneHit("b".into())))], "c", None).await }),
        );
        for (name, answer) in [("load", load), ("exists", exists), ("head", head), ("recent", recent)] {
            assert_eq!(answer.unwrap_or_else(|_| panic!("{name} hung past its deadline")), Err(true), "{name} fails transient");
        }
        for (name, answer) in [("append", plain), ("guarded append", guarded)] {
            match answer.unwrap_or_else(|_| panic!("{name} hung past its deadline")) {
                Err(AppendError::Store(error)) => assert!(transient(&error), "{name}: {error}"),
                other => panic!("{name}: {other:?}"),
            }
        }
        assert!(started.elapsed() < bound(super::WRITE_DEADLINE), "{:?}", started.elapsed());
    }

    /// 64 appends at once share group commits of at most 32 (one transaction each), and the one
    /// whose precondition fails is refused alone: the others in its batch land.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn group_commit_batches_appends_one_transaction_at_a_time() {
        let Some(store) = store().await else { return };
        let run = uuid::Uuid::new_v4().simple().to_string();
        let subject = |n: usize| format!("/gc/{run}/{n}");
        let taken = subject(0);
        store.append(&taken, &hit("x"), vec![], "c", None).await.unwrap();
        let mut listener = sqlx::postgres::PgListener::connect(&std::env::var("STORE_TEST_DATABASE_URL").unwrap()).await.unwrap();
        listener.listen("eventstore").await.unwrap();
        let events = hit("a");
        let appends = (1..=64).map(|n| {
            let (store, subject, events) = (store.clone(), if n == 7 { taken.clone() } else { subject(n) }, &events);
            async move { store.append(&subject, events, vec![unchanged_since(&subject, None)], "c", None).await }
        });
        let results = futures::future::join_all(appends).await;
        assert!(matches!(results[6], Err(AppendError::PreconditionFailed)), "{:?}", results[6]);
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 63, "the others in its batch land");
        // A transaction notifies once per payload, so the notifications of this store count its commits.
        let mut commits = 0;
        while let Ok(Ok(notification)) = tokio::time::timeout(Duration::from_millis(500), listener.recv()).await {
            commits += usize::from(notification.payload() == &*store.origin);
        }
        assert!((2..63).contains(&commits), "63 appends share 2 or more group commits of at most APPEND_BATCH, saw {commits} commits");
    }
}
