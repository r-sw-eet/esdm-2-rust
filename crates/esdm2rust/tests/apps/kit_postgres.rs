//! What the tests know of an app on PostgreSQL.

use crate::Settings;
use crate::kit::{Container, env};

pub async fn event_store(name: &str) -> (String, String, Option<Container>) {
    let url = env("ESDM_IT_POSTGRES_URL");
    let admin = sqlx::PgPool::connect(&url).await.expect("PostgreSQL");
    sqlx::raw_sql(&format!("CREATE DATABASE {name}")).execute(&admin).await.expect("a database");
    let (head, _) = url.rsplit_once('/').expect("a database in the URL");
    (format!("{head}/{name}"), String::new(), None)
}

pub fn settings(url: String, _: String, mongo_url: String, mongo_db: String) -> Settings {
    Settings { database_url: url, source: "https://it".to_owned(), mongo_url, mongo_db }
}

/// Where the event store of the settings listens.
pub fn event_store_url(settings: &mut Settings) -> &mut String {
    &mut settings.database_url
}

/// The variables the app reads the settings from.
pub fn env_of(settings: &Settings) -> Vec<(&'static str, String)> {
    vec![("DATABASE_URL", settings.database_url.clone()), ("EVENT_SOURCE", settings.source.clone()), ("MONGO_URL", settings.mongo_url.clone()), ("MONGO_DB", settings.mongo_db.clone())]
}

/// What the app makes of the driver's error for a failure of the vectors; nothing for one that only the other store has.
pub async fn store_failure(input: &serde_json::Value) -> Option<crate::failure::Failure> {
    use std::io::ErrorKind;
    let io = |kind: ErrorKind| sqlx::Error::Io(kind.into());
    let error = match (input["source"].as_str()?, input["sqlstate"].as_str(), input["failure"].as_str()) {
        ("postgresql", Some(state), _) => crate::store::server_error(state),
        ("pool", ..) if input["store"] == "postgresql" => sqlx::Error::PoolTimedOut,
        ("transport", _, Some("connection-refused")) => io(ErrorKind::ConnectionRefused),
        ("transport", _, Some("connection-reset")) => io(ErrorKind::ConnectionReset),
        ("transport", _, Some("broken-pipe")) => io(ErrorKind::BrokenPipe),
        ("transport", _, Some("closed-by-peer" | "body-ends-early" | "tls-closed-by-peer")) => io(ErrorKind::UnexpectedEof),
        ("transport", _, Some("timeout")) => io(ErrorKind::TimedOut),
        ("transport", _, Some("malformed-http")) => sqlx::Error::Protocol("not PostgreSQL at all".to_owned()),
        ("transport", _, Some(tls)) => sqlx::Error::Tls(tls.into()),
        _ => return None,
    };
    Some(crate::failure::Failure::of(&error))
}

/// The driver's error for this SQLSTATE, on the store that has one.
pub fn server_error(state: &str) -> Option<Box<dyn std::error::Error + Send + Sync>> {
    Some(Box::new(crate::store::server_error(state)))
}

/// The app on a store whose feed the server refuses until `reads_again`.
pub async fn refusing_reads(app: &crate::kit::App) -> crate::AppState {
    let pool = sqlx::PgPool::connect(&app.settings.database_url).await.expect("PostgreSQL");
    // A type the app does not read: an error that is neither an outage nor a setting.
    sqlx::raw_sql("ALTER TABLE eventstore ALTER COLUMN playhead TYPE text").execute(&pool).await.expect("another type");
    app.state.clone()
}

pub async fn reads_again(app: &crate::kit::App) -> crate::AppState {
    let pool = sqlx::PgPool::connect(&app.settings.database_url).await.expect("PostgreSQL");
    sqlx::raw_sql("ALTER TABLE eventstore ALTER COLUMN playhead TYPE bigint USING playhead::bigint").execute(&pool).await.expect("the type back");
    // A connection keeps the plans it made for the other type.
    crate::stores(&app.settings).await.expect("the stores")
}

/// The app with one connection in each pool.
pub async fn small(settings: &Settings) -> crate::AppState {
    let store = crate::store::Store::sized(&settings.database_url, "https://it", 1, 1).expect("a store");
    crate::kit::one_connection(store, settings).await
}

/// An event as the feed gives it, without a log behind it.
pub fn event_at(position: i64, ty: &str, subject: &str, payload: serde_json::Value) -> crate::store::Event {
    crate::store::Event::at(position, ty, subject, payload)
}

/// The constants that apply to this store.
pub fn constants() {
    use crate::store::{self, APPEND_BATCH, APPEND_LOCK, FEED_CONNECTIONS, FEED_PAGE, FEED_PAGE_BYTES, PG_POOL, SCHEMA_LOCK, VERIFY_PAGE};
    let times = [store::READ_DEADLINE, store::WRITE_DEADLINE, store::PG_CONNECT_TIMEOUT, store::POLL, store::SCHEMA_LOCK_TIMEOUT, store::IDLE_TRANSACTION];
    assert_eq!(times.map(|t| t.as_millis()), [10_000, 20_000, 5_000, 2_000, 2_000, 5_000]);
    assert_eq!(FEED_PAGE_BYTES, 8_388_608);
    assert_eq!((FEED_PAGE, APPEND_BATCH, APPEND_LOCK, SCHEMA_LOCK, VERIFY_PAGE, PG_POOL, FEED_CONNECTIONS), (100, 32, 4711, 4712, 5_000, 10, 3));
}

pub async fn sources(app: &crate::kit::App) -> Vec<String> {
    let pool = sqlx::PgPool::connect(&app.settings.database_url).await.expect("a connection");
    sqlx::query_scalar("SELECT source FROM eventstore ORDER BY id DESC LIMIT 10").fetch_all(&pool).await.expect("the events")
}

pub async fn hash_of(app: &crate::kit::App, position: i64) -> String {
    let pool = sqlx::PgPool::connect(&app.settings.database_url).await.expect("a connection");
    sqlx::query_scalar("SELECT hash FROM eventstore WHERE id = $1").bind(position).fetch_one(&pool).await.expect("a hash")
}

/// The event store as a backup from before the second event.
pub async fn restored(app: &crate::kit::App, _: &crate::kit::Proxy) -> Option<Container> {
    let pool = sqlx::PgPool::connect(&app.settings.database_url).await.expect("a connection");
    sqlx::query("DELETE FROM eventstore WHERE id > 1").execute(&pool).await.expect("fewer events");
    None
}

/// The store with events of these types, each with a text of so many characters on a subject of its own.
pub async fn with_large(app: &crate::kit::App, types: &[(&str, Vec<usize>)]) -> crate::store::Store {
    for (ty, sizes) in types {
        for (n, size) in sizes.iter().enumerate() {
            let large = crate::kit::fact(ty, serde_json::json!({ "text": "x".repeat(*size) }));
            crate::kit::store_fact(&app.state.store, &format!("/{ty}/{n}"), large, Vec::new()).await.expect("stored");
        }
    }
    app.state.store.clone()
}

pub const SESSIONS: &str = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND application_name <> 'test' AND backend_type = 'client backend'";

/// Connections of the test itself, which `SESSIONS` leaves out.
pub async fn beside(settings: &Settings) -> sqlx::PgPool {
    let options: sqlx::postgres::PgConnectOptions = settings.database_url.parse().expect("a URL");
    sqlx::postgres::PgPoolOptions::new().connect_with(options.application_name("test")).await.expect("PostgreSQL")
}

pub async fn count(pool: &sqlx::PgPool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.expect("a count")
}

pub async fn locked(settings: &Settings) -> sqlx::PgConnection {
    let options: sqlx::postgres::PgConnectOptions = settings.database_url.parse().expect("a URL");
    let mut holding = <sqlx::PgConnection as sqlx::Connection>::connect_with(&options.application_name("test")).await.expect("PostgreSQL");
    sqlx::raw_sql("BEGIN; LOCK TABLE eventstore IN ACCESS EXCLUSIVE MODE").execute(&mut holding).await.expect("the lock");
    holding
}
