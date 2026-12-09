//! The connections to PostgreSQL: how many there are, when one is given up, and what the server does with it.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::StreamExt;
use serde_json::json;
use sqlx::{Connection, PgConnection};

use crate::Settings;
use crate::failure::Failure;
use crate::feeds::Follower;
use crate::kit::{App, Container, Fact, Proxy, eventually, fact, judged, ran, recorded, store_fact};
use crate::kit_store::{SESSIONS, beside, count, locked};
use crate::store::{AppendError, Precondition, Store, classify};

const WAITING: &str = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND application_name <> 'test' AND wait_event_type = 'Lock'";

async fn put(store: &Store, subject: &str) -> Result<(), Failure> {
    match store_fact(store, subject, fact("test.row.a", json!({ "a": 1 })), Vec::new()).await {
        Err(AppendError::Store(error)) => Err(classify(&error)),
        other => {
            other.expect("stored");
            Ok(())
        }
    }
}

async fn read(store: &Store, subject: &str) -> Result<usize, Failure> {
    store.load::<Fact>(subject).await.map(|l| l.events.len()).map_err(|e| classify(&e))
}

async fn proxied() -> (App, Proxy, App) {
    let app = App::starting().await;
    let (proxy, url) = Proxy::before(&app.settings.database_url).await;
    let behind = App::on(Settings { database_url: url, ..app.settings.clone() }, None).await;
    (app, proxy, behind)
}

// blueprint-test: R11-5.silent-connections-are-replaced
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_connections_are_replaced() {
    let (app, proxy, behind) = proxied().await;
    let feeds = futures::future::join_all((0..4).map(|n| {
        let (store, db) = (behind.state.store.clone(), app.state.db.clone());
        async move { Follower::named(&format!("rows{n}_1"), &store, &db).await }
    }))
    .await;
    put(&behind.state.store, "/row/1").await.expect("stored");
    for feed in &feeds {
        feed.until("running", Some(1)).await;
    }
    futures::future::join_all((0..60).map(|_| read(&behind.state.store, "/row/1"))).await;
    proxy.freeze();
    put(&app.state.store, "/row/2").await.expect("stored");
    let from = Instant::now();
    for feed in &feeds {
        eventually("event 2", || async { feed.seen() == [1, 2] }).await;
    }
    assert!(from.elapsed() < Duration::from_secs(20), "{:?}", from.elapsed());
    assert!(feeds.iter().all(|f| f.shown().iter().all(|(state, attempts)| state != "halted" && *attempts == 0)));
}

// blueprint-test: R11-5.read-only-server-is-left
#[tokio::test]
async fn read_only_server_is_left() {
    let app = App::starting().await;
    let store = &app.state.store;
    put(store, "/row/0").await.expect("stored");
    let test = beside(&app.settings).await;
    let database: String = sqlx::query_scalar("SELECT current_database()").fetch_one(&test).await.expect("a name");
    let others = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND application_name <> 'test'";
    sqlx::raw_sql(&format!("ALTER DATABASE {database} SET default_transaction_read_only = on")).execute(&test).await.expect("read only");
    sqlx::raw_sql(others).execute(&test).await.expect("no connections");
    for n in 1..=4 {
        assert_eq!(judged(put(store, &format!("/row/{n}"))).await.0, "transient", "append {n}");
    }
    sqlx::raw_sql(&format!("SET default_transaction_read_only = off; ALTER DATABASE {database} RESET default_transaction_read_only")).execute(&mut *test.acquire().await.expect("a connection")).await.expect("writable");
    let from = Instant::now();
    while judged(put(store, "/row/5")).await.0 != "ok" {
        assert!(from.elapsed() < Duration::from_secs(60), "no append for 60 s");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    put(store, "/row/6").await.expect("stored");
}

// blueprint-test: R11-5.server-ends-what-was-given-up
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_ends_what_was_given_up() {
    let app = App::starting().await;
    let test = beside(&app.settings).await;
    let mut holding = locked(&app.settings).await;
    let (load, append) = tokio::join!(judged(read(&app.state.store, "/row/1")), judged(put(&app.state.store, "/row/1")));
    assert!(load.0 == "transient" && (9.9..19.0).contains(&load.1.as_secs_f64()), "the load: {load:?}");
    assert!(append.0 == "transient" && (19.9..35.0).contains(&append.1.as_secs_f64()), "the append: {append:?}");
    let from = Instant::now();
    while count(&test, WAITING).await > 0 {
        assert!(from.elapsed() < Duration::from_secs(10), "a session still waits");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    sqlx::raw_sql("ROLLBACK").execute(&mut holding).await.expect("no lock");
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(count(&test, "SELECT count(*) FROM eventstore").await, 0);
    put(&app.state.store, "/row/1").await.expect("stored");
}

// blueprint-test: R11-5.replaced-connections-do-not-pile-up
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replaced_connections_do_not_pile_up() {
    let (app, proxy, behind) = proxied().await;
    let test = beside(&app.settings).await;
    put(&app.state.store, "/row/1").await.expect("stored");
    let (done, stop) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicBool::new(false)));
    let callers: Vec<_> = (0..60)
        .map(|_| {
            let (store, done, stop) = (behind.state.store.clone(), done.clone(), stop.clone());
            tokio::spawn(async move {
                while !stop.load(Ordering::SeqCst) {
                    if read(&store, "/row/1").await.is_ok() {
                        done.fetch_add(1, Ordering::SeqCst);
                    }
                }
            })
        })
        .collect();
    for round in 1..=5 {
        eventually("loads", || async { done.load(Ordering::SeqCst) > 0 }).await;
        proxy.freeze();
        tokio::time::sleep(Duration::from_millis(50)).await;
        done.store(0, Ordering::SeqCst);
        let from = Instant::now();
        while done.load(Ordering::SeqCst) == 0 {
            assert!(from.elapsed() < Duration::from_secs(30), "no load in round {round}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        proxy.drop_frozen();
    }
    stop.store(true, Ordering::SeqCst);
    for caller in callers {
        caller.await.expect("a caller");
    }
    drop(app.state);
    tokio::time::sleep(Duration::from_secs(30)).await;
    let held = count(&test, SESSIONS).await;
    assert!(held <= 10, "{held} sessions");
}

// blueprint-test: R11-5.long-schema-change-is-completed
#[tokio::test]
#[ignore = "full tier"]
async fn long_schema_change_is_completed() {
    let app = App::starting().await;
    for n in 1..=3 {
        put(&app.state.store, &format!("/row/{n}")).await.expect("stored");
    }
    let test = beside(&app.settings).await;
    let index: String = sqlx::query_scalar("SELECT indexname::text FROM pg_indexes WHERE tablename = 'eventstore' AND indexdef NOT LIKE '%UNIQUE%' LIMIT 1").fetch_one(&test).await.expect("an index");
    let slow = format!(
        "DROP INDEX {index};
         CREATE FUNCTION slow() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(25); END $$;
         CREATE EVENT TRIGGER slow ON ddl_command_end EXECUTE FUNCTION slow()"
    );
    sqlx::raw_sql(&slow).execute(&test).await.expect("a slow server");
    let state = crate::stores(&app.settings).await.expect("the stores");
    tokio::time::timeout(Duration::from_secs(120), crate::app::probe_stores(&state, &app.settings.mongo_url)).await.expect("up within 120 s").expect("a boot");
    assert_eq!(count(&test, &format!("SELECT count(*) FROM pg_indexes WHERE indexname = '{index}'")).await, 1);
}

// blueprint-test: R11-8.other-isolation-default-of-the-database
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_isolation_default_of_the_database() {
    let app = App::starting().await;
    let test = beside(&app.settings).await;
    let database: String = sqlx::query_scalar("SELECT current_database()").fetch_one(&test).await.expect("a name");
    sqlx::raw_sql(&format!("ALTER DATABASE {database} SET default_transaction_isolation = 'repeatable read'")).execute(&test).await.expect("another default");
    let runs = (0..2).map(|who| {
        let store = Store::at(&app.settings.database_url, "https://it").expect("a store");
        tokio::spawn(async move {
            let mut passed = 0;
            for n in 0..150 {
                put(&store, &format!("/own/{who}-{n}")).await.expect("its own subject");
                let shared = format!("/shared/{n}");
                let new = vec![Precondition::Playhead(shared.clone(), 0)];
                match store_fact(&store, &shared, fact("test.row.a", json!({})), new).await {
                    Ok(()) => passed += 1,
                    Err(AppendError::PreconditionFailed(_)) => {}
                    Err(other) => panic!("{shared}: {other:?}"),
                }
            }
            passed
        })
    });
    let passed: i64 = futures::future::join_all(runs).await.into_iter().map(|run| run.expect("a run")).sum();
    assert_eq!((passed, count(&test, "SELECT count(*) FROM eventstore WHERE subject LIKE '/shared/%'").await), (150, 150));
    assert_eq!(crate::kit::ops(&app.settings, &["verify"]).await.code, 0);
}

// blueprint-test: R10-22.added-column-disturbs-no-running-app
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn added_column_disturbs_no_running_app() {
    let log = recorded();
    let app = App::starting().await;
    let store = &app.state.store;
    let feed = Follower::start(store, &app.state.db).await;
    put(store, "/row/1").await.expect("stored");
    feed.until("running", Some(1)).await;
    let often = async || futures::future::join_all((0..60).map(|_| read(store, "/row/1"))).await;
    for _ in 0..5 {
        often().await;
    }
    store.verify().await.expect("a report");
    sqlx::raw_sql("ALTER TABLE eventstore ADD COLUMN later text").execute(&beside(&app.settings).await).await.expect("a column");
    assert!(often().await.iter().all(|read| matches!(read, Ok(1))));
    put(store, "/row/2").await.expect("stored");
    feed.until("running", Some(2)).await;
    futures::future::join_all((0..9).map(|_| store.verify())).await.into_iter().for_each(|report| assert!(report.expect("a report").intact));
    assert!(!log.lines().iter().any(|l| l.contains(" WARN ") || l.contains(" ERROR ")), "{:?}", log.lines());
}

// blueprint-test: R11-21.feed-page-ends-at-its-size
#[tokio::test]
async fn feed_page_ends_at_its_size() {
    let app = App::starting().await;
    let test = beside(&app.settings).await;
    for (n, mib) in [9, 5, 5, 5, 0].into_iter().enumerate() {
        store_fact(&app.state.store, &format!("/row/{n}/"), fact("test.row.a", json!({ "a": "x".repeat(mib * 1_048_576) })), Vec::new()).await.expect("stored");
    }
    let mut feed = app.state.store.observe(None).await.expect("a feed");
    let mut seen = Vec::new();
    for position in 1..=5_i64 {
        let event = tokio::time::timeout(Duration::from_secs(10), feed.next()).await.expect("an event").expect("a feed").expect("an event");
        seen.push((event.id().to_owned(), event.subject().matches('+').count()));
        sqlx::query("UPDATE eventstore SET subject = subject || '+' WHERE id > $1").bind(position).execute(&test).await.expect("a mark");
    }
    let want = [("1", 0), ("2", 1), ("3", 1), ("4", 3), ("5", 3)];
    assert_eq!(seen, want.map(|(id, marks)| (id.to_owned(), marks)));
}

// blueprint-test: R11-23.empty-password-ends-the-app
#[tokio::test]
async fn empty_password_ends_the_app() {
    let (_container, address) = Container::open_postgres().await;
    let (elsewhere, _) = crate::kit::fresh().await;
    let trusted = Settings { database_url: format!("postgres://app:any@{address}/app"), ..elsewhere };
    eventually("PostgreSQL answers", || async { PgConnection::connect(&trusted.database_url).await.is_ok() }).await;
    App::on(trusted.clone(), None).await;
    let (proxy, url) = Proxy::before(&trusted.database_url).await;
    let empty = Settings { database_url: url.replace(":any@", ":@"), ..trusted };
    for role in ["api", "worker"] {
        let port = crate::kit::free_port().to_string();
        let env = [("APP_ROLE", role), ("HTTP_PORT", port.as_str())];
        let ended = tokio::time::timeout(Duration::from_secs(20), ran(&empty, &[], &env)).await.expect("the app ends");
        assert_eq!(ended.code, 78, "{role}: {}", ended.err);
        assert!(ended.err.contains("eventStore") && ended.err.contains("password"), "{role}: {}", ended.err);
    }
    assert_eq!(proxy.connections(), 0);
}
