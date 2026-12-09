use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use serde_json::{Map, json};
use sqlx::PgPool;

use crate::Settings;
use crate::failure::{Failure, pauses};
use crate::feeds::Follower;
use crate::kit::{Act, App, Fact, Proxy, eventually, fact, judged, store_fact};
use crate::postgres_chain::sql;
use crate::store::{APPEND_LOCK, AppendError, Clause, FEED_CONNECTIONS, PG_POOL, Store, classify, unchanged_since};

async fn put(store: &Store, subject: &str) -> Result<(), Failure> {
    match store_fact(store, subject, fact("test.row.a", json!({ "a": 1 })), Vec::new()).await {
        Err(AppendError::Store(error)) => Err(classify(&error)),
        other => {
            other.expect("stored");
            Ok(())
        }
    }
}

/// An app whose event store is behind a proxy.
async fn proxied() -> (App, Proxy) {
    let app = App::starting().await;
    let (proxy, url) = Proxy::before(&app.settings.database_url).await;
    (App::on(Settings { database_url: url, ..app.settings.clone() }, None).await, proxy)
}

const CALLS: [&str; 8] = ["feed", "load", "head", "boundary", "append", "recent", "probe", "verify"];

/// One call of the store, and the positions it read.
async fn call(store: &Store, name: &str, subject: &str) -> Result<Vec<i64>, Failure> {
    let of = |events: Vec<Fact>| (1..=events.len() as i64).collect();
    match name {
        "feed" => {
            let mut feed = store.observe(None).await?;
            let mut seen = Vec::new();
            while let Ok(Some(event)) = tokio::time::timeout(Duration::from_millis(300), feed.next()).await {
                seen.push(crate::projection::place(&event?).0);
            }
            Ok(seen)
        }
        "load" => store.load::<Fact>("/row/1").await.map(|l| of(l.events)).map_err(|e| classify(&e)),
        "head" => store.head().await.map(|h| h.into_iter().collect()),
        "boundary" => store.query(&[Clause { ty: "test.row.a", data: Map::from_iter([("a".to_owned(), json!(1))]) }]).await.map(|e| (1..=e.len() as i64).collect()).map_err(|e| classify(&e)),
        "append" => put(store, subject).await.map(|()| Vec::new()),
        "recent" => store.recent(3).await.map(|e| e.iter().rev().map(|(e, _)| crate::projection::place(e).0).collect()).map_err(|e| classify(&e)),
        "probe" => store.check().await.map(|()| Vec::new()),
        _ => store.verify().await.map(|chain| vec![chain.checked]),
    }
}

// blueprint-test: S4.silent-postgres-ends-the-call
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_postgres_ends_the_call() {
    let (app, proxy) = proxied().await;
    let store = &app.state.store;
    put(store, "/row/1").await.expect("stored");
    for name in CALLS {
        call(store, name, "/row/2").await.expect(name);
    }
    // Every later call finds an open connection: a new one would end at the shorter bound of the handshake.
    for head in futures::future::join_all((0..40).map(|_| store.head())).await {
        head.expect("a head");
    }
    call(store, "feed", "").await.expect("the feeds' connection");
    call(store, "append", "/row/3").await.expect("the queue's connection");
    futures::future::join_all((0..40).map(|_| store.head())).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    proxy.hold();
    let silent = futures::future::join_all(CALLS.map(|name| async move { (name, judged(call(store, name, "/row/4")).await) })).await;
    proxy.open();
    for (name, (kind, took)) in silent {
        let most = if name == "append" { 22.0 } else { 12.0 };
        assert!(kind == "transient" && (9.9..=most).contains(&took.as_secs_f64()), "{name}: {kind} after {took:?}");
    }
    for name in CALLS {
        assert_eq!(judged(call(store, name, "/row/5")).await.0, "ok", "{name}");
    }
}

// blueprint-test: S4.silent-postgres-ends-the-schema-change
#[tokio::test]
async fn silent_postgres_ends_the_schema_change() {
    let (settings, _) = crate::kit::fresh().await;
    let (proxy, url) = Proxy::before(&settings.database_url).await;
    let settings = Settings { database_url: url, ..settings };
    let store = Store::at(&settings.database_url, "https://it").expect("a store");
    proxy.rule(|app, bytes| if app && bytes.windows(12).any(|w| w == b"CREATE TABLE") { Act::Hold } else { Act::Pass });
    let (kind, took) = judged(store.prepare()).await;
    assert!(kind == "transient" && (19.9..=22.0).contains(&took.as_secs_f64()), "{kind} after {took:?}");
    proxy.no_rule();
    proxy.open();
    let app = App::on(settings, None).await;
    put(&app.state.store, "/row/1").await.expect("stored");
    assert_eq!(app.events().await.len(), 1);
}

// blueprint-test: S3-store.lost-answer-is-not-sent-again
#[tokio::test]
async fn lost_answer_is_not_sent_again() {
    let (app, proxy) = proxied().await;
    let store = &app.state.store;
    put(store, "/row/0").await.expect("stored");
    let broken = Arc::new(AtomicUsize::new(0));
    let hits = broken.clone();
    // Only the answer to a batch of two names two results.
    proxy.rule(move |app, bytes| match !app && bytes.windows(10).any(|w| w == b"null, null") {
        true => {
            hits.fetch_add(1, Ordering::SeqCst);
            Act::Break(0)
        }
        false => Act::Pass,
    });
    let behind = |n: u8| async move { judged(put(store, &format!("/row/{n}"))).await.0 };
    // The first append waits for the lock alone, so the other two share the next batch.
    let pool = sql(&app.settings).await;
    let mut holding = pool.begin().await.expect("a transaction");
    sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(APPEND_LOCK).execute(&mut *holding).await.expect("the lock");
    let release = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        holding.rollback().await.expect("the lock is free");
    };
    let late = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        tokio::join!(behind(2), behind(3))
    };
    let (first, others, ()) = tokio::join!(behind(1), late, release);
    assert_eq!((first, others), ("ok", ("transient", "transient")));
    assert_eq!(broken.load(Ordering::SeqCst), 1);
    put(store, "/row/4").await.expect("stored");
    let mut subjects: Vec<String> = app.events().await.into_iter().map(|e| e.subject).collect();
    subjects.sort();
    assert_eq!(subjects, ["/row/0", "/row/1", "/row/2", "/row/3", "/row/4"]);
}

/// Where the second row of a PostgreSQL answer ends, when a third one follows in the same bytes.
fn after_second_row(bytes: &[u8]) -> Option<usize> {
    let (mut at, mut rows) = (0, 0);
    let mut end = 0;
    while at + 5 <= bytes.len() {
        let next = at + 1 + u32::from_be_bytes(bytes[at + 1..at + 5].try_into().expect("a length")) as usize;
        if bytes[at] == b'D' {
            if rows == 2 {
                return Some(end);
            }
            rows += 1;
            end = next;
        }
        at = next;
    }
    None
}

// blueprint-test: S3-store.answer-after-a-broken-one-is-whole
#[tokio::test]
async fn answer_after_a_broken_one_is_whole() {
    let (app, proxy) = proxied().await;
    let store = &app.state.store;
    for _ in 0..3 {
        put(store, "/row/1").await.expect("stored");
    }
    let whole = [("load", vec![1, 2, 3]), ("feed", vec![1, 2, 3]), ("boundary", vec![1, 2, 3]), ("recent", vec![1, 2, 3]), ("head", vec![3]), ("append", vec![])];
    for (name, want) in whole {
        let armed = Arc::new(AtomicUsize::new(1));
        let left = armed.clone();
        proxy.rule(move |app, bytes| match if app { None } else { after_second_row(bytes) } {
            Some(end) if left.swap(0, Ordering::SeqCst) == 1 => Act::Break(end),
            _ => Act::Pass,
        });
        let broken = if name == "feed" { "feed" } else { "load" };
        assert_eq!(judged(call(store, broken, "")).await.0, "transient", "before {name}");
        assert_eq!(armed.load(Ordering::SeqCst), 0, "nothing broke before {name}");
        assert_eq!(call(store, name, "/row/2").await.expect(name), want, "{name}");
    }
    assert_eq!(app.events().await.len(), 4);
}

// blueprint-test: S4.append-waits-for-the-lock-up-to-20-seconds
#[tokio::test]
#[ignore = "full tier"]
async fn append_waits_for_the_lock_up_to_20_seconds() {
    let app = App::starting().await;
    let pool = sql(&app.settings).await;
    for (seconds, want, range) in [(13, "ok", 12.0..=16.0), (30, "transient", 19.9..=22.0)] {
        let mut holding = pool.begin().await.expect("a transaction");
        sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(APPEND_LOCK).execute(&mut *holding).await.expect("the lock");
        let held = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(seconds)).await;
            holding.rollback().await.expect("the lock is free");
        });
        let (kind, took) = judged(put(&app.state.store, &format!("/row/{seconds}"))).await;
        assert!(kind == want && range.contains(&took.as_secs_f64()), "{seconds} s: {kind} after {took:?}");
        held.await.expect("the holder");
    }
    assert!(app.events().await.iter().any(|e| e.subject == "/row/13"));
}

// blueprint-test: R8-14.idle-transaction-loses-the-append-lock
#[tokio::test]
async fn idle_transaction_loses_the_append_lock() {
    let app = App::starting().await;
    let still = app.state.store.hold_append_lock().await;
    let other = Store::at(&app.settings.database_url, "https://it").expect("a store");
    let (kind, took) = judged(put(&other, "/row/1")).await;
    assert!(kind == "ok" && (4.0..20.0).contains(&took.as_secs_f64()), "{kind} after {took:?}");
    drop(still);
    put(&app.state.store, "/row/2").await.expect("stored");
    assert_eq!(app.events().await.len(), 2);
}

// blueprint-test: S3-store.real-store-errors-are-classified
#[tokio::test]
async fn real_store_errors_are_classified() {
    let app = App::starting().await;
    let pool = sql(&app.settings).await;
    let run = async |sql: &str| judged(async { sqlx::raw_sql(sql).execute(&pool).await.map_err(|e| classify(&e)) }).await.0;
    run("CREATE TABLE probe (n integer NOT NULL)").await;
    assert_eq!(run("INSERT INTO probe VALUES ('text')").await, "counted");
    assert_eq!(run("INSERT INTO probe VALUES (NULL)").await, "counted");
    assert_eq!(run("SELECT * FROM not_there").await, "misconfigured");
    let url = &app.settings.database_url;
    let (head, database) = url.rsplit_once('/').expect("a database");
    let (login, host) = url.split_once('@').expect("a login");
    let wrong = format!("{}:wrong@{host}", login.rsplit_once(':').expect("a password").0);
    for url in [wrong, format!("{head}/not_{database}")] {
        let store = Store::at(&url, "https://it").expect("a store");
        assert_eq!(judged(store.check()).await.0, "misconfigured", "{url}");
    }
    let mut session = pool.acquire().await.expect("a connection");
    let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()").fetch_one(&mut *session).await.expect("a pid");
    let killed = async { sqlx::query("SELECT pg_sleep(20)").execute(&mut *session).await.map_err(|e| classify(&e)) };
    let kill = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        sqlx::query("SELECT pg_terminate_backend($1)").bind(pid).execute(&pool).await.expect("a kill");
    };
    assert_eq!(tokio::join!(judged(killed), kill).0.0, "transient");
}

/// Writes down the transaction of each insert.
const NOTE: &str = "CREATE TABLE transactions (id text);
CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO transactions VALUES (pg_current_xact_id()::text); RETURN NULL; END $$;
CREATE TRIGGER note AFTER INSERT ON eventstore FOR EACH STATEMENT EXECUTE FUNCTION note()";

async fn mixed(count: usize, most: i64) {
    let app = App::starting().await;
    let pool = sql(&app.settings).await;
    sqlx::raw_sql(NOTE).execute(&pool).await.expect("a counter");
    let same = |i: usize| i < 64 && i % 8 == 0;
    let appends = (0..count).map(|i| {
        let store = app.state.store.clone();
        async move {
            match i {
                i if same(i) => store_fact(&store, "/row/same", fact("test.row.a", json!({ "i": i })), vec![unchanged_since("/row/same", None)]).await,
                // PostgreSQL has no NUL in a jsonb text.
                5 => store_fact(&store, "/row/nul", fact("test.row.a", json!({ "text": "a\0b" })), Vec::new()).await,
                i => store_fact(&store, &format!("/row/{i}"), fact("test.row.a", json!({ "i": i })), Vec::new()).await,
            }
        }
    });
    let results = futures::future::join_all(appends).await;
    let commits: i64 = sqlx::query_scalar("SELECT count(DISTINCT id) FROM transactions").fetch_one(&pool).await.expect("a count");
    assert!(commits <= most, "{commits} commits");
    let creates: Vec<_> = (0..count).filter(|i| same(*i)).map(|i| &results[i]).collect();
    assert_eq!(creates.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(creates.iter().filter(|r| matches!(r, Err(AppendError::PreconditionFailed(_)))).count(), 7);
    let Err(AppendError::Store(sqlx::Error::Database(refused))) = &results[5] else { panic!("{:?}", results[5]) };
    assert_eq!(refused.code().as_deref(), Some("22P05"));
    for (i, result) in results.iter().enumerate().filter(|(i, _)| !same(*i) && *i != 5) {
        assert!(result.is_ok(), "{i}: {result:?}");
    }
    let chain = app.state.store.verify().await.expect("a report");
    assert_eq!((chain.intact, chain.checked), (true, count as i64 - 8));
}

// blueprint-test: S3-store.appends-share-transactions
#[tokio::test]
async fn appends_share_transactions() {
    mixed(64, 32).await;
}

// blueprint-test: S3-store.appends-hold-under-load
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "full tier"]
async fn appends_hold_under_load() {
    mixed(320, 80).await;
}

// blueprint-test: S5.postgres-append-is-one-round-trip
#[tokio::test]
async fn postgres_append_is_one_round_trip() {
    let (app, proxy) = proxied().await;
    let store = &app.state.store;
    // The first append prepares its statement on the connection, later ones only run it.
    put(store, "/row/0").await.expect("stored");
    let mut listener = sqlx::postgres::PgListener::connect(&app.settings.database_url).await.expect("a listener");
    listener.listen("eventstore").await.expect("a channel");
    // The line of the listener talks too, so only bytes that belong to the append count.
    let turns = Arc::<Mutex<Vec<bool>>>::default();
    let seen = turns.clone();
    proxy.rule(move |app, bytes| {
        if !bytes.windows(14).any(|w| w == b"\x00eventstore\x00\x00\x00") && bytes.first() != Some(&b'A') {
            let mut turns = seen.lock().expect("the turns");
            if turns.last() != Some(&app) {
                turns.push(app);
            }
        }
        Act::Pass
    });
    put(store, "/row/1").await.expect("stored");
    proxy.no_rule();
    assert_eq!(*turns.lock().expect("the turns"), [true, false]);
    listener.recv().await.expect("a notification");
    assert_eq!(store.head().await.expect("a head"), Some(2));
}

// blueprint-test: S5.append-wakes-an-idle-feed
#[tokio::test]
async fn append_wakes_an_idle_feed() {
    let app = App::starting().await;
    let feed = Follower::start(&app.state.store, &app.state.db).await;
    feed.until("running", None).await;
    // Another process writes, so only the notification can wake the feed.
    let other = Store::at(&app.settings.database_url, "https://it").expect("a store");
    tokio::time::sleep(Duration::from_millis(500)).await;
    for n in 1..=5 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let from = Instant::now();
        put(&other, "/row/1").await.expect("stored");
        eventually("the event", || async { feed.seen().len() == n }).await;
        let took = feed.last().expect("an event") - from;
        assert!(took < Duration::from_secs(1), "{took:?}");
    }
}

// blueprint-test: S4.feeds-share-three-connections
#[tokio::test]
async fn feeds_share_three_connections() {
    let app = App::starting().await;
    let pool = sql(&app.settings).await;
    let mut feeds = Vec::new();
    for n in 0..11 {
        feeds.push(Follower::named(&format!("rows{n}_1"), &app.state.store, &app.state.db).await);
    }
    for feed in &feeds {
        feed.until("running", None).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    let from = Instant::now();
    for n in 1..=11 {
        put(&app.state.store, &format!("/row/{n}")).await.expect("stored");
    }
    for feed in &feeds {
        eventually("11 events", || async { feed.seen().len() == 11 }).await;
        assert!(feed.last().expect("an event") - from < Duration::from_secs(2));
    }
    let held: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()").fetch_one(&pool).await.expect("a count");
    assert!(held <= i64::from(PG_POOL + FEED_CONNECTIONS) + 1, "{held} connections");
    assert!(reads(&pool).await <= i64::from(FEED_CONNECTIONS), "the feeds read on more than their connections");
}

async fn reads(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND query LIKE '%WHERE id > $1 ORDER BY id LIMIT%' AND pid <> pg_backend_pid()").fetch_one(pool).await.expect("a count")
}

// blueprint-test: P1001-2.postgres-feed-waits-for-open-transactions
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn postgres_feed_waits_for_open_transactions() {
    let app = App::starting().await;
    let pool = sql(&app.settings).await;
    // The statement of one writer stands still after it drew its position, its transaction open.
    let slow = "CREATE FUNCTION slow() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.subject = '/row/0' AND NEW.playhead = 2 THEN PERFORM pg_sleep(1); END IF; RETURN NULL; END $$;
        CREATE TRIGGER slow AFTER INSERT ON eventstore FOR EACH ROW EXECUTE FUNCTION slow()";
    sqlx::raw_sql(slow).execute(&pool).await.expect("a slow writer");
    let feed = Follower::start(&app.state.store, &app.state.db).await;
    let writers = (0..16).map(|w| {
        let store = Store::at(&app.settings.database_url, "https://it").expect("a store");
        tokio::spawn(async move {
            for _ in 0..6 {
                put(&store, &format!("/row/{w}")).await.expect("stored");
            }
        })
    });
    for writer in futures::future::join_all(writers).await {
        writer.expect("a writer");
    }
    let head = app.state.store.head().await.expect("a head");
    feed.until("running", head).await;
    let seen = feed.seen();
    assert_eq!(seen.len(), 96);
    assert!(seen.windows(2).all(|pair| pair[0] < pair[1]), "{seen:?}");
}

/// The first read is dropped before its answer, and the next two answers break off after a whole event.
async fn survives(proxy: Proxy, url: &str, app: &App) {
    pauses::record();
    for _ in 0..3 {
        put(&app.state.store, "/row/1").await.expect("stored");
    }
    let answers = AtomicUsize::new(0);
    proxy.rule(move |app, bytes| match if app { None } else { rows_end(bytes) } {
        None => Act::Pass,
        Some(end) => match answers.fetch_add(1, Ordering::SeqCst) {
            0 => Act::Break(0),
            1 | 2 => Act::Break(end),
            _ => Act::Pass,
        },
    });
    let store = Store::at(url, "https://it").expect("a store");
    let feed = Follower::start(&store, &app.state.db).await;
    feed.until("running", Some(3)).await;
    assert_eq!(feed.seen(), [1, 2, 3]);
    assert!(feed.shown().iter().all(|(_, attempts)| *attempts == 0), "{:?}", feed.shown());
    assert!(pauses::taken().len() >= 3, "{:?}", pauses::taken());
}

/// Where the first row of an answer ends.
fn rows_end(bytes: &[u8]) -> Option<usize> {
    let mut at = 0;
    while at + 5 <= bytes.len() {
        let next = at + 1 + u32::from_be_bytes(bytes[at + 1..at + 5].try_into().expect("a length")) as usize;
        if bytes[at] == b'D' {
            return Some(next);
        }
        at = next;
    }
    None
}

// blueprint-test: R6-7.feed-transport-failure-is-transient
#[tokio::test]
async fn feed_transport_failure_is_transient() {
    let app = App::starting().await;
    let (proxy, url) = Proxy::before(&app.settings.database_url).await;
    survives(proxy, &url, &app).await;
}

// blueprint-test: R6-7.tls-peer-close-is-transient
#[tokio::test]
async fn tls_peer_close_is_transient() {
    let app = App::starting().await;
    let (proxy, url) = Proxy::with_tls(&app.settings.database_url).await;
    survives(proxy, &format!("{url}?sslmode=verify-full&sslrootcert={}/ca.pem", crate::kit::env("TLS_DIR")), &app).await;
}

// blueprint-test: V.store-time
#[tokio::test]
async fn v_store_time() {
    let suite = crate::kit::load("store-time", &["time"], &[]);
    let app = App::starting().await;
    let pool = sql(&app.settings).await;
    let mut read = std::collections::HashMap::new();
    for (n, case) in suite.cases.iter().enumerate() {
        let time = chrono::DateTime::parse_from_rfc3339(case.input["time"].as_str().expect("a time")).expect("a time");
        let insert = "INSERT INTO eventstore (subject, playhead, type, source, payload, recorded_on) VALUES ('/row/1', $1, 'test.row.a', 'https://it', '{}', $2)";
        sqlx::query(insert).bind(n as i64 + 1).bind(time).execute(&pool).await.expect("a row");
        let newest = app.state.store.recent(1).await.expect("an event");
        read.insert(case.id.clone(), crate::process::iso(*newest[0].0.time()));
    }
    crate::kit::check("store-time", &suite.cases, |case| crate::kit::value(read[&case.id].clone()));
}
