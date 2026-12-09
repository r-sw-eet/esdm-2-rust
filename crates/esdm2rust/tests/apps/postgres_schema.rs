use std::time::{Duration, Instant};

use serde_json::json;
use sqlx::PgPool;

use crate::app::EXIT_MISCONFIGURED;
use crate::kit::{App, Proxy, Act, fact, fresh, judged, ops, ran, store_fact};
use crate::postgres_chain::{OLDER, sql};
use crate::store::{Store, VERIFY_PAGE};
use crate::{Settings, failure::Failure};

fn store(settings: &Settings) -> Store {
    Store::at(&settings.database_url, "https://it").expect("a store")
}

/// Another session that reads the event table and does not let go.
async fn reader(pool: &PgPool) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let mut reading = pool.begin().await.expect("a transaction");
    sqlx::raw_sql("SET LOCAL idle_in_transaction_session_timeout = 0; LOCK TABLE eventstore IN ACCESS SHARE MODE").execute(&mut *reading).await.expect("a read lock");
    reading
}

async fn stores_row(store: &Store, subject: &str) -> Duration {
    let from = Instant::now();
    store_fact(store, subject, fact("test.row.a", json!({})), Vec::new()).await.expect("stored");
    from.elapsed()
}

// blueprint-test: R8-6.complete-schema-is-left-alone
#[tokio::test]
async fn complete_schema_is_left_alone() {
    let app = App::starting().await;
    stores_row(&app.state.store, "/row/0").await;
    let reading = reader(&sql(&app.settings).await).await;
    let again = store(&app.settings);
    let append = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        stores_row(&app.state.store, "/row/1").await
    };
    let ((made, took), appended) = tokio::join!(judged(again.prepare()), append);
    assert_eq!(made, "ok");
    assert!(took < Duration::from_secs(2) && appended < Duration::from_secs(1), "{took:?}, {appended:?}");
    drop(reading);
}

// blueprint-test: R8-6.schema-change-gives-way
#[tokio::test]
async fn schema_change_gives_way() {
    let app = App::starting().await;
    stores_row(&app.state.store, "/row/0").await;
    let pool = sql(&app.settings).await;
    sqlx::raw_sql("ALTER TABLE eventstore ALTER COLUMN correlation_id SET NOT NULL").execute(&pool).await.expect("an older table");
    let reading = reader(&pool).await;
    let again = store(&app.settings);
    let append = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        stores_row(&app.state.store, "/row/1").await
    };
    let ((made, _), appended) = tokio::join!(judged(again.prepare()), append);
    assert_eq!(made, "transient");
    assert!(appended < Duration::from_secs(4), "{appended:?}");
    reading.rollback().await.expect("the reader ends");
    assert_eq!(judged(again.prepare()).await.0, "ok");
    let needed: bool = sqlx::query_scalar("SELECT attnotnull FROM pg_attribute WHERE attrelid = 'eventstore'::regclass AND attname = 'correlation_id'").fetch_one(&pool).await.expect("a column");
    assert!(!needed);
}

// blueprint-test: R8-6.probe-changes-nothing
#[tokio::test]
async fn probe_changes_nothing() {
    let (settings, _) = fresh().await;
    let pool = sql(&settings).await;
    assert_eq!(judged(store(&settings).check()).await.0, "misconfigured");
    let objects: i64 = sqlx::query_scalar("SELECT (SELECT count(*) FROM pg_class WHERE relnamespace = 'public'::regnamespace) + (SELECT count(*) FROM pg_proc WHERE pronamespace = 'public'::regnamespace)").fetch_one(&pool).await.expect("a count");
    assert_eq!(objects, 0);
    store(&settings).prepare().await.expect("a schema");
    let reading = reader(&pool).await;
    let (probed, took) = judged(store(&settings).check()).await;
    assert_eq!(probed, "ok");
    assert!(took < Duration::from_secs(1), "{took:?}");
    drop(reading);
}

// blueprint-test: R8-6.conflict-is-found-before-any-change
#[tokio::test]
async fn conflict_is_found_before_any_change() {
    let (settings, _) = fresh().await;
    let pool = sql(&settings).await;
    sqlx::raw_sql(&format!("{OLDER} CREATE TABLE other (payload jsonb); CREATE INDEX eventstore_payload ON other USING gin (payload jsonb_path_ops)")).execute(&pool).await.expect("an older store");
    let shape = async || -> String {
        sqlx::query_scalar(
            "SELECT (SELECT string_agg(attname || attnotnull, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'eventstore'::regclass AND attnum > 0)
                || (SELECT count(*) FROM pg_trigger WHERE tgrelid = 'eventstore'::regclass) || (SELECT count(*) FROM pg_proc WHERE pronamespace = 'public'::regnamespace)",
        )
        .fetch_one(&pool)
        .await
        .expect("a shape")
    };
    let before = shape().await;
    assert_eq!(judged(store(&settings).prepare()).await.0, "misconfigured");
    assert_eq!(shape().await, before);
}

// blueprint-test: R8-6.verify-reads-in-pages
#[tokio::test(flavor = "multi_thread")]
async fn verify_reads_in_pages() {
    let app = App::starting().await;
    let pool = sql(&app.settings).await;
    let (all, page) = (2 * VERIFY_PAGE + 10, VERIFY_PAGE);
    let fill = "INSERT INTO eventstore (subject, playhead, type, source, payload) SELECT '/row/' || n, 1, 'test.row.a', 'https://it', jsonb_build_object('n', n) FROM generate_series";
    // Row by row, because a statement does not see the rows it inserts itself.
    sqlx::raw_sql(&format!("DO $$ BEGIN FOR i IN 1..{all} LOOP {fill}(i, i) n; END LOOP; END $$")).execute(&pool).await.expect("a long log");
    let (proxy, url) = Proxy::before(&app.settings.database_url).await;
    let pages = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (counted, writer) = (pages.clone(), pool.clone());
    let script = format!("DO $$ BEGIN FOR i IN 20001..20100 LOOP {fill}(i, i) n; END LOOP; END $$");
    proxy.rule(move |app, bytes| {
        // The answer to one page is one short row.
        if !app && bytes.windows(64).any(|w| w.iter().all(u8::is_ascii_hexdigit)) && counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            let (writer, script) = (writer.clone(), script.clone());
            tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(async { sqlx::raw_sql(&script).execute(&writer).await.expect("100 more") }));
        }
        Act::Pass
    });
    let through = store(&Settings { database_url: url, ..app.settings.clone() });
    let chain = through.verify().await.expect("a report");
    assert_eq!((chain.intact, chain.checked, chain.unchecked), (true, all, 0));
    assert!(pages.load(std::sync::atomic::Ordering::SeqCst) >= 3, "{pages:?}");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM eventstore").fetch_one(&pool).await.expect("a count");
    assert_eq!(count, all + 100);
    sqlx::query("UPDATE eventstore SET payload = '{}' WHERE id = $1").bind(page + 1).execute(&pool).await.expect("a change");
    let ended = ops(&app.settings, &["verify"]).await;
    assert_eq!((ended.code, &ended.json()["brokenAt"]), (1, &json!((page + 1).to_string())));
}

/// A login role that owns nothing, and the settings to come in as it.
async fn role(settings: &Settings, pool: &PgPool) -> (String, Settings) {
    let name = format!("r{}", uuid::Uuid::new_v4().simple());
    sqlx::raw_sql(&format!("CREATE ROLE {name} LOGIN PASSWORD 'pass'")).execute(pool).await.expect("a role");
    let (_, host) = settings.database_url.split_once('@').expect("a login");
    (name.clone(), Settings { database_url: format!("postgres://{name}:pass@{host}"), ..settings.clone() })
}

async fn drop_role(pool: &PgPool, name: &str) {
    sqlx::raw_sql(&format!("DROP OWNED BY {name}; DROP ROLE {name}")).execute(pool).await.expect("the role is gone");
}

// blueprint-test: R4-1.insufficient-privilege-is-misconfigured
#[tokio::test]
async fn insufficient_privilege_is_misconfigured() {
    let app = App::starting().await;
    let pool = sql(&app.settings).await;
    let (name, settings) = role(&app.settings, &pool).await;
    let own = sql(&settings).await;
    for statement in ["SELECT * FROM eventstore", "INSERT INTO eventstore (subject, playhead, type, source, payload) VALUES ('/a/1', 1, 'a', 'b', '{}')"] {
        let error = sqlx::raw_sql(statement).execute(&own).await.expect_err(statement);
        assert_eq!(error.as_database_error().and_then(|e| e.code()).as_deref(), Some("42501"), "{statement}");
        assert!(crate::store::classify(&error).misconfigured, "{statement}");
        assert!(Failure::of(&error).misconfigured, "{statement}");
    }
    drop_role(&pool, &name).await;
}

// blueprint-test: R4-1.insufficient-privilege-at-boot-exits-78
#[tokio::test]
async fn insufficient_privilege_at_boot_exits_78() {
    let app = App::starting().await;
    let pool = sql(&app.settings).await;
    let (name, settings) = role(&app.settings, &pool).await;
    let ended = ran(&settings, &[], &[("APP_ROLE", "api"), ("HTTP_PORT", "0")]).await;
    assert_eq!(ended.code, i32::from(EXIT_MISCONFIGURED), "{}", ended.err);
    assert!(ended.err.contains("configuration error: eventStore"), "{}", ended.err);
    drop_role(&pool, &name).await;
}

// blueprint-test: R4-1.lost-privilege-halts-the-feed-at-three
#[tokio::test]
async fn lost_privilege_halts_the_feed_at_three() {
    let app = App::starting().await;
    let pool = sql(&app.settings).await;
    for n in 1..=3 {
        stores_row(&app.state.store, &format!("/row/{n}")).await;
    }
    let (name, settings) = role(&app.settings, &pool).await;
    sqlx::raw_sql(&format!("GRANT SELECT ON eventstore TO {name}")).execute(&pool).await.expect("a grant");
    let feed = crate::feeds::Follower::start(&store(&settings), &app.state.db).await;
    feed.until("running", Some(3)).await;
    sqlx::raw_sql(&format!("REVOKE SELECT ON eventstore FROM {name}")).execute(&pool).await.expect("a revoke");
    let row = feed.until("halted", Some(3)).await;
    assert_eq!((&row["attempts"], &row["event"]), (&json!(3), &json!({ "id": "3", "type": "read-after" })));
    assert!(row["error"].as_str().is_some_and(|e| e.contains("permission denied")), "{row}");
    sqlx::raw_sql(&format!("GRANT SELECT ON eventstore TO {name}")).execute(&pool).await.expect("a grant");
    stores_row(&app.state.store, "/row/4").await;
    feed.registry.retry(crate::feeds::ID).await.expect("a retry");
    feed.until("running", Some(4)).await;
    assert_eq!(feed.seen(), [1, 2, 3, 4]);
    feed.stop();
    drop(feed);
    drop_role(&pool, &name).await;
}
