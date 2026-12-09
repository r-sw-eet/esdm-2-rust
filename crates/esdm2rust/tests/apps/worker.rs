use std::time::{Duration, Instant};

use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use crate::app::{Beats, probe_stores, resolves, work};
use crate::failure::Failure;
use crate::kit::{App, Fact, Watched, env, eventually, fact, fresh, ops, process, ran, recorded, store_fact};
use crate::registry::{Registry, Slot};

const CHARGE: &str = "/fines/charge-fine";

fn charge(id: &str) -> Value {
    json!({ "id": id, "loanId": "l1", "readerId": "r1", "amount": 200 })
}

// blueprint-test: R7-10.command-before-start-positions-is-refused
#[tokio::test]
async fn command_before_start_positions_is_refused() {
    let app = App::starting().await;
    let early = app.post(CHARGE, &charge("f1")).await;
    assert_eq!((early.refusal(), early.header("retry-after")), ((503, "STARTING".to_owned()), "1"));
    assert!(app.events().await.is_empty());
    app.place().await;
    let taken = app.post(CHARGE, &charge("f1")).await;
    assert_eq!((taken.status, app.events().await.len()), (200, 1), "{}", taken.text);
}

/// A heartbeat file of one test, written so many seconds ago.
fn heartbeat(age: i64) -> String {
    let file = std::env::temp_dir().join(format!("beat-{}", uuid::Uuid::new_v4().simple())).display().to_string();
    write_beat(&file, age);
    file
}

fn write_beat(file: &str, age: i64) {
    std::fs::write(file, (chrono::Utc::now() - chrono::TimeDelta::seconds(age)).to_rfc3339()).expect("a beat");
}

// blueprint-test: R7-10.old-heartbeat-is-removed-before-the-probe
#[tokio::test]
async fn old_heartbeat_is_removed_before_the_probe() {
    let (mut settings, _) = fresh().await;
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let address = silent.local_addr().expect("an address");
    let url = crate::kit_store::event_store_url(&mut settings);
    *url = if crate::kit::on_postgres() { format!("postgres://app:app@{address}/app") } else { format!("http://{address}") };
    let beat = heartbeat(1);
    let alive = async || ran(&settings, &["ops", "status", "--alive"], &[("OPS_HEARTBEAT", &beat)]).await.code;
    assert_eq!(alive().await, 0);
    let worker = process(&settings, &[], &[("APP_ROLE", "worker"), ("OPS_HEARTBEAT", &beat)]).spawn().expect("a worker");
    // The probe is open now and has no answer yet.
    let _held = silent.accept().await.expect("a probe");
    assert!(!std::path::Path::new(&beat).exists());
    assert_eq!(alive().await, 1);
    drop(worker);
}

// blueprint-test: P1002-13.alive-reads-the-heartbeat
#[tokio::test]
async fn alive_reads_the_heartbeat() {
    let app = App::ready().await;
    let beat = heartbeat(1);
    let alive = async || ran(&app.settings, &["ops", "status", "--alive"], &[("OPS_HEARTBEAT", &beat)]).await.code;
    assert_eq!(alive().await, 0);
    app.state.subscriptions.halt("titles_1", &Slot::event("1", "t"), "x", 3).await;
    assert_eq!((alive().await, ops(&app.settings, &["status"]).await.code), (0, 1));
    write_beat(&beat, 31);
    assert_eq!(alive().await, 1);
    std::fs::remove_file(&beat).expect("no beat");
    assert_eq!(alive().await, 1);
}

// blueprint-test: S3-app.dead-feed-ends-the-worker
#[tokio::test]
async fn dead_feed_ends_the_worker() {
    let app = App::starting().await;
    for panics in [true, false] {
        let file = heartbeat(1_000);
        let (kept, held) = tokio::sync::oneshot::channel::<()>();
        let other = tokio::spawn(async move {
            let _kept = kept;
            std::future::pending().await
        });
        let shown = file.clone();
        let dead = tokio::spawn(async move {
            let fresh = || std::fs::read_to_string(&shown).ok().and_then(|t| chrono::DateTime::parse_from_rfc3339(&t).ok()).is_some_and(|b| (chrono::Utc::now() - b.to_utc()).num_seconds() < 30);
            eventually("a beat", || async { fresh() }).await;
            assert!(!panics, "dead");
        });
        let from = Instant::now();
        let beats = Beats::start(&app.state.db, file.clone());
        work(vec![dead, other], &crate::registry::Ended::default()).await.expect_err("a dead feed");
        drop(beats);
        assert!(from.elapsed() < Duration::from_secs(3), "{:?}", from.elapsed());
        assert!(!std::path::Path::new(&file).exists());
        tokio::time::timeout(Duration::from_secs(1), held).await.expect("the other task stops").expect_err("without an answer");
    }
}

// blueprint-test: S3-app.dead-feed-ends-the-worker
#[tokio::test]
async fn worker_whose_feed_died_exits_1() {
    let app = App::ready().await;
    let mut worker = process(&app.settings, &[], &[("APP_ROLE", "worker")]).stderr(std::process::Stdio::null()).spawn().expect("a worker");
    eventually("the worker runs", || async { app.state.db.collection::<Document>("heartbeats").find_one(doc! {}).await.expect("the read store").is_some() }).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    // Without its document no feed can hold its halt.
    app.state.db.collection::<Document>("subscriptions").delete_many(doc! {}).await.expect("no documents");
    let unreadable = crate::kit::Older(fact("library.fine.fine-charged", json!({ "id": 7 })));
    app.state.store.append("/fine/f1", &[unreadable], Vec::new(), "corr", None).await.expect("stored");
    let ended = tokio::time::timeout(Duration::from_secs(20), worker.wait()).await.expect("an end").expect("a process");
    assert_eq!(ended.code(), Some(1));
}

// blueprint-test: R11-29.worker-that-stands-still-ends-itself
#[tokio::test]
#[ignore = "full tier"]
async fn worker_that_stands_still_ends_itself() {
    const INSIDE: &str = "STANDS_STILL_INSIDE";
    if std::env::var(INSIDE).is_ok() {
        tracing_subscriber::fmt().with_writer(std::io::stderr).init();
        let app = App::ready().await;
        let _beats = Beats::start(&app.state.db, heartbeat(1));
        let _tasks = crate::worker(&app.state).await.expect("the tasks");
        tokio::time::sleep(Duration::from_secs(3)).await;
        eprintln!("the loop begins");
        loop {
            std::hint::spin_loop();
        }
    }
    let mut inside = tokio::process::Command::new(std::env::current_exe().expect("this test"));
    inside.args(["--exact", "worker::worker_that_stands_still_ends_itself", "--include-ignored", "--nocapture"]).env(INSIDE, "1").stderr(std::process::Stdio::piped()).stdout(std::process::Stdio::null()).kill_on_drop(true);
    let from = Instant::now();
    let ended = tokio::time::timeout(Duration::from_secs(120), inside.output()).await.expect("an end").expect("a run");
    let text = String::from_utf8_lossy(&ended.stderr);
    assert_eq!(ended.status.code(), Some(1), "{text}");
    assert!(text.contains("the loop begins") && text.contains("stood still") && from.elapsed() > Duration::from_secs(28), "{:?}: {text}", from.elapsed());
}

// blueprint-test: S3-app.read-store-probe-needs-the-login
#[tokio::test]
async fn read_store_probe_needs_the_login() {
    let app = App::starting().await;
    let admin = env("ESDM_IT_MONGO_AUTH_URL");
    let user = format!("u{}", uuid::Uuid::new_v4().simple());
    let users = mongodb::Client::with_uri_str(&admin).await.expect("a client").database("admin");
    users.run_command(doc! { "createUser": &user, "pwd": "pw", "roles": [{ "role": "read", "db": "elsewhere" }] }).await.expect("a user");
    let (_, host) = admin.split_once('@').expect("a login");
    let urls = [(admin.clone(), true), (format!("mongodb://{host}"), false), (format!("mongodb://root:wrong@{host}"), false), (format!("mongodb://{user}:pw@{host}"), false)];
    for (url, passes) in urls {
        let settings = crate::Settings { mongo_url: url.clone(), mongo_db: "app".to_owned(), ..app.settings.clone() };
        let state = crate::stores(&settings).await.expect("the stores");
        // A refused login that is not a setting to fix would be waited out without end.
        let probed = tokio::time::timeout(Duration::from_secs(20), probe_stores(&state, &url)).await;
        assert_eq!(probed.map(|p| p.is_ok()).ok(), Some(passes), "{url}");
    }
    users.run_command(doc! { "dropUser": &user }).await.expect("no user");
}

/// Whatever the name server says of it, "Temporary failure in name resolution" included.
#[tokio::test]
async fn store_host_that_does_not_resolve_is_a_setting() {
    for host in ["no-such-store", "no-such-store.invalid"] {
        let failure = resolves(host, 1).await.expect_err("no such host");
        assert!(failure.misconfigured && failure.message.starts_with(&format!("{host} does not resolve: ")), "{failure:?}");
    }
    resolves("localhost", 1).await.expect("a host where nothing listens is an outage, not a setting");
}

// blueprint-test: P1002-3.unreadable-status-is-error
#[tokio::test]
async fn unreadable_status_is_error() {
    let app = App::ready().await;
    let states = |body: &Value| (body["status"]["subscriptions"].clone(), body["status"]["processes"].clone());
    let before = app.get("/health").await;
    assert_eq!(states(&before.json()), (json!("OK"), json!("OK")));
    let store = Watched::on(&app.settings).await;
    let mut state = app.state.clone();
    state.subscriptions = crate::registry(&store.db);
    store.refuse(&["find"], 100, 13).await;
    let request = axum::http::Request::get("/health").body(axum::body::Body::empty()).expect("a request");
    let after = crate::kit::answer(crate::router(state), request).await;
    assert_eq!((after.status, states(&after.json())), (200, (json!("ERROR"), json!("ERROR"))));
}

const ROWS: &str = "rows_1";

/// The status of a subscription the test keeps by hand.
async fn by_hand() -> (App, Registry) {
    let app = App::starting().await;
    let mut row = crate::registry::running();
    row.extend(doc! { "_id": ROWS, "position": null });
    app.state.db.collection::<Document>("subscriptions").insert_one(row).await.expect("a document");
    let registry = Registry::new(app.state.db.clone(), vec![ROWS.to_owned()], Vec::new());
    registry.register(ROWS).await;
    (app, registry)
}

// blueprint-test: P1002-3.halt-wins-over-a-retry
#[tokio::test]
async fn halt_wins_over_a_retry() {
    let (app, registry) = by_hand().await;
    let slot = |id: &str| Slot::event(id, "test.row.a");
    let halted = async |registry: &Registry| {
        let shown = registry.all().await.expect("the status")[0].entry();
        assert_eq!((&shown["state"], &shown["event"]["id"], &shown["error"], &shown["attempts"]), (&json!("halted"), &json!("2"), &json!("broken"), &json!(3)), "{shown}");
    };
    registry.retrying(ROWS, &slot("1"), "slow", 0).await;
    registry.halt(ROWS, &slot("2"), "broken", 3).await;
    halted(&registry).await;
    registry.retrying(ROWS, &slot("1"), "slow", 1).await;
    halted(&registry).await;
    registry.passed(ROWS, &slot("1")).await;
    halted(&registry).await;
    // Another worker that does not know of the halt writes its older status late.
    let other = Registry::new(app.state.db.clone(), vec![ROWS.to_owned()], Vec::new());
    other.retrying(ROWS, &slot("1"), "late", 0).await;
    halted(&other).await;
    other.failed(ROWS, &slot("1"), "late", 1).await;
    halted(&other).await;
    other.passed(ROWS, &slot("1")).await;
    halted(&other).await;
}

// blueprint-test: R7-8.undeclared-subscription-is-not-listed
#[tokio::test]
async fn undeclared_subscription_is_not_listed() {
    let app = App::ready().await;
    let rows = app.state.db.collection::<Document>("subscriptions");
    rows.insert_one(doc! { "_id": "old_rows_1", "position": 1_i64, "state": "halted", "event_id": "1", "event_type": "t", "error": "x", "attempts": 3 }).await.expect("a document");
    rows.delete_one(doc! { "_id": "titles_1" }).await.expect("no document");
    let (health, listed, status) = (app.get("/health").await, app.get("/health/subscriptions").await, ops(&app.settings, &["status"]).await);
    for text in [&health.text, &listed.text, &status.out] {
        assert!(!text.contains("old_rows_1"), "{text}");
    }
    assert_eq!((status.code, &health.json()["haltedSubscriptions"], &health.json()["status"]["subscriptions"]), (0, &json!([]), &json!("OK")));
    let listed = listed.json();
    let listed = listed["subscriptions"].as_array().expect("subscriptions");
    let mut names: Vec<&str> = crate::SUBSCRIPTIONS.iter().map(|(id, ..)| *id).collect();
    names.sort_unstable();
    assert_eq!(listed.iter().map(|s| s["id"].as_str().expect("an id")).collect::<Vec<_>>(), names);
    assert!(listed.iter().all(|s| s["state"] == "running"));
}

// blueprint-test: R7-8.halt-text-names-the-root-cause
#[tokio::test]
async fn halt_text_names_the_root_cause() {
    crate::failure::pauses::record();
    let app = App::ready().await;
    store_fact(&app.state.store, "/title/t1", fact("test.row.a", json!({})), Vec::new()).await.expect("stored");
    let outer = || -> Result<(), Failure> {
        let root = std::io::Error::other("schema conflict: amount is missing");
        let around = crate::failures::Wrapped { message: "event store refused", cause: Some(Box::new(root)) };
        Err(Failure::of(&around))
    };
    let handle = move |_, _| std::future::ready(outer());
    let running = tokio::spawn(crate::projection::run(app.state.clone(), "titles_1", handle, |_| Some("row".to_owned())));
    eventually("a halt", || async { app.get("/health").await.json()["haltedSubscriptions"][0]["id"] == "titles_1" }).await;
    let stored = app.state.db.collection::<Document>("subscriptions").find_one(doc! { "_id": "titles_1" }).await.expect("the read store").expect("a document");
    let shown = app.get("/health").await.json()["haltedSubscriptions"][0]["error"].as_str().expect("an error").to_owned();
    for text in [stored.get_str("error").expect("an error"), shown.as_str()] {
        assert!(text.contains("event store refused") && text.contains("schema conflict: amount is missing"), "{text}");
    }
    running.abort();
}

// blueprint-test: S3-cursor.renamed-subscription-keeps-its-cursor
#[tokio::test]
async fn renamed_subscription_keeps_its_cursor() {
    const ID: &str = "policy_block_on_fee_1";
    let app = App::starting().await;
    while app.state.store.head().await.expect("a head") < Some(9) {
        store_fact(&app.state.store, "/row/1", fact("test.row.a", json!({})), Vec::new()).await.expect("stored");
    }
    let (_, older, _) = crate::SUBSCRIPTIONS.iter().find(|(id, ..)| *id == ID).expect("the policy");
    app.state.db.collection::<Document>("event_handling_progress").insert_one(doc! { "_id": older, "eventId": "7" }).await.expect("an old cursor");
    app.place().await;
    let cursor = async |id| crate::cursor::load(&app.state.db, id).await.expect("a cursor");
    assert_eq!(cursor(ID).await, Some(7));
    let seen = std::sync::Arc::<std::sync::Mutex<Vec<String>>>::default();
    let notes = seen.clone();
    let handle = move |_, event: crate::store::Event| {
        notes.lock().expect("the notes").push(event.id().to_owned());
        std::future::ready(Ok::<(), Failure>(()))
    };
    let running = tokio::spawn(crate::projection::run(app.state.clone(), ID, handle, |_| Some("row".to_owned())));
    eventually("the cursor", || async { cursor(ID).await == Some(9) }).await;
    running.abort();
    app.place().await;
    assert_eq!((cursor(ID).await, seen.lock().expect("the notes").clone()), (Some(9), vec!["8".to_owned(), "9".to_owned()]));
    let fresh = App::starting().await;
    while fresh.state.store.head().await.expect("a head") < Some(9) {
        store_fact(&fresh.state.store, "/row/1", fact("test.row.a", json!({})), Vec::new()).await.expect("stored");
    }
    fresh.place().await;
    let cursor = async |id| crate::cursor::load(&fresh.state.db, id).await.expect("a cursor");
    assert_eq!((cursor("titles_1").await, cursor(ID).await), (None, Some(9)));
}

// blueprint-test: P1002-7.unhandled-event-moves-the-cursor
#[tokio::test]
async fn unhandled_event_moves_the_cursor() {
    let app = App::ready().await;
    let put = async |ty: &str, data| store_fact(&app.state.store, "/row/1", fact(ty, data), Vec::new()).await.expect("stored");
    put("test.row.a", json!({})).await;
    put("test.row.b", json!("no object at all")).await;
    put("test.row.b", json!(["broken"])).await;
    let last = app.state.store.head().await.expect("a head");
    let handled = std::sync::Arc::<std::sync::Mutex<Vec<String>>>::default();
    let notes = handled.clone();
    let handle = move |_, event: crate::store::Event| {
        notes.lock().expect("the notes").push(event.ty().to_owned());
        std::future::ready(Ok::<(), Failure>(()))
    };
    let running = tokio::spawn(crate::projection::run(app.state.clone(), "titles_1", handle, |event| (event.ty() == "test.row.a").then(|| "row".to_owned())));
    eventually("the cursor", || async { crate::cursor::load(&app.state.db, "titles_1").await.expect("a cursor") == last }).await;
    running.abort();
    assert_eq!(*handled.lock().expect("the notes"), ["test.row.a"]);
    let shown = app.get("/health/subscriptions").await.json();
    let titles = shown["subscriptions"].as_array().expect("subscriptions").iter().find(|s| s["id"] == "titles_1").expect("titles_1").clone();
    assert_eq!((&titles["state"], &titles["attempts"]), (&json!("running"), &json!(0)));
}

// blueprint-test: R3-3.fresh-cursor-has-no-position
#[tokio::test]
async fn fresh_cursor_has_no_position() {
    let app = App::ready().await;
    let stored = app.state.db.collection::<Document>("subscriptions").find_one(doc! { "_id": "titles_1" }).await.expect("the read store").expect("a document");
    assert!(stored.get("position").is_none_or(|p| p.as_null().is_some()), "{stored}");
    assert_eq!(crate::cursor::load(&app.state.db, "titles_1").await.expect("a cursor"), None);
    store_fact(&app.state.store, "/row/1", fact("test.row.a", json!({})), Vec::new()).await.expect("stored");
    let first = app.state.store.head().await.expect("a head");
    // The first event of EventSourcingDB has the position 0.
    assert_eq!(first, Some(i64::from(crate::kit::on_postgres())));
    let runs = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = runs.clone();
    let handle = move |_, _: crate::store::Event| {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        std::future::ready(Ok::<(), Failure>(()))
    };
    let running = tokio::spawn(crate::projection::run(app.state.clone(), "titles_1", handle, |_| Some("row".to_owned())));
    eventually("the cursor", || async { crate::cursor::load(&app.state.db, "titles_1").await.expect("a cursor") == first }).await;
    running.abort();
    assert_eq!(runs.load(std::sync::atomic::Ordering::SeqCst), 1);
}

// blueprint-test: R7-8.halted-read-is-retried-never-skipped
// blueprint-test: P1002-10.three-real-read-failures-halt
#[tokio::test]
async fn halted_read_is_retried_never_skipped() {
    crate::failure::pauses::record();
    let app = App::ready().await;
    while app.state.store.head().await.expect("a head") < Some(8) {
        store_fact(&app.state.store, "/row/1", fact("test.row.a", json!({})), Vec::new()).await.expect("stored");
    }
    let rows = app.state.db.collection::<Document>("subscriptions");
    let record = async || rows.find_one(doc! { "_id": "titles_1" }).await.expect("the read store").expect("a document");
    let seen = std::sync::Arc::<std::sync::Mutex<Vec<String>>>::default();
    let start = async |state| {
        let notes = seen.clone();
        let handle = move |_, event: crate::store::Event| {
            notes.lock().expect("the notes").push(event.id().to_owned());
            std::future::ready(Ok::<(), Failure>(()))
        };
        tokio::spawn(crate::projection::run(state, "titles_1", handle, |_| Some("row".to_owned())))
    };
    for (position, shown) in [(None, "start"), (Some(5_i64), "5")] {
        rows.update_one(doc! { "_id": "titles_1" }, doc! { "$set": { "position": position, "state": "running" }, "$unset": { "failures": "" } }).await.expect("a cursor");
        let refused = start(crate::kit_store::refusing_reads(&app).await).await;
        eventually("a halt", || async { record().await.get_str("state") == Ok("halted") }).await;
        refused.abort();
        let halted = record().await;
        let fields = (halted.get_str("event_id"), halted.get_str("event_type"), halted.get("attempts").and_then(|a| a.as_i32().map(i64::from).or(a.as_i64())));
        assert_eq!(fields, (Ok(shown), Ok("read-after"), Some(3)), "{halted}");
    }
    let healthy = crate::kit_store::reads_again(&app).await;
    let halted = record().await;
    let skipped = ops(&app.settings, &["skip", "titles_1", "5"]).await;
    assert_eq!((skipped.code, &skipped.json()["error"]), (1, &json!("WRONG_EVENT")));
    assert_eq!(record().await, halted);
    let running = start(healthy).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(seen.lock().expect("the notes").is_empty());
    assert_eq!(ops(&app.settings, &["retry", "titles_1"]).await.code, 0);
    eventually("the cursor", || async { crate::cursor::load(&app.state.db, "titles_1").await.expect("a cursor") == Some(8) }).await;
    running.abort();
    assert_eq!((record().await.get_str("state"), seen.lock().expect("the notes").as_slice()), (Ok("running"), ["6", "7", "8"].map(str::to_owned).as_slice()));
}

// blueprint-test: R8-16.more-work-than-connections-ends
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn more_work_than_connections_ends() {
    let mut app = App::starting().await;
    app.state = crate::kit_store::small(&app.settings).await;
    let tasks = crate::worker(&app.state).await.expect("a worker");
    let dates = json!({ "dueAt": "2099-01-01T00:00:00.000Z", "remindAt": "2098-01-01T00:00:00.000Z" });
    let with = |mut data: Value| {
        data.as_object_mut().expect("data").extend(dates.as_object().expect("dates").clone());
        data
    };
    let from = Instant::now();
    let post = async |command: &str, data: Value| {
        let answer = app.post(&format!("/circulation/{command}"), &data).await;
        assert_eq!(answer.status, 200, "{}", answer.text);
        answer.json()["id"].as_str().expect("an id").to_owned()
    };
    let open = (0..32).map(|n| post("open-loan", with(json!({ "copyId": format!("c{n}"), "readerId": format!("r{n}"), "email": "a@b.example", "title": "T" }))));
    let opened = futures::future::join_all(open).await;
    futures::future::join_all(opened.iter().map(|id| post("renew-loan", with(json!({ "id": id }))))).await;
    let rows = app.state.db.collection::<Document>("pm_loan_watch");
    eventually("32 instances", || async { rows.count_documents(doc! {}).await.expect("a count") == 32 }).await;
    assert!(from.elapsed() < Duration::from_secs(20), "{:?}", from.elapsed());
    let counted = rows.count_documents(doc! { "$or": [{ "failures": { "$gt": 0 } }, { "stepFailures": { "$gt": 0 } }] }).await.expect("a count");
    let halted = app.state.db.collection::<Document>("subscriptions").count_documents(doc! { "$or": [{ "failures.0": { "$exists": true } }, { "state": "halted" }] }).await.expect("a count");
    assert_eq!((counted, halted), (0, 0));
    tasks.iter().for_each(tokio::task::JoinHandle::abort);
}
