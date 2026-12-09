//! The worker and the api as processes of their own, from their start to their end.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use mongodb::bson::{Document, doc};
use serde_json::json;

use crate::Settings;
use crate::kit::{Act, App, Proxy, eventually, fact, fresh, process, ran, store_fact};

fn holds(bytes: &[u8], text: &str) -> bool {
    bytes.windows(text.len()).any(|w| w == text.as_bytes())
}

async fn beat_at(app: &App) -> Option<mongodb::bson::DateTime> {
    let found = app.state.db.collection::<Document>("heartbeats").find_one(doc! { "_id": "worker" }).await.expect("the read store");
    found.map(|beat| *beat.get_datetime("at").expect("a time"))
}

// blueprint-test: R11-28.worker-beats-in-the-read-store
#[tokio::test]
async fn worker_beats_in_the_read_store() {
    let app = App::starting().await;
    let _worker = process(&app.settings, &[], &[("APP_ROLE", "worker")]).stderr(std::process::Stdio::null()).spawn().expect("a worker");
    eventually("a beat", || async { beat_at(&app).await.is_some() }).await;
    let first = beat_at(&app).await.expect("a beat");
    eventually("the next beat", || async { beat_at(&app).await != Some(first) }).await;
    let between = beat_at(&app).await.expect("a beat").timestamp_millis() - first.timestamp_millis();
    assert!((8_000..30_000).contains(&between), "{between} ms");
}

// blueprint-test: R11-27.outage-at-any-step-is-waited-out
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outage_at_any_step_is_waited_out() {
    let (settings, _container) = fresh().await;
    let (proxy, url) = Proxy::before(&settings.mongo_url).await;
    let broken = Arc::new(AtomicUsize::new(0));
    let count = broken.clone();
    proxy.rule(move |app, bytes| {
        let write = app && holds(bytes, "update\0") && holds(bytes, "subscriptions\0");
        if write && count.fetch_add(1, Ordering::SeqCst) < 3 { Act::Break(0) } else { Act::Pass }
    });
    let lines = std::env::temp_dir().join(format!("worker-{}", uuid::Uuid::new_v4().simple()));
    let mut worker = process(&Settings { mongo_url: url, ..settings.clone() }, &[], &[("APP_ROLE", "worker")]).stderr(std::fs::File::create(&lines).expect("a file")).spawn().expect("a worker");
    let state = crate::stores(&settings).await.expect("the stores");
    let placed = async || state.subscriptions.placed().await.expect("the read store");
    let from = Instant::now();
    while !placed().await {
        assert!(worker.try_wait().expect("a process").is_none(), "{}", std::fs::read_to_string(&lines).expect("the log"));
        assert!(from.elapsed() < Duration::from_secs(60), "no documents");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(broken.load(Ordering::SeqCst) >= 3);
    assert!(state.subscriptions.all().await.expect("the status").iter().all(|row| row.entry()["state"] == "running"));
    let log = std::fs::read_to_string(&lines).expect("the log");
    assert!(log.contains("not up yet") && worker.try_wait().expect("a process").is_none(), "{log}");
    std::fs::remove_file(&lines).expect("the log");
}

// blueprint-test: R11-30.part-that-cannot-serve-ends-the-process
#[tokio::test]
async fn part_that_cannot_serve_ends_the_process() {
    let app = App::ready().await;
    let taken = std::net::TcpListener::bind("0.0.0.0:0").expect("a port");
    let port = taken.local_addr().expect("an address").port().to_string();
    for cpus in ["1", "2"] {
        let ended = ran(&app.settings, &[], &[("APP_ROLE", "api"), ("APP_CPUS", cpus), ("HTTP_PORT", &port)]).await;
        assert_eq!(ended.code, 1, "{}", ended.err);
    }
}

/// The command this update takes out of an outbox, after it was sent.
fn removed(bytes: &[u8]) -> Option<String> {
    const FIELD: &[u8] = b"\x02outbox.id\0";
    let at = bytes.windows(FIELD.len()).position(|w| w == FIELD)? + FIELD.len();
    let size = u32::from_le_bytes(bytes.get(at..at + 4)?.try_into().ok()?) as usize;
    String::from_utf8(bytes.get(at + 4..at + 3 + size)?.to_vec()).ok()
}

// blueprint-test: R11-14.two-workers-take-effect-once
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "full tier"]
async fn two_workers_take_effect_once() {
    const LOANS: usize = 40;
    const PAST: &str = "2020-01-01T00:00:00.000Z";
    let app = App::ready().await;
    let mails = crate::standin::StandIn::new(|_| crate::standin::Reply::new(202, json!({ "id": "m" }))).await;
    let env = [("APP_ROLE", "worker"), ("MAILER_BASE_URL", mails.url.as_str()), ("MAILER_API_KEY", "k"), ("MAILER_TOKEN", "k")];
    // A command stays in the outbox for two ticks after it was sent, so the other worker sends it too.
    let sent = [Arc::<Mutex<HashSet<String>>>::default(), Arc::default()];
    let mut settings = Vec::new();
    for sent in &sent {
        let (proxy, url) = Proxy::before(&app.settings.mongo_url).await;
        let sent = sent.clone();
        proxy.delay(20);
        proxy.rule(move |app, bytes| {
            let Some(id) = removed(bytes).filter(|_| app) else { return Act::Pass };
            sent.lock().expect("the commands").insert(id);
            Act::Wait(2 * crate::process::TICK)
        });
        settings.push(Settings { mongo_url: url, ..app.settings.clone() });
    }
    let files: Vec<_> = (0..2).map(|n| std::env::temp_dir().join(format!("worker-{n}-{}", uuid::Uuid::new_v4().simple()))).collect();
    let start = |(file, settings): (&std::path::PathBuf, &Settings)| {
        let own = [("OPS_HEARTBEAT", "/nowhere"), ("RUST_LOG", "info,app=debug")];
        process(settings, &[], &[&env[..], &own].concat()).stderr(std::fs::File::create(file).expect("a file")).spawn().expect("a worker")
    };
    let _workers: Vec<_> = files.iter().zip(&settings).map(start).collect();
    // Both read the feed of the manager before the first loan is there.
    let reads = |file| std::fs::read_to_string(file).expect("the log").lines().any(|l| l.contains("no handler takes this event") && l.contains("pm_loan_watch_1"));
    eventually("both workers read", || async {
        store_fact(&app.state.store, "/row/1", fact("test.row.a", json!({})), Vec::new()).await.expect("stored");
        files.iter().all(reads)
    })
    .await;
    for n in 0..LOANS {
        let loan = json!({ "copyId": format!("c{n}"), "readerId": format!("r{n}"), "email": "a@b.example", "title": "T", "remindAt": PAST, "dueAt": PAST });
        assert_eq!(app.post("/circulation/open-loan", &loan).await.status, 200);
    }
    let of = async |ty: &str| app.events().await.iter().filter(|e| e.ty.ends_with(ty)).count();
    let from = Instant::now();
    while of("fine-charged").await < LOANS || mails.asked().len() < LOANS {
        assert!(from.elapsed() < Duration::from_secs(120), "{} fines, {} mails", of("fine-charged").await, mails.asked().len());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!((of("borrower-reminded").await, of("loan-overdue").await, of("fine-charged").await), (LOANS, LOANS, LOANS));
    let both = sent[0].lock().expect("the commands").intersection(&sent[1].lock().expect("the commands")).count();
    assert!(both >= 10, "both workers sent only {both} of the commands");
    let health = app.get("/health").await.json();
    assert_eq!((&health["haltedSubscriptions"], &health["haltedProcesses"]), (&json!([]), &json!([])));
    let keys: Vec<String> = mails.asked().iter().map(|a| a.header("idempotency-key").to_owned()).collect();
    let different: std::collections::HashSet<&String> = keys.iter().collect();
    assert!(different.len() == LOANS && keys.len() <= 2 * LOANS, "{} keys, {} calls", different.len(), keys.len());
    for file in files {
        std::fs::remove_file(file).expect("the log");
    }
}
