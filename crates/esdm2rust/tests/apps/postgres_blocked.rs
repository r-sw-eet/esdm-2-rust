//! The api as a process of its own while PostgreSQL stands still.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::kit::{App, asks, eventually, free_port, process};
use crate::kit_store::{SESSIONS, beside, count, locked};
use crate::store::APPEND_LOCK;

/// The api with two HTTP threads, once it takes commands.
async fn api(app: &App) -> (tokio::process::Child, u16) {
    let port = free_port();
    let api = process(&app.settings, &[], &[("APP_ROLE", "api"), ("APP_CPUS", "2"), ("HTTP_PORT", &port.to_string())]).stderr(std::process::Stdio::null()).spawn().expect("an api");
    eventually("the api answers", || async { asks(port, "GET", "/health", "").await.is_some_and(|(status, _)| status == 200) }).await;
    (api, port)
}

async fn add(port: u16) -> Option<(u16, String)> {
    let task = json!({ "id": uuid::Uuid::new_v4().to_string(), "title": "T" });
    asks(port, "POST", "/tasks/add-task", &task.to_string()).await
}

fn code((status, text): &(u16, String)) -> (u16, String) {
    let body: Value = serde_json::from_str(text).unwrap_or_default();
    (*status, body["details"]["errorCode"].as_str().unwrap_or_default().to_owned())
}

// blueprint-test: R11-5.blocked-table-stays-within-the-bound
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocked_table_stays_within_the_bound() {
    let app = App::ready().await;
    let test = beside(&app.settings).await;
    let before: String = sqlx::query_scalar("SELECT clock_timestamp()::text").fetch_one(&test).await.expect("a time");
    let sessions = format!("{SESSIONS} AND backend_start > '{before}'");
    let (_api, port) = api(&app).await;
    assert_eq!(add(port).await.map(|a| a.0), Some(200));
    let (stop, answers, stored) = (Arc::new(AtomicBool::new(false)), Arc::<Mutex<BTreeMap<(u16, String), usize>>>::default(), Arc::<Mutex<Option<Instant>>>::default());
    let holding = locked(&app.settings).await;
    let callers: Vec<_> = (0..60)
        .map(|n| {
            let (stop, answers, stored) = (stop.clone(), answers.clone(), stored.clone());
            tokio::spawn(async move {
                while !stop.load(Ordering::SeqCst) {
                    let told = if n < 40 { add(port).await } else { asks(port, "POST", "/tasks/rename-task", &json!({ "id": uuid::Uuid::new_v4().to_string(), "title": "T" }).to_string()).await };
                    let told = told.expect("an answer");
                    if n < 40 && told.0 == 200 {
                        *stored.lock().expect("the time") = Some(Instant::now());
                    }
                    *answers.lock().expect("the answers").entry(code(&told)).or_default() += 1;
                }
            })
        })
        .collect();
    let most = Arc::new(Mutex::new(0));
    let (watched, pool, counted) = (most.clone(), test.clone(), sessions.clone());
    let watch = tokio::spawn(async move {
        loop {
            let now = count(&pool, &counted).await;
            {
                let mut most = watched.lock().expect("the most");
                *most = now.max(*most);
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });
    tokio::time::sleep(Duration::from_secs(45)).await;
    drop(holding);
    let freed = Instant::now();
    tokio::time::sleep(Duration::from_secs(5)).await;
    stop.store(true, Ordering::SeqCst);
    for caller in callers {
        caller.await.expect("a caller");
    }
    while stored.lock().expect("the time").is_none_or(|at| at < freed) {
        assert!(freed.elapsed() < Duration::from_secs(60), "nothing is stored");
        if add(port).await.is_some_and(|a| a.0 == 200) {
            break;
        }
    }
    tokio::time::sleep(Duration::from_secs(30)).await;
    watch.abort();
    let known = [(200, ""), (409, "ILLEGAL_TRANSITION"), (503, "STORE_UNAVAILABLE")].map(|(status, code)| (status, code.to_owned()));
    let answers = answers.lock().expect("the answers").clone();
    assert!(answers.keys().all(|answer| known.contains(answer)), "{answers:?}");
    let most = *most.lock().expect("the most");
    assert!(most <= 11, "{most} sessions");
    let left = count(&test, &sessions).await;
    let waiting = count(&test, &format!("{sessions} AND wait_event_type = 'Lock'")).await;
    assert!(left <= 10 && waiting == 0, "{left} sessions, {waiting} wait");
}

// blueprint-test: R11-11.wait-in-the-queue-counts
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "full tier"]
async fn wait_in_the_queue_counts() {
    let app = App::ready().await;
    let test = beside(&app.settings).await;
    let (_api, port) = api(&app).await;
    let mut holding = test.begin().await.expect("a transaction");
    sqlx::query("SELECT pg_advisory_xact_lock($1)").bind(APPEND_LOCK).execute(&mut *holding).await.expect("the lock");
    let from = Instant::now();
    let later = async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        futures::future::join_all((0..8).map(|_| add(port))).await
    };
    let (first, others) = tokio::join!(add(port), later);
    assert!(from.elapsed() < Duration::from_secs(35), "{:?}", from.elapsed());
    for answer in others.into_iter().chain([first]) {
        assert_eq!(code(&answer.expect("an answer")), (503, "STORE_UNAVAILABLE".to_owned()));
    }
    holding.rollback().await.expect("no lock");
    assert_eq!(add(port).await.map(|a| a.0), Some(200));
}
