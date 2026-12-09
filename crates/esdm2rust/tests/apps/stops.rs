//! What a process that is told to stop still does.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::io::AsyncWriteExt;

use crate::Settings;
use crate::kit::{App, Proxy, asks, eventually, free_port, process, terminate};
use crate::kit_store::event_store_url;
use crate::standin::{Reply, StandIn};

async fn api(settings: &Settings) -> (tokio::process::Child, u16) {
    let port = free_port();
    let env = [("APP_ROLE", "api"), ("APP_CPUS", "2"), ("HTTP_PORT", &port.to_string())];
    let api = process(settings, &[], &env).stderr(std::process::Stdio::null()).spawn().expect("an api");
    eventually("the api answers", || async { asks(port, "GET", "/health", "").await.is_some_and(|(status, _)| status == 200) }).await;
    (api, port)
}

fn company(id: &str) -> serde_json::Value {
    json!({ "id": id, "name": "Firma", "email": "firma@example.org" })
}

// blueprint-test: R11-12.stopped-worker-sends-nothing-twice
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopped_worker_sends_nothing_twice() {
    let app = App::ready().await;
    let mails = StandIn::new(|_| Reply::new(201, json!({ "messageId": "m" })).late(Duration::from_millis(1_500))).await;
    for n in 0..3 {
        assert_eq!(app.post("/listing/list-company", &company(&format!("c{n}"))).await.status, 200);
    }
    let env = [("APP_ROLE", "worker"), ("POSTBOX_BASE_URL", mails.url.as_str()), ("POSTBOX_API_KEY", "k")];
    let worker = || process(&app.settings, &[], &env).stderr(std::process::Stdio::null()).spawn().expect("a worker");
    let mut first = worker();
    eventually("three calls run", || async { mails.asked().len() == 3 }).await;
    terminate(&first);
    let ended = tokio::time::timeout(Duration::from_secs(8), first.wait()).await.expect("an end within 8 s").expect("a process");
    assert_eq!(ended.code(), Some(0));
    let _second = worker();
    tokio::time::sleep(Duration::from_secs(6)).await;
    assert_eq!(mails.asked().len(), 3);
}

// blueprint-test: R11-22.stored-commands-are-answered-on-a-stop
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stored_commands_are_answered_on_a_stop() {
    let app = App::ready().await;
    let mut settings = app.settings.clone();
    let (proxy, url) = Proxy::before(event_store_url(&mut settings)).await;
    *event_store_url(&mut settings) = url;
    let (mut api, port) = api(&settings).await;
    proxy.delay(500);
    let answered = Arc::<Mutex<HashSet<String>>>::default();
    let clients: Vec<_> = (0..40)
        .map(|_| {
            let answered = answered.clone();
            tokio::spawn(async move {
                loop {
                    let id = uuid::Uuid::new_v4().to_string();
                    match asks(port, "POST", "/listing/list-company", &company(&id).to_string()).await {
                        Some((200, _)) => drop(answered.lock().expect("the answers").insert(id)),
                        _ => tokio::time::sleep(Duration::from_millis(20)).await,
                    }
                }
            })
        })
        .collect();
    eventually("60 answers", || async { answered.lock().expect("the answers").len() >= 60 }).await;
    terminate(&api);
    let ended = tokio::time::timeout(Duration::from_secs(20), api.wait()).await.expect("an end").expect("a process");
    tokio::time::sleep(Duration::from_millis(500)).await;
    clients.iter().for_each(tokio::task::JoinHandle::abort);
    assert_eq!(ended.code(), Some(0));
    let answered = answered.lock().expect("the answers").clone();
    let silent: Vec<String> = app.events().await.into_iter().map(|e| e.data["id"].as_str().expect("an id").to_owned()).filter(|id| !answered.contains(id)).collect();
    assert!(silent.is_empty(), "{} of {} stored without an answer", silent.len(), answered.len());
}

// blueprint-test: R11-22.stop-ends-at-its-deadline
#[tokio::test]
async fn stop_ends_at_its_deadline() {
    let app = App::ready().await;
    let (mut api, port) = api(&app.settings).await;
    let mut line = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.expect("a connection");
    line.write_all(b"POST /listing/list-company HTTP/1.1\r\nhost: app\r\ncontent-type: application/json\r\ncontent-length: 100\r\n\r\n{").await.expect("a head");
    tokio::time::sleep(Duration::from_millis(300)).await;
    terminate(&api);
    let from = Instant::now();
    let ended = tokio::time::timeout(Duration::from_secs(20), api.wait()).await.expect("an end").expect("a process");
    assert_eq!(ended.code(), Some(0));
    assert!((7.5..15.0).contains(&from.elapsed().as_secs_f64()), "{:?}", from.elapsed());
}
