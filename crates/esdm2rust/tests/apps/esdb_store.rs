use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use serde_json::{Value, json};

use crate::Settings;
use crate::error::ApiError;
use crate::failure::{Failure, pauses};
use crate::feeds::Follower;
use crate::kit::{App, Container, Fact, check, fact, fresh, judged, load, ops, store_fact, value};
use crate::standin::{Asked, End, Reply, StandIn, end, item, refused, verified};
use crate::store::{AppendError, Store, classify};

fn at(url: &str) -> Store {
    Store::at(url.parse().expect("a URL"), "token", "https://it")
}

/// Answers in turn; the last one stays.
fn in_turn(replies: Vec<Reply>) -> impl Fn(&Asked) -> Reply + Send + Sync + 'static {
    let next = AtomicUsize::new(0);
    move |_| replies[next.fetch_add(1, Ordering::SeqCst).min(replies.len() - 1)].clone()
}

// blueprint-test: R3-9.probe-knows-the-store-by-its-token-answer
#[tokio::test]
async fn probe_knows_the_store_by_its_token_answer() {
    let other = Reply::new(200, json!({ "type": "something.else" }));
    let server = StandIn::new(in_turn(vec![Reply::new(200, "ok").without_headers(), other, verified().without_headers(), Reply::new(401, "unauthorized"), Reply::new(200, "").ends(End::Open)])).await;
    let mut seen = Vec::new();
    for _ in 0..5 {
        seen.push(judged(at(&server.url).check()).await);
    }
    assert_eq!(seen.iter().map(|(kind, _)| *kind).collect::<Vec<_>>(), ["misconfigured", "misconfigured", "ok", "misconfigured", "transient"]);
    assert!((9.9..=12.0).contains(&seen[4].1.as_secs_f64()), "{:?}", seen[4].1);
    assert!(server.asked().iter().all(|a| (a.method.as_str(), a.path.as_str()) == ("POST", "/api/v2/system/verify-token")));
    assert!(server.asked().iter().all(|a| a.header("content-type") == "application/json" && a.json() == json!({})));
}

/// The answer 200 of a store that is there, yet refuses the check itself.
#[tokio::test]
async fn refused_token_check_is_judged_by_its_code() {
    for (code, want) in [("server-shutting-down", "transient"), ("indexes-rebuilding", "transient"), ("license-invalid", "misconfigured")] {
        let error = json!({ "code": format!("https://docs.eventsourcingdb.io/errors/{code}"), "description": "refused", "details": {} });
        let server = StandIn::new(move |_| Reply::new(200, item("error", &error))).await;
        assert_eq!(judged(at(&server.url).check()).await.0, want, "{code}");
    }
}

/// What the app makes of these answers to a write, one after the other.
async fn judges_writes(replies: &[(Reply, &str)]) {
    let server = StandIn::new(in_turn(replies.iter().map(|(reply, _)| reply.clone()).collect())).await;
    let store = at(&server.url);
    let mut wrong = Vec::new();
    for (reply, want) in replies {
        let got = match store_fact(&store, "/row/1", fact("test.row.a", json!({})), Vec::new()).await {
            Err(AppendError::PreconditionFailed(_)) => "conflict",
            Err(AppendError::MalformedSubject) => "malformed",
            other => judged(async { other.map_err(|e| Failure::from(e.into_api(|| ApiError::concurrency_conflict("probe")))) }).await.0,
        };
        if got != *want {
            wrong.push(format!("{got}, not {want}: {} {}", reply.status, reply.body));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    let asked = server.asked();
    assert_eq!(asked.iter().filter(|a| (a.method.as_str(), a.path.as_str()) == ("POST", "/api/v2/data/write-events")).count(), replies.len(), "{asked:?}");
    assert!(asked.iter().all(|a| a.path.starts_with("/api/v2/")), "{asked:?}");
}

// blueprint-test: R3-9.answers-are-classified-by-status-and-body
#[tokio::test]
async fn answers_are_classified_by_status_and_body() {
    let mut replies = vec![
        (Reply::new(200, line(1) + &end()), "ok"),
        // Without its last line the answer was cut, whatever came before.
        (Reply::new(200, line(1)), "transient"),
        (Reply::new(200, ""), "transient"),
        (Reply::new(401, "unauthorized"), "misconfigured"),
        (Reply::new(429, "slow down"), "transient"),
        (Reply::new(503, "away"), "transient"),
        (Reply::new(503, "away").without_headers(), "transient"),
        (Reply::new(400, "bad request"), "counted"),
        (Reply::new(413, "request body is too large"), "counted"),
        // Only the code tells a lost race, never a status or a text.
        (Reply::new(409, "state conflict: precondition failed"), "counted"),
    ];
    let codes = [
        ("precondition-violated", "conflict"),
        ("subject-malformed", "malformed"),
        ("event-schema-violated", "counted"),
        ("event-too-large", "counted"),
        ("query-too-long", "counted"),
        ("license-invalid", "misconfigured"),
        ("capacity-exceeded", "misconfigured"),
        ("query-malformed", "counted"),
        ("query-unevaluable", "counted"),
        ("no-code-of-today", "counted"),
        ("store-read-only", "transient"),
        ("disk-full", "transient"),
        ("restore-in-progress", "transient"),
        ("store-failed", "transient"),
        ("indexes-rebuilding", "transient"),
        ("server-shutting-down", "transient"),
    ];
    replies.extend(codes.map(|(code, want)| (refused(code, "refused"), want)));
    judges_writes(&replies).await;
}

async fn stored(store: &Store) -> Result<(), Failure> {
    let written = store_fact(store, "/row/a", fact("test.row.a", json!({})), Vec::new()).await;
    written.map_err(|e| Failure::from(e.into_api(|| ApiError::concurrency_conflict("probe"))))
}

/// The connection ends in order, so only the missing last line tells that more events were to come.
// blueprint-test: R14-1.answer-without-its-end-is-cut-off
#[tokio::test]
async fn read_without_its_last_line_is_not_whole() {
    let row = |id: i64| item("row", &json!({ "value": { "id": id.to_string(), "type": "test.row.a", "data": { "payload": {} } } }));
    let (events, rows) = (line(1) + &line(2), row(1) + &row(2));
    for (last, whole) in [(String::new(), false), ("{\"type\":\"ev".to_owned(), false), (end(), true)] {
        let (events, rows) = (events.clone() + &last, rows.clone() + &last);
        let full = StandIn::new(move |asked| Reply::new(200, if asked.path.ends_with("/run-eventql-query") { &rows } else { &events })).await;
        let none = StandIn::new(move |_| Reply::new(200, &last)).await;
        let (full, none) = (at(&full.url), at(&none.url));
        let seen = [
            ("append", judged(stored(&full)).await.0),
            ("load", judged(async { full.load::<Fact>("/row/a").await.map(|l| assert_eq!(l.events.len(), 2)).map_err(|e| classify(&e)) }).await.0),
            ("query", judged(async { full.query("true").await.map(|rows| assert_eq!(rows.len(), 2)).map_err(|e| classify(&e)) }).await.0),
            ("recent", judged(async { full.recent(50).await.map(|all| assert_eq!(all.len(), 2)).map_err(|e| classify(&e)) }).await.0),
            ("load of none", judged(async { none.load::<Fact>("/row/a").await.map(|l| assert!(l.events.is_empty())).map_err(|e| classify(&e)) }).await.0),
            ("exists", judged(async { none.exists("/row/a").await.map(|there| assert!(!there)).map_err(|e| classify(&e)) }).await.0),
            ("head", judged(async { none.head().await.map(|head| assert_eq!(head, None)) }).await.0),
            ("hash_at", judged(async { none.hash_at("1").await.map(|hash| assert_eq!(hash, None)) }).await.0),
        ];
        assert!(seen.iter().all(|(_, kind)| *kind == if whole { "ok" } else { "transient" }), "{whole}: {seen:?}");
    }
}

// blueprint-test: R3-9.probe-passes-on-the-real-store
#[tokio::test]
async fn probe_passes_on_the_real_store() {
    let app = App::starting().await;
    assert_eq!(judged(app.state.store.check()).await.0, "ok");
    let other = Store::at(app.settings.esdb_url.parse().expect("a URL"), "not-the-token", "https://it");
    assert_eq!(judged(other.check()).await.0, "misconfigured");
}

/// A stand-in that is an empty EventSourcingDB until told otherwise.
fn empty_store(asked: &Asked) -> Reply {
    match asked.path.as_str() {
        "/api/v2/system/verify-token" => verified(),
        "/api/v2/data/observe-events" => Reply::new(200, "").ends(End::Beating),
        _ => Reply::new(200, end()),
    }
}

async fn app_at(url: &str) -> App {
    let (settings, _) = fresh().await;
    App::on(Settings { esdb_url: url.to_owned(), ..settings }, None).await
}

// blueprint-test: R3-9.ping-is-never-called
#[tokio::test]
async fn ping_is_never_called() {
    let server = StandIn::new(empty_store).await;
    let app = app_at(&server.url).await;
    let at_boot = server.asked().len();
    let health = app.get("/health").await;
    assert_eq!((health.status, &health.json()["status"]["eventStore"]), (200, &json!("OK")));
    let asked = server.asked();
    assert!(at_boot > 0 && asked.len() > at_boot);
    assert!(asked.iter().all(|a| !a.path.ends_with("/ping") && !a.path.starts_with("/api/v1")), "{asked:?}");
}

// blueprint-test: R3-1.other-store-errors-stay-errors
#[tokio::test]
async fn other_store_errors_stay_errors() {
    let reply = Arc::<Mutex<Option<Reply>>>::default();
    let next = reply.clone();
    let server = StandIn::new(move |asked| next.lock().expect("a reply").clone().unwrap_or_else(|| empty_store(asked))).await;
    let app = app_at(&server.url).await;
    app.place().await;
    let (away, broken) = ((503, "STORE_UNAVAILABLE"), (500, "INTERNAL_SERVER_ERROR"));
    for (answer, want) in [(Reply::new(400, "invalid request body"), broken), (refused("order-unknown", "order is unknown"), broken), (refused("indexes-rebuilding", "the indexes are rebuilt"), away), (Reply::new(500, "broken"), away), (Reply::none(End::Broken), away)] {
        *reply.lock().expect("a reply") = Some(answer);
        let refused = app.post("/fines/pay-fine", &json!({ "id": "x1", "paidOn": "2026-01-01" })).await;
        assert_eq!(refused.refusal(), (want.0, want.1.to_owned()), "{}", refused.text);
    }
}

async fn first<T>(stream: impl futures::Stream<Item = Result<T, Failure>> + Unpin) -> Result<(), Failure> {
    let mut stream = stream;
    stream.next().await.transpose().map(|_| ())
}

// blueprint-test: S4.silent-eventsourcingdb-ends-the-call
#[tokio::test]
async fn silent_eventsourcingdb_ends_the_call() {
    let server = StandIn::new(|_| Reply::none(End::Open)).await;
    let store = at(&server.url);
    let append = async {
        match store_fact(&store, "/row/1", fact("test.row.a", json!({})), Vec::new()).await {
            Err(AppendError::Store(error)) => Err::<(), _>(classify(&error)),
            other => panic!("{other:?}"),
        }
    };
    let feed = async { first(store.observe(None).await?).await };
    let load = async { store.load::<Fact>("/row/1").await.map(|_| ()).map_err(|e| classify(&e)) };
    let query = async { store.query("e.type == 'test.row.a'").await.map(|_| ()).map_err(|e| classify(&e)) };
    let recent = async { store.recent(50).await.map(|_| ()).map_err(|e| classify(&e)) };
    let (a, b, c, d, e, f, g) = tokio::join!(judged(load), judged(append), judged(query), judged(store.head()), judged(recent), judged(store.check()), judged(feed));
    for (name, (kind, took)) in ["load", "append", "query", "head", "recent", "probe", "feed"].iter().zip([a, b, c, d, e, f, g]) {
        assert!(kind == "transient" && (9.9..=12.0).contains(&took.as_secs_f64()), "{name}: {kind} after {took:?}");
    }
    let app = App::starting().await;
    let mut quiet = app.state.store.observe(None).await.expect("a feed");
    let ended = tokio::time::timeout(Duration::from_secs(25), quiet.next()).await;
    assert!(ended.is_err(), "the quiet feed ended");
    store_fact(&app.state.store, "/row/1", fact("test.row.a", json!({})), Vec::new()).await.expect("stored");
    assert!(quiet.next().await.expect("an event").is_ok());
}

fn line(id: i64) -> String {
    item("event", &json!({
        "specversion": "1.0", "id": id.to_string(), "time": "2026-01-01T00:00:00Z", "source": "https://it", "subject": "/row/a", "type": "test.row.a",
        "datacontenttype": "application/json", "data": { "payload": {}, "nimbusMeta": {} }, "hash": "0".repeat(64), "predecessorhash": "0".repeat(64),
        "traceparent": null, "tracestate": null,
    }))
}

/// The events 1, 2, 3 after the id a feed asks for.
fn feed3(asked: &Asked, most: usize) -> String {
    let after: i64 = asked.json()["options"]["lowerBound"]["id"].as_str().and_then(|id| id.parse().ok()).unwrap_or_default();
    (after + 1..=3).take(most).map(line).collect()
}

/// The event a feed stands at, for its question whether the store is still the same.
fn stood_at(asked: &Asked) -> Option<Reply> {
    let id = asked.json()["options"]["lowerBound"]["id"].as_str().and_then(|id| id.parse().ok());
    asked.path.ends_with("/read-events").then(|| Reply::new(200, line(id.unwrap_or(3)) + &end()))
}

/// A feed whose request is dropped once and whose body breaks off twice after one whole event.
fn breaking() -> impl Fn(&Asked) -> Reply + Send + Sync + 'static {
    let calls = AtomicUsize::new(0);
    move |asked| {
        stood_at(asked).unwrap_or_else(|| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => Reply::none(End::Broken),
            1 | 2 => Reply::new(200, feed3(asked, 1)).ends(End::Broken),
            _ => Reply::new(200, feed3(asked, 3)).ends(End::Open),
        })
    }
}

async fn survives(server: StandIn) {
    pauses::record();
    let app = App::starting().await;
    let feed = Follower::start(&at(&server.url), &app.state.db).await;
    feed.until("running", Some(3)).await;
    assert_eq!(feed.seen(), [1, 2, 3]);
    let shown = feed.shown();
    assert!(shown.iter().all(|(_, attempts)| *attempts == 0), "{shown:?}");
    assert!(pauses::taken().len() >= 3, "{:?}", pauses::taken());
}

// blueprint-test: R6-7.feed-transport-failure-is-transient
#[tokio::test]
async fn feed_transport_failure_is_transient() {
    survives(StandIn::new(breaking()).await).await;
}

// blueprint-test: R6-7.tls-peer-close-is-transient
#[tokio::test]
async fn tls_peer_close_is_transient() {
    survives(StandIn::with_tls("", breaking()).await).await;
}

// blueprint-test: R6-7.feed-protocol-violation-counts
#[tokio::test]
async fn feed_protocol_violation_counts() {
    pauses::record();
    for server in [StandIn::new(|_| Reply::raw("NOT HTTP AT ALL\r\n\r\n")).await, StandIn::with_tls("other-", breaking()).await] {
        let app = App::starting().await;
        let feed = Follower::start(&at(&server.url), &app.state.db).await;
        let status = feed.until("halted", None).await;
        assert_eq!((&status["attempts"], feed.seen()), (&json!(3), Vec::new()), "{status}");
    }
}

// blueprint-test: P1002-10.broken-stream-hands-over-what-came-before
#[tokio::test]
async fn broken_stream_hands_over_what_came_before() {
    pauses::record();
    for (then, state, attempts) in [(Reply::none(End::Broken), "retrying", 0), (Reply::new(401, "unauthorized"), "halted", 3)] {
        let calls = AtomicUsize::new(0);
        let server = StandIn::new(move |asked| match calls.fetch_add(1, Ordering::SeqCst) {
            0 => Reply::new(200, feed3(asked, 2)).ends(End::Broken),
            _ => then.clone(),
        })
        .await;
        let app = App::starting().await;
        let feed = Follower::start(&at(&server.url), &app.state.db).await;
        let status = feed.until(state, Some(2)).await;
        assert_eq!((&status["attempts"], feed.seen()), (&json!(attempts), vec![1, 2]), "{status}");
    }
}

// blueprint-test: R7-14.verify-is-a-usage-error-on-eventsourcingdb
#[tokio::test]
async fn verify_is_a_usage_error_on_eventsourcingdb() {
    let (settings, _) = fresh().await;
    let ended = ops(&settings, &["verify"]).await;
    assert_eq!((ended.code, ended.out.as_str()), (64, ""));
    assert!(ended.err.starts_with("usage: ops status") && !ended.err.contains("verify"), "{}", ended.err);
}

// blueprint-test: V.store-time
#[tokio::test]
async fn v_store_time() {
    let suite = load("store-time", &["time"], &[]);
    let mut read = std::collections::HashMap::new();
    for case in &suite.cases {
        let body = line(1).replace("2026-01-01T00:00:00Z", case.input["time"].as_str().expect("a time"));
        let server = StandIn::new(move |_| Reply::new(200, &body).ends(End::Open)).await;
        let event = at(&server.url).observe(None).await.expect("a feed").next().await.expect("an event").expect("an event");
        read.insert(case.id.clone(), Value::from(crate::process::iso(*event.time())));
    }
    check("store-time", &suite.cases, |case| value(read[&case.id].clone()));
}

/// The store refuses every event of the type from now on.
async fn break_schema_of(app: &App, ty: &str) {
    let schema = json!({ "type": "object", "properties": { "payload": { "type": "object", "properties": { "grade": { "type": "string" } }, "required": ["grade"] } }, "required": ["payload"] });
    let request = reqwest::Client::new().post(format!("{}/api/v2/data/register-event-schema", app.settings.esdb_url)).bearer_auth(&app.settings.esdb_token);
    let answer = request.json(&json!({ "type": ty, "schema": schema })).send().await.expect("an answer");
    let (status, items) = (answer.status(), answer.text().await.expect("a body"));
    let types: Vec<Value> = items.lines().filter_map(|line| serde_json::from_str::<Value>(line).ok()).map(|item| item["type"].clone()).filter(|ty| ty != "heartbeat").collect();
    assert!(status.is_success() && types == ["event", "end"], "{status}: {items}");
}

/// The subjects of every append from now on.
fn appends() -> Arc<Mutex<Vec<String>>> {
    let appends = Arc::<Mutex<Vec<String>>>::default();
    let seen = appends.clone();
    crate::store::hook::before_append(move |subject| {
        seen.lock().expect("the appends").push(subject);
        Box::pin(async {})
    });
    appends
}

// blueprint-test: P1002-14.schema-conflict-of-a-reaction-counts
#[tokio::test]
async fn schema_conflict_of_a_reaction_counts() {
    use crate::stage::{Acts, Stage, base, charge};
    pauses::record();
    let stage = Stage::with(Acts { really: true, ..Acts::new() }).await;
    for ty in ["library.fine.fine-charged", "library.copy.copy-added"] {
        break_schema_of(&stage.app, ty).await;
    }
    let seen = appends();
    let count = |start: &str| seen.lock().expect("the appends").iter().filter(|s| s.starts_with(start)).count();
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.quiet().await;
    let halted = stage.read().await["halted"].take();
    assert_eq!((count("/fine/"), &halted["attempts"]), (3, &json!(3)), "{halted}");
    assert!(halted["error"].as_str().is_some_and(|e| e.contains("schema")), "{halted}");
    let state = &stage.app.state;
    tokio::spawn(crate::projection::run(state.clone(), "policy_stock_first_copy_1", crate::policies::on_stock_first_copy, crate::policies::key_stock_first_copy));
    crate::reactions::cataloged(&stage.app, "t1").await;
    let shown = || async { state.subscriptions.all().await.expect("the status").iter().map(|s| s.entry()).find(|s| s["id"] == "policy_stock_first_copy_1").expect("a subscription") };
    crate::kit::eventually("the policy halts", || async { shown().await["state"] == "halted" }).await;
    let policy = shown().await;
    assert_eq!((count("/copy/"), &policy["attempts"]), (3, &json!(3)));
    assert!(policy["error"].as_str().is_some_and(|e| e.contains("schema")), "{policy}");
}

// blueprint-test: P1002-14.schema-conflict-is-not-a-lost-race
#[tokio::test]
async fn schema_conflict_is_not_a_lost_race() {
    let app = App::ready().await;
    break_schema_of(&app, "library.fine.fine-charged").await;
    let seen = appends();
    let answer = app.post("/fines/charge-fine", &json!({ "id": "f1", "loanId": "l1", "readerId": "r1", "amount": 200 })).await;
    assert_eq!((answer.status, answer.json()["error"].clone()), (500, json!("INTERNAL_SERVER_ERROR")));
    assert_eq!(seen.lock().expect("the appends").len(), 1);
}

// blueprint-test: S5.each-command-is-one-write-request
#[tokio::test]
async fn each_command_is_one_write_request() {
    use crate::kit::{Act, Proxy};
    let app = App::ready().await;
    for id in ["t1", "t1", "t1", "t2", "t2"] {
        crate::reactions::cataloged(&app, id).await;
    }
    let mut settings = app.settings.clone();
    let (proxy, url) = Proxy::before(&settings.esdb_url).await;
    settings.esdb_url = url;
    let sent = Arc::<Mutex<String>>::default();
    let seen = sent.clone();
    proxy.rule(move |from_app, bytes| {
        if from_app {
            seen.lock().expect("the requests").push_str(&String::from_utf8_lossy(bytes));
        }
        Act::Pass
    });
    let behind = crate::stores(&settings).await.expect("the stores");
    tokio::spawn(crate::projection::run(behind, "policy_stock_first_copy_1", crate::policies::on_stock_first_copy, crate::policies::key_stock_first_copy));
    let copies = || async { app.events().await.into_iter().filter(|e| e.ty == "library.copy.copy-added").collect::<Vec<_>>() };
    crate::kit::eventually("five copies", || async { copies().await.len() == 5 }).await;
    let sent = sent.lock().expect("the requests").clone();
    let writes = sent.lines().filter(|line| line.contains("write-events")).count();
    assert_eq!((writes, sent.matches("\"type\":\"library.copy.copy-added\"").count()), (5, 5), "{}", sent.lines().filter(|l| l.contains("HTTP/")).collect::<Vec<_>>().join("\n"));
    for title in ["t1", "t2"] {
        let causes: Vec<u64> = copies().await.iter().filter(|e| e.data["titleId"] == title).map(|e| e.causation.as_str().and_then(|c| c.split(':').nth(1)).and_then(|id| id.parse().ok()).expect("a cause")).collect();
        assert!(causes.len() > 1 && causes.is_sorted(), "{causes:?}");
    }
}

// blueprint-test: R11-20.too-large-event-of-a-reaction-counts
#[tokio::test]
async fn too_large_event_of_a_reaction_counts() {
    pauses::record();
    let app = App::ready().await;
    for n in 1..=3 {
        store_fact(&app.state.store, "/row/1", fact("test.row.a", json!({ "n": n })), Vec::new()).await.expect("an event");
    }
    let ids: Vec<String> = app.events().await.into_iter().map(|e| e.id).collect();
    let (second, handled) = (ids[1].clone(), Arc::<Mutex<Vec<String>>>::default());
    let noted = handled.clone();
    let handle = move |state: crate::AppState, event: crate::store::Event| {
        let (large, noted) = (event.id() == second && event.subject() == "/row/1", noted.clone());
        async move {
            if large {
                let written = store_fact(&state.store, "/big/1", fact("test.row.b", json!({ "text": "x".repeat(100_000) })), Vec::new()).await;
                written.map_err(|error| Failure::from(error.into_api(|| ApiError::concurrency_conflict("probe"))))?;
            }
            noted.lock().expect("the events").push(event.id().to_owned());
            Ok::<(), Failure>(())
        }
    };
    let id = "policy_stock_first_copy_1";
    tokio::spawn(crate::projection::run(app.state.clone(), id, handle, |event| (event.subject() == "/row/1").then(|| "row".to_owned())));
    let shown = async || app.state.subscriptions.all().await.expect("the status").iter().map(|s| s.entry()).find(|s| s["id"] == id).expect("a subscription");
    crate::kit::eventually("the subscription halts", || async { shown().await["state"] == "halted" }).await;
    let halted = shown().await;
    assert_eq!((&halted["attempts"], &halted["event"]["id"]), (&json!(3), &json!(ids[1])));
    assert!(halted["error"].as_str().is_some_and(|e| e.contains("event is too large")), "{halted}");
    assert_eq!(ops(&app.settings, &["skip", id, &ids[1]]).await.code, 0);
    crate::kit::eventually("the subscription runs", || async { shown().await["state"] == "running" && handled.lock().expect("the events").len() == 2 }).await;
    assert_eq!(*handled.lock().expect("the events"), [ids[0].clone(), ids[2].clone()]);
}

// blueprint-test: R11-10.stream-that-opens-and-fails-goes-on-counting
#[tokio::test]
async fn stream_that_opens_and_fails_goes_on_counting() {
    pauses::each_lasts(Duration::from_millis(50));
    let (settings, _container) = fresh().await;
    let db = crate::app::read_store(&settings).await.expect("a client");
    let server = StandIn::new(|_| Reply::new(200, "").ends(End::Short)).await;
    let feed = Follower::start(&at(&server.url), &db).await;
    let mut since = std::collections::HashSet::new();
    while pauses::taken().len() < 8 {
        let status = feed.status().await;
        if status["state"] == "retrying" {
            since.insert(status["since"].to_string());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let taken: Vec<u128> = pauses::taken().iter().take(8).map(Duration::as_millis).collect();
    assert_eq!(taken, [500, 1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000]);
    assert_eq!(since.len(), 1, "{since:?}");
    let shown: Vec<_> = feed.shown().into_iter().skip_while(|(state, _)| state == "running").collect();
    assert_eq!(shown, [("retrying".to_owned(), 0)]);
}

/// The app on a store that keeps its events over a restart, behind a proxy.
async fn on_lasting_store(options: &[&str]) -> (App, crate::kit::Proxy, Container) {
    let (container, url) = Container::lasting(options).await;
    let (proxy, url) = crate::kit::Proxy::before(&url).await;
    let name = format!("t{}", uuid::Uuid::new_v4().simple());
    let settings = crate::kit_store::settings(url, Container::LASTING_TOKEN.to_owned(), crate::kit::env("ESDM_IT_MONGO_URL"), name);
    let app = App::on(settings, None).await;
    app.place().await;
    (app, proxy, container)
}

async fn charged(app: &App) -> (u16, String) {
    let answer = app.post("/fines/charge-fine", &json!({ "id": "f9", "loanId": "l9", "readerId": "r9", "amount": 200 })).await;
    if answer.status == 200 { (200, String::new()) } else { answer.refusal() }
}

#[tokio::test]
async fn read_only_store_is_an_outage() {
    use crate::stage::{Acts, Stage, base, charge};
    pauses::each_lasts(Duration::from_millis(20));
    let (app, proxy, container) = on_lasting_store(&[]).await;
    let stage = Stage::on(app, Acts { really: true, ..Acts::new() }).await;
    let (app, state) = (&stage.app, &stage.app.state);
    crate::reactions::cataloged(app, "t1").await;
    let enable = format!("{}/api/v2/management/enable-read-only-mode", app.settings.esdb_url);
    let enabled = reqwest::Client::new().post(enable).bearer_auth(&app.settings.esdb_token).send().await.expect("an answer");
    assert!(enabled.status().is_success());
    let seen = appends();
    let tries = |start: &str| seen.lock().expect("the appends").iter().filter(|s| s.starts_with(start)).count();
    let answered = charged(app).await;
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    tokio::spawn(crate::projection::run(state.clone(), "policy_stock_first_copy_1", crate::policies::on_stock_first_copy, crate::policies::key_stock_first_copy));
    let policy = || async { state.subscriptions.all().await.expect("the status").iter().map(|s| s.entry()).find(|s| s["id"] == "policy_stock_first_copy_1").expect("a subscription") };
    crate::kit::eventually("both tried six times or halted", || async {
        stage.tick().await;
        let halted = policy().await["state"] == "halted" || !stage.halts().await.is_empty();
        halted || (tries("/copy/") >= 6 && tries("/fine/") >= 7)
    })
    .await;
    let shown = policy().await;
    let seen = (answered, shown["state"].as_str(), shown["attempts"].as_i64(), stage.halts().await);
    assert_eq!(seen, ((503, "STORE_UNAVAILABLE".to_owned()), Some("retrying"), Some(0), Vec::new()), "{shown}");
    let url = container.restarted().await;
    proxy.leads_to(&url);
    crate::kit::eventually("the store takes both", || async {
        stage.tick().await;
        policy().await["state"] == "running" && stage.read().await["outbox"].as_array().is_none_or(Vec::is_empty)
    })
    .await;
    assert_eq!(charged(app).await.0, 200);
    let mut types: Vec<String> = app.events().await.into_iter().map(|e| e.ty).collect();
    types.sort();
    assert_eq!(types, ["library.copy.copy-added", "library.fine.fine-charged", "library.fine.fine-charged", "library.title.title-cataloged"]);
}

/// The store keeps 1 GiB free, so a disk of 40 MB is full from the start.
#[tokio::test]
async fn full_disk_of_the_store_is_an_outage() {
    let (app, _proxy, _container) = on_lasting_store(&["--tmpfs", "/tmp:size=40m,mode=1777"]).await;
    assert_eq!(charged(&app).await, (503, "STORE_UNAVAILABLE".to_owned()));
    let refused = store_fact(&app.state.store, "/row/1", fact("test.row.a", json!({})), Vec::new()).await.expect_err("a full disk");
    let failure = Failure::from(refused.into_api(|| ApiError::concurrency_conflict("probe")));
    assert!(failure.is_transient() && format!("{failure:?}").contains("disk-full"), "{failure:?}");
}

/// A gateway before the store that knows no path of the v2 API as long as `away` is more than 0; a ping counts it down.
async fn gateway(url: &str, away: &Arc<AtomicUsize>) -> (crate::kit::Proxy, String, Arc<Mutex<Vec<String>>>) {
    use crate::kit::Act;
    let (proxy, url) = crate::kit::Proxy::before(url).await;
    let asked = Arc::<Mutex<Vec<String>>>::default();
    let (noted, away) = (asked.clone(), away.clone());
    proxy.rule(move |from_app, bytes| {
        let text = String::from_utf8_lossy(bytes);
        if !from_app {
            return if text.starts_with("HTTP/1.1 404") { Act::Instead(text.replace("EventSourcingDB", "a-gateway").into_bytes()) } else { Act::Pass };
        }
        let Some(first) = text.lines().next().filter(|line| line.ends_with(" HTTP/1.1")) else { return Act::Pass };
        noted.lock().expect("the requests").push(first.trim_end_matches(" HTTP/1.1").to_owned());
        if !first.contains(" /api/v2/") || away.load(Ordering::SeqCst) == 0 {
            return Act::Pass;
        }
        if first.contains("/ping") {
            away.fetch_sub(1, Ordering::SeqCst);
        }
        Act::Instead(text.replacen("/api/v2/", "/api/x2/", 1).into_bytes())
    });
    (proxy, url, asked)
}

fn of_the_data<'a>(asked: &'a [String], api: &str) -> Vec<&'a String> {
    asked.iter().filter(|a| a.contains(api) && !a.ends_with("/ping")).collect()
}

/// The client of the store changes to the v1 API when its own ping gets a 404, where a lost race has no code.
#[tokio::test]
async fn one_ping_without_an_answer_changes_nothing() {
    let app = App::starting().await;
    let away = Arc::new(AtomicUsize::new(1));
    let (_proxy, url, asked) = gateway(&app.settings.esdb_url, &away).await;
    let store = Store::at(url.parse().expect("a URL"), app.settings.esdb_token.as_str(), "https://it");
    let pristine = || vec![crate::store::unchanged_since("/row/1", None)];
    store_fact(&store, "/row/1", fact("test.row.a", json!({})), pristine()).await.expect("stored");
    for _ in 0..20 {
        let lost = store_fact(&store, "/row/1", fact("test.row.a", json!({})), pristine()).await;
        assert!(matches!(lost, Err(AppendError::PreconditionFailed(_))), "{lost:?}");
    }
    assert_eq!(store.load::<Fact>("/row/1").await.expect("the row").events.len(), 1);
    let asked = asked.lock().expect("the requests").clone();
    assert_eq!((of_the_data(&asked, "/api/v1/").len(), of_the_data(&asked, "/api/v2/").len()), (0, 22), "{asked:?}");
    assert!(asked.iter().filter(|a| a.ends_with("/ping")).count() <= 4, "{asked:?}");
}

#[tokio::test]
async fn store_without_the_v2_api_for_a_while_halts_nothing() {
    use crate::stage::{Acts, Stage, base, charge};
    pauses::each_lasts(Duration::from_millis(20));
    let (settings, _container) = fresh().await;
    let away = Arc::new(AtomicUsize::new(0));
    let (proxy, url, asked) = gateway(&settings.esdb_url, &away).await;
    let app = App::on(Settings { esdb_url: url, ..settings }, None).await;
    app.place().await;
    let stage = Stage::on(app, Acts { really: true, ..Acts::new() }).await;
    let (app, state) = (&stage.app, &stage.app.state);
    tokio::spawn(crate::projection::run(state.clone(), "policy_stock_first_copy_1", crate::policies::on_stock_first_copy, crate::policies::key_stock_first_copy));
    let policy = || async { state.subscriptions.all().await.expect("the status").iter().map(|s| s.entry()).find(|s| s["id"] == "policy_stock_first_copy_1").expect("a subscription") };
    let copies = || async { app.events().await.iter().filter(|e| e.ty == "library.copy.copy-added").count() };
    crate::reactions::cataloged(app, "t1").await;
    crate::kit::eventually("a copy", || async { copies().await == 1 }).await;
    let before = asked.lock().expect("the requests").len();

    away.store(usize::MAX, Ordering::SeqCst);
    proxy.freeze();
    proxy.drop_frozen();
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    crate::kit::eventually("the policy waits", || async { policy().await["state"] != "running" }).await;
    for _ in 0..8 {
        assert_eq!(charged(app).await, (503, "STORE_UNAVAILABLE".to_owned()));
        stage.tick().await;
    }
    let shown = policy().await;
    assert_eq!((&shown["state"], &shown["attempts"], stage.halts().await.len()), (&json!("retrying"), &json!(0), 0), "{shown}");

    away.store(0, Ordering::SeqCst);
    crate::reactions::cataloged(app, "t2").await;
    crate::kit::eventually("both go on", || async {
        stage.tick().await;
        policy().await["state"] == "running" && copies().await == 2 && stage.read().await["outbox"].as_array().is_none_or(Vec::is_empty)
    })
    .await;
    assert_eq!(charged(app).await.0, 200);
    let mut types: Vec<String> = app.events().await.into_iter().map(|e| e.ty.rsplit('.').next().expect("a type").to_owned()).collect();
    types.sort();
    assert_eq!(types, ["copy-added", "copy-added", "fine-charged", "fine-charged", "title-cataloged", "title-cataloged"]);
    assert_eq!(of_the_data(&asked.lock().expect("the requests")[before..], "/api/v1/"), Vec::<&String>::new());
}

/// The store sends a heartbeat every second while a write takes long, so silence alone does not end it.
// blueprint-test: R14-1.write-ends-in-time-with-heartbeats
#[tokio::test]
async fn heartbeats_do_not_keep_a_write_open() {
    let server = StandIn::new(|_| Reply::new(200, "").ends(End::Beating)).await;
    let (kind, took) = tokio::time::timeout(Duration::from_secs(20), judged(stored(&at(&server.url)))).await.expect("the write ends");
    assert!(kind == "transient" && (9.9..=12.0).contains(&took.as_secs_f64()), "{kind} after {took:?}");
}

// blueprint-test: R14-1.dropped-write-is-sent-once
#[tokio::test]
async fn dropped_write_is_sent_once() {
    use crate::kit::Act;
    let app = App::starting().await;
    let (proxy, url) = crate::kit::Proxy::before(&app.settings.esdb_url).await;
    let store = Store::at(url.parse().expect("a URL"), app.settings.esdb_token.as_str(), "https://it");
    let (writes, drops) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (sent, left) = (writes.clone(), drops.clone());
    let mut asked = false;
    proxy.rule(move |from_app, bytes| {
        if from_app {
            let count = String::from_utf8_lossy(bytes).matches("POST /api/v2/data/write-events").count();
            sent.fetch_add(count, Ordering::SeqCst);
            asked |= count > 0;
            return Act::Pass;
        }
        let drop = std::mem::take(&mut asked) && left.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1)).is_ok();
        if drop { Act::Break(0) } else { Act::Pass }
    });
    let (mut on_new, mut on_used) = (0, 0);
    for n in 0..40 {
        for _ in 0..5 {
            stored(&store).await.expect("stored");
        }
        if n % 2 == 0 {
            proxy.freeze();
            proxy.drop_frozen();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (before, opened) = (writes.load(Ordering::SeqCst), proxy.connections());
        drops.store(1, Ordering::SeqCst);
        let subject = format!("/once/{n}");
        let dropped = store_fact(&store, &subject, fact("test.row.a", json!({})), Vec::new()).await;
        let dropped = async { dropped.map_err(|e| Failure::from(e.into_api(|| ApiError::concurrency_conflict("probe")))) };
        assert_eq!(judged(dropped).await.0, "transient", "{n}");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!((writes.load(Ordering::SeqCst) - before, drops.load(Ordering::SeqCst)), (1, 0), "{n}");
        assert_eq!(app.state.store.load::<Fact>(&subject).await.expect("the events").events.len(), 1, "{n}");
        if proxy.connections() > opened { on_new += 1 } else { on_used += 1 }
    }
    assert!(on_new > 0 && on_used > 0, "{on_new} on a new connection, {on_used} on a used one");
}

/// The limit of the store for a query is 100 KiB, in a write as well as alone.
#[tokio::test]
async fn query_above_the_limit_of_the_store_is_413() {
    use axum::response::IntoResponse;
    let app = App::starting().await;
    let (store, long) = (&app.state.store, "x".repeat(110_000));
    let query = format!("FROM e IN events WHERE e.type == \"{long}\" PROJECT INTO COUNT() == 0");
    let written = store_fact(store, "/row/1", fact("test.row.a", json!({})), vec![crate::store::Precondition::is_eventql_query_true(query)]).await;
    let written = written.expect_err("a refusal").into_api(|| ApiError::concurrency_conflict("probe"));
    let read = ApiError::from(store.query(&format!("e.type == \"{long}\"")).await.expect_err("a refusal"));
    for error in [written, read] {
        let answer = error.into_response();
        assert_eq!(answer.status(), 413);
        let body = axum::body::to_bytes(answer.into_body(), 10_000).await.expect("a body");
        assert!(String::from_utf8_lossy(&body).contains("BODY_TOO_LARGE"), "{body:?}");
    }
    assert!(store.load::<Fact>("/row/1").await.expect("no row").events.is_empty());
}
