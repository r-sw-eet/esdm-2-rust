use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::FutureExt;
use serde_json::{Value, json};

use crate::AppState;
use crate::failure::pauses;
use crate::kit::{App, Proxy, Stored, eventually, fact, load, store_fact, text};
use crate::kit_store::{event_at, event_store_url};
use crate::policies::{key_block_on_fee, key_stock_first_copy, on_block_on_fee, on_stock_first_copy};
use crate::reaction::minted_id;
use crate::stage::{Acts, Stage, base, charge};
use crate::store::Event;
use crate::store::hook::before_append;

const BLOCK: &str = "policy_block_on_fee_1";
const STOCK: &str = "policy_stock_first_copy_1";

async fn store(app: &App, ty: &str, subject: &str, data: Value) {
    store_fact(&app.state.store, subject, fact(ty, data), Vec::new()).await.expect("an event");
}

pub async fn fine_charged(app: &App, id: &str, reader: &str) {
    store(app, "library.fine.fine-charged", &format!("/fine/{id}"), json!({ "id": id, "readerId": reader, "loanId": "l1", "amount": 200 })).await;
}

fn copy() -> Value {
    let mut copy = title("c1");
    copy["titleId"] = json!("t1");
    copy
}

fn title(id: &str) -> Value {
    json!({
        "id": id, "title": "T", "authors": "A", "isbn": "i", "year": 2020, "subjects": ["S"], "genre": "g", "branch": "b", "lat": 1, "lng": 2,
        "inventoryNumber": format!("n-{id}"), "shelfMark": "s",
    })
}

pub async fn cataloged(app: &App, id: &str) {
    store(app, "library.title.title-cataloged", &format!("/title/{id}"), title(id)).await;
}

async fn reader(app: &App, id: &str) {
    store(app, "library.reader.reader-registered", &format!("/reader/{id}"), json!({ "id": id, "name": "R", "email": format!("{id}@example.org") })).await;
    store(app, "library.reader.card-issued", &format!("/reader/{id}"), json!({ "id": id, "cardNumber": "n", "validUntil": "2099-01-01" })).await;
}

async fn of(app: &App, ty: &str) -> Vec<Stored> {
    app.events().await.into_iter().filter(|e| e.ty == ty).collect()
}

/// The newest event of a subject as the feed gives it.
async fn newest(app: &App, subject: &str) -> Event {
    app.state.store.recent(1000).await.expect("the events").into_iter().map(|(event, _)| event).find(|e| e.subject() == subject).expect("an event")
}

async fn status(app: &App, id: &str) -> Value {
    app.state.subscriptions.all().await.expect("the status").iter().map(|s| s.entry()).find(|s| s["id"] == id).expect("a subscription")
}

async fn passes_all(app: &App, id: &str) {
    let last = app.events().await.last().expect("an event").position();
    eventually("the cursor is at the end", || async { crate::cursor::load(&app.state.db, id).await.expect("a cursor") >= Some(last) }).await;
}

// blueprint-test: R3-1.reaction-to-a-malformed-id-is-final
#[tokio::test]
async fn reaction_to_a_malformed_id_is_final() {
    pauses::record();
    let app = App::ready().await;
    fine_charged(&app, "e1", "a.1").await;
    let sends = Arc::new(AtomicUsize::new(0));
    let counted = sends.clone();
    let handle = move |state: AppState, event: Event| {
        counted.fetch_add(1, Ordering::SeqCst);
        on_block_on_fee(state, event)
    };
    tokio::spawn(crate::projection::run(app.state.clone(), BLOCK, handle, key_block_on_fee));
    passes_all(&app, BLOCK).await;
    let status = status(&app, BLOCK).await;
    assert_eq!((&status["state"], &status["attempts"], sends.load(Ordering::SeqCst), app.events().await.len()), (&json!("running"), &json!(0), 1, 1));
}

// blueprint-test: R4-6.reaction-command-carries-its-own-id
// blueprint-test: S3-reaction.events-store-their-causation
#[tokio::test]
async fn reactions_name_themselves_as_correlation_and_causation() {
    let stage = Stage::with(Acts { really: true, ..Acts::new() }).await;
    on_stock_first_copy(stage.app.state.clone(), event_at(41, "library.title.title-cataloged", "/title/t1", title("t1"))).await.expect("a reaction");
    stage.put(&base(json!({ "outbox": [charge()] }))).await;
    stage.quiet().await;
    let ids: Vec<(Value, Value)> = stage.app.events().await.into_iter().map(|e| (e.correlation, e.causation)).collect();
    let own = |id: &str| (json!(id), json!(id));
    assert_eq!(ids, [own("policy_stock_first_copy_1:41:0"), own("loan-watch:l1:1:0")]);
}

// blueprint-test: R3-8.reaction-create-keeps-uuidv5
#[tokio::test]
async fn reaction_create_keeps_uuidv5() {
    let app = App::ready().await;
    for _ in 0..2 {
        on_stock_first_copy(app.state.clone(), event_at(41, "library.title.title-cataloged", "/title/t1", title("t1"))).await.expect("a reaction");
    }
    let vectors = load("minted-id-v5", &["causation"], &[]);
    let want = vectors.cases.iter().find(|c| c.id == "policy").expect("a case").expect["value"].as_str().expect("an id").to_owned();
    assert_eq!(of(&app, "library.copy.copy-added").await.iter().map(|e| e.subject.clone()).collect::<Vec<_>>(), [format!("/copy/{want}")]);
}

// blueprint-test: S3-reaction.repeated-reaction-has-one-effect
#[tokio::test]
async fn repeated_reaction_has_one_effect() {
    let app = App::ready().await;
    cataloged(&app, "t1").await;
    let event = newest(&app, "/title/t1").await;
    let again = || on_stock_first_copy(app.state.clone(), event.clone());
    let (one, two) = tokio::join!(again(), again());
    one.and(two).expect("two reactions");
    again().await.expect("a third one");
    let cause = format!("{STOCK}:{}:0", event.id());
    let copies: Vec<_> = of(&app, "library.copy.copy-added").await.into_iter().map(|e| (e.subject, e.causation)).collect();
    assert_eq!(copies, [(format!("/copy/{}", minted_id(Some(&cause))), json!(cause))]);

    reader(&app, "r1").await;
    fine_charged(&app, "f1", "r1").await;
    let fine = newest(&app, "/fine/f1").await;
    on_block_on_fee(app.state.clone(), fine.clone()).await.expect("a reaction");
    assert_eq!(app.post("/members/unblock-reader", &json!({ "id": "r1" })).await.status, 200);
    on_block_on_fee(app.state.clone(), fine.clone()).await.expect("a reaction");
    let blocked: Vec<_> = of(&app, "library.reader.reader-blocked").await.into_iter().map(|e| e.causation).collect();
    assert_eq!(blocked, [json!(format!("{BLOCK}:{}:0", fine.id()))]);
    assert_eq!(newest(&app, "/reader/r1").await.ty(), "library.reader.reader-unblocked");
}

// blueprint-test: P0005.mapped-identity-is-the-target
#[tokio::test]
async fn mapped_identity_is_the_target() {
    let app = App::ready().await;
    reader(&app, "r1").await;
    for id in ["f1", "f2"] {
        fine_charged(&app, id, "r1").await;
        let fine = newest(&app, &format!("/fine/{id}")).await;
        assert_eq!(key_block_on_fee(&fine).as_deref(), Some("/reader/r1"));
        on_block_on_fee(app.state.clone(), fine).await.expect("a reaction");
    }
    let blocked: Vec<_> = of(&app, "library.reader.reader-blocked").await.into_iter().map(|e| (e.subject, e.data["reason"].clone())).collect();
    assert_eq!(blocked, [("/reader/r1".to_owned(), json!("unpaid fee"))]);
    assert_eq!(app.events().await.iter().filter(|e| e.subject.starts_with("/fine/")).count(), 2);
}

// blueprint-test: P1002-6.infrastructure-failure-reaches-the-rule
#[tokio::test]
async fn infrastructure_failure_reaches_the_rule() {
    let app = App::ready().await;
    reader(&app, "r1").await;
    fine_charged(&app, "e1", "r1").await;
    let mut settings = app.settings.clone();
    let (proxy, url) = Proxy::before(event_store_url(&mut settings)).await;
    *event_store_url(&mut settings) = url;
    let behind = crate::stores(&settings).await.expect("the stores");
    proxy.cut();
    let sends = Arc::new(AtomicUsize::new(0));
    let counted = sends.clone();
    let handle = move |state: AppState, event: Event| {
        counted.fetch_add(1, Ordering::SeqCst);
        on_block_on_fee(AppState { store: behind.store.clone(), ..state }, event)
    };
    tokio::spawn(crate::projection::run(app.state.clone(), BLOCK, handle, key_block_on_fee));
    eventually("the policy retries", || async { status(&app, BLOCK).await["state"] == "retrying" }).await;
    assert_eq!(status(&app, BLOCK).await["attempts"], 0);
    proxy.open();
    passes_all(&app, BLOCK).await;
    eventually("the policy runs", || async { status(&app, BLOCK).await["state"] == "running" }).await;
    assert!(sends.load(Ordering::SeqCst) >= 2);
    assert_eq!(of(&app, "library.reader.reader-blocked").await.len(), 1);
}

/// The events a policy has begun and ended; the first one waits until it is let go.
async fn held_back(app: &App, id: &'static str, run: fn(AppState, Event) -> futures::future::BoxFuture<'static, ()>, key: fn(&Event) -> Option<String>, first: &str, others: (&str, &str)) {
    let (seen, open) = (Arc::<Mutex<Vec<String>>>::default(), Arc::new(tokio::sync::Notify::new()));
    let (telling, waiting, held) = (seen.clone(), open.clone(), Arc::new(AtomicBool::new(true)));
    let first_name = first.to_owned();
    let handle = move |state: AppState, event: Event| {
        let (telling, waiting, held, first) = (telling.clone(), waiting.clone(), held.clone(), first_name.clone());
        async move {
            let name = format!("{}@{}", event.subject(), event.id());
            telling.lock().expect("the events").push(format!("begins {name}"));
            if event.subject() == first && held.swap(false, Ordering::SeqCst) {
                waiting.notified().await;
            }
            run(state, event).await;
            telling.lock().expect("the events").push(format!("ends {name}"));
            Ok::<(), crate::failure::Failure>(())
        }
    };
    tokio::spawn(crate::projection::run(app.state.clone(), id, handle, key));
    let (same, other) = others;
    let is = |what: &str, subject: &str| seen.lock().expect("the events").iter().filter(|e| e.starts_with(&format!("{what} {subject}@"))).count();
    eventually("the other lane ends", || async { is("ends", other) == 1 }).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(seen.lock().expect("the events").len(), 3, "{seen:?}");
    assert_eq!((is("begins", first), is("ends", first)), (1, 0));
    open.notify_one();
    eventually("all end", || async { seen.lock().expect("the events").len() == 6 }).await;
    let seen = seen.lock().expect("the events").clone();
    assert!(seen[3].starts_with(&format!("ends {first}@")) && seen[4].starts_with(&format!("begins {same}@")), "{seen:?}");
}

// blueprint-test: P1002-9.policy-lane-is-the-target
#[tokio::test]
async fn policy_lane_is_the_target() {
    let app = App::ready().await;
    for (fine, reader) in [("f1", "r1"), ("f2", "r1"), ("f3", "r2")] {
        fine_charged(&app, fine, reader).await;
    }
    let run = |state, event| async move { on_block_on_fee(state, event).await.expect("a reaction") }.boxed();
    held_back(&app, BLOCK, run, key_block_on_fee, "/fine/f1", ("/fine/f2", "/fine/f3")).await;
}

// blueprint-test: P1002-9.minting-policy-lane-is-the-source
#[tokio::test]
async fn minting_policy_lane_is_the_source() {
    let app = App::ready().await;
    for id in ["t1", "t1", "t2"] {
        cataloged(&app, id).await;
    }
    let run = |state, event| async move { on_stock_first_copy(state, event).await.expect("a reaction") }.boxed();
    held_back(&app, STOCK, run, key_stock_first_copy, "/title/t1", ("/title/t1", "/title/t2")).await;
    assert_eq!(of(&app, "library.copy.copy-added").await.len(), 3);
}

// blueprint-test: P0001.transition-events-set-the-state
#[test]
fn transition_events_set_the_state() {
    use crate::circulation::loan::{LoanEvent, LoanState};
    use crate::store::DomainEvent;
    let data = json!({ "id": "l1", "copyId": "c1", "readerId": "r1", "dueAt": "2099-01-01T00:00:00.000Z", "remindAt": "2098-12-01T00:00:00.000Z", "renewals": 0 });
    let events: Vec<LoanEvent> = ["loan-opened", "loan-renewed", "loan-overdue", "loan-returned"].iter().map(|name| LoanEvent::from_wire(&format!("library.loan.{name}"), &data).expect(name)).collect();
    let after: Vec<_> = (1..=4).map(|n| LoanState::fold("l1", &events[..n]).status).collect();
    assert_eq!(after, [Some("on-loan"), Some("on-loan"), Some("overdue"), Some("returned")]);
}

// blueprint-test: P1002-5.three-lost-races-answer-conflict
#[tokio::test]
async fn three_lost_races_answer_conflict() {
    let app = App::ready().await;
    store(&app, "library.copy.copy-added", "/copy/c1", copy()).await;
    let tries = Arc::<Mutex<Vec<Instant>>>::default();
    let (seen, rival, inside) = (tries.clone(), app.state.store.clone(), Arc::new(AtomicBool::new(false)));
    before_append(move |subject| {
        let (seen, rival, inside) = (seen.clone(), rival.clone(), inside.clone());
        async move {
            if inside.swap(true, Ordering::SeqCst) {
                return;
            }
            seen.lock().expect("the tries").push(Instant::now());
            store_fact(&rival, &subject, fact("library.copy.copy-added", copy()), Vec::new()).await.expect("a rival");
            inside.store(false, Ordering::SeqCst);
        }
        .boxed()
    });
    let answer = app.post("/circulation/withdraw-copy", &json!({ "id": "c1", "reason": "worn" })).await;
    let body = answer.json();
    assert_eq!((answer.status, text(&body, "message")), (409, "withdraw-copy lost 3 concurrent writes"), "{body}");
    assert_eq!(body["details"], json!({ "errorCode": "CONCURRENCY_CONFLICT", "command": "withdraw-copy" }));
    let tries = tries.lock().expect("the tries").clone();
    assert_eq!(tries.len(), 3);
    assert!(tries[1] - tries[0] >= Duration::from_millis(5) && tries[2] - tries[1] >= Duration::from_millis(10));
    assert!(of(&app, "library.copy.copy-withdrawn").await.is_empty());
}

// blueprint-test: R11-34.longer-id-of-before-still-works
#[tokio::test]
async fn longer_id_of_before_still_works() {
    let app = App::ready().await;
    let id = "o".repeat(300);
    fine_charged(&app, &id, "r1").await;
    let paid = app.post("/fines/pay-fine", &json!({ "id": id, "paidOn": "2026-01-01" })).await;
    assert_eq!(paid.status, 200, "{}", paid.text);
    let stored: Vec<_> = app.events().await.into_iter().map(|e| (e.ty, e.subject)).collect();
    assert_eq!(stored, ["library.fine.fine-charged", "library.fine.fine-paid"].map(|ty| (ty.to_owned(), format!("/fine/{id}"))));
}
