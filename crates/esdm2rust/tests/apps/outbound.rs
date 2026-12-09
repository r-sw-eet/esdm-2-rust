use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::external::{postbox_send_transactional_template, psp_create_charge};
use crate::failure::pauses;
use crate::kit::{App, ops, recorded};
use crate::mail::{ID, keys, list, receiver, settled, started, status, until, with_receiver};
use crate::standin::{End, Reply, StandIn};

// blueprint-test: R4-4.cut-off-answer-retries-one-key-and-halts
#[test]
fn cut_off_answer_retries_one_key_and_halts() {
    with_receiver(|port| async {
        pauses::record();
        let cut = Arc::new(AtomicBool::new(true));
        let cuts = cut.clone();
        let mail = receiver(port, move || if cuts.load(Ordering::SeqCst) { Reply::new(201, "{\"trunca").ends(End::Broken) } else { Reply::new(201, "{}") });
        let app = started().await;
        let first = list(&app, "a").await;
        let halted = until(&app, "halted").await;
        assert_eq!(halted["attempts"], 3);
        assert!(halted["error"].as_str().is_some_and(|e| e.ends_with("POST /smtp/email: broken-answer")), "{halted}");
        let tried = keys(&mail);
        assert!(tried.len() >= 3 && tried.iter().all(|key| *key == first), "{tried:?}");
        let event = halted["event"]["id"].as_str().expect("an event").to_owned();
        assert_eq!(ops(&app.settings, &["skip", ID, &event]).await.code, 0);
        cut.store(false, Ordering::SeqCst);
        until(&app, "running").await;
        let second = list(&app, "b").await;
        settled(&app).await;
        assert_eq!(keys(&mail)[tried.len()..], [second]);
        assert_eq!(status(&app).await["state"], "running");
    });
}

// blueprint-test: R4-4.cut-off-error-answer-counts
#[test]
fn cut_off_error_answer_counts() {
    with_receiver(|port| async {
        pauses::record();
        let mail = receiver(port, || Reply::new(500, "{\"trunca").ends(End::Broken));
        let app = started().await;
        list(&app, "a").await;
        assert_eq!(until(&app, "halted").await["attempts"], 3);
        assert_eq!(mail.asked().len(), 6);
    });
}

// blueprint-test: R4-4.no-answer-is-transient
#[test]
fn no_answer_is_transient() {
    with_receiver(|port| async {
        pauses::record();
        let address = port.local_addr().expect("an address");
        drop(port);
        let app = started().await;
        list(&app, "a").await;
        until(&app, "retrying").await;
        // More rounds than a failure that counts would have.
        for _ in 0..50 {
            let shown = status(&app).await;
            assert_eq!((&shown["state"], &shown["attempts"]), (&json!("retrying"), &json!(0)), "{shown}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let rounds = pauses::taken().len();
        assert!(rounds > 6, "{rounds} pauses");
        let port = std::net::TcpListener::bind(address).expect("the same port");
        port.set_nonblocking(true).expect("a port");
        let mail = receiver(port, || Reply::new(201, "{}"));
        settled(&app).await;
        until(&app, "running").await;
        assert_eq!(mail.asked().len(), 1);
    });
}

// blueprint-test: P0010.slow-answer-ends-after-10-seconds
#[test]
fn slow_answer_ends_after_10_seconds() {
    with_receiver(|port| async {
        let mail = receiver(port, || Reply::new(201, "").ends(End::Dripping));
        let from = Instant::now();
        let failed = postbox_send_transactional_template(&json!({ "email": "a@x" }), &Value::Null, Some("k")).await.expect_err("a failure");
        let took = from.elapsed().as_secs_f64();
        assert!((9.9..=12.0).contains(&took), "{took}");
        assert!(!failed.is_transient() && failed.message.ends_with(": broken-answer"), "{}", failed.message);
        assert_eq!(mail.asked().len(), 1);
    });
}

// blueprint-test: P0010.answer-after-6-seconds-is-one-call
#[test]
fn answer_after_6_seconds_is_one_call() {
    with_receiver(|port| async {
        let mail = receiver(port, || Reply::new(201, "{}").late(Duration::from_secs(6)));
        let app = started().await;
        list(&app, "a").await;
        settled(&app).await;
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!((mail.asked().len(), &status(&app).await["state"]), (1, &json!("running")));
    });
}

// blueprint-test: P1002-16.at-most-once-follows-the-rule
#[test]
fn at_most_once_follows_the_rule() {
    with_receiver(|port| async {
        pauses::record();
        let mail = receiver(port, || Reply::new(500, "broken"));
        let app = started().await;
        list(&app, "a").await;
        assert_eq!(until(&app, "halted").await["attempts"], 3);
        // Two rounds per attempt.
        assert_eq!(mail.asked().len(), 6);
        assert_eq!(crate::cursor::load(&app.state.db, ID).await.expect("a cursor"), None);
    });
}

// blueprint-test: P1003.external-systems-have-one-shape
#[tokio::test]
async fn external_systems_have_one_shape() {
    let app = App::ready().await;
    let path = "/hooks/psp/payment-settled";
    assert_eq!(
        app.console("/_dev/catalog").await.json()["externalSystems"],
        json!([
            {
                "name": "psp", "direction": "bidirectional", "category": "payment",
                "capabilities": [
                    { "name": "create-charge", "wired": "call", "method": "POST", "path": "/charges" },
                    { "name": "receive-payment-settled", "wired": "route", "method": "POST", "path": path },
                ],
                "routes": [{ "capability": "receive-payment-settled", "path": path, "command": "settle-payment" }],
            },
            {
                "name": "postbox", "direction": "outbound", "category": "mail",
                "capabilities": [{ "name": "send-transactional-template", "wired": "call", "method": "POST", "path": "/smtp/email" }],
                "routes": [],
            },
        ])
    );
}

// blueprint-test: R11-7.overloaded-receiver-is-transient
#[test]
fn overloaded_receiver_is_transient() {
    with_receiver(|port| async {
        pauses::record();
        let calls = AtomicUsize::new(0);
        let mail = receiver(port, move || match calls.fetch_add(1, Ordering::SeqCst) {
            12.. => Reply::new(201, "{}"),
            n if n % 4 == 2 => Reply::new(503, "<html").ends(End::Broken),
            n => Reply::new([429, 502, 503, 504][n % 4], "{}"),
        });
        let app = started().await;
        let mut states = BTreeSet::new();
        let key = list(&app, "a").await;
        while mail.asked().len() < 13 {
            let shown = status(&app).await;
            states.insert((shown["state"].as_str().expect("a state").to_owned(), shown["attempts"].as_i64()));
            assert!(!states.iter().any(|(state, attempts)| state == "halted" || *attempts != Some(0)), "{states:?}");
        }
        settled(&app).await;
        until(&app, "running").await;
        assert!(states.contains(&("retrying".to_owned(), Some(0))), "{states:?}");
        assert_eq!(keys(&mail), vec![key; 13]);
    });
}

/// A charge while the receiver gives these answers in turn: `None` when it passes, else whether the failure is transient.
async fn charged(answers: &'static [u16]) -> Option<bool> {
    let turn = AtomicUsize::new(0);
    let receiver = StandIn::new(move |_| Reply::new(answers[turn.fetch_add(1, Ordering::SeqCst)], "{}")).await;
    // SAFETY: the one other thread of this process reads no variable.
    unsafe { std::env::set_var("PSP_BASE_URL", &receiver.url) };
    let sent = psp_create_charge(&Value::Null, &json!({ "amount": 1, "currency": "EUR" }), None).await;
    assert_eq!(receiver.asked().len(), answers.len());
    sent.err().map(|failure| failure.is_transient())
}

// blueprint-test: R11-7.counting-answer-makes-the-call-count
#[tokio::test]
async fn counting_answer_makes_the_call_count() {
    pauses::record();
    assert_eq!(charged(&[500, 503, 503]).await, Some(false));
    assert_eq!(charged(&[503, 503, 301]).await, Some(false));
    assert_eq!(charged(&[429, 502, 504]).await, Some(true));
    assert_eq!(charged(&[503, 503, 200]).await, None);
}

// blueprint-test: R10-5.redirect-is-not-followed
#[test]
fn redirect_is_not_followed() {
    with_receiver(|port| async {
        pauses::record();
        let other = StandIn::new(|_| Reply::new(200, "{}")).await;
        let (next, to) = (AtomicUsize::new(0), format!("{}/caught", other.url));
        let mail = receiver(port, move || {
            let mut reply = Reply::new([301, 302, 303, 307, 308][next.fetch_add(1, Ordering::SeqCst).min(4)], "{}");
            reply.headers.push(("location".to_owned(), to.clone()));
            reply
        });
        for status in [301, 302, 303, 307, 308] {
            let failed = postbox_send_transactional_template(&json!({ "email": "a@x" }), &Value::Null, None).await.expect_err("a failure");
            assert_eq!((failed.message.rsplit(": ").next(), failed.is_transient()), (Some(format!("HTTP {status}").as_str()), false));
        }
        let app = started().await;
        list(&app, "a").await;
        assert_eq!(until(&app, "halted").await["attempts"], 3);
        assert_eq!((mail.asked().len(), other.asked().len()), (11, 0));
    });
}

// blueprint-test: R9-20.answer-is-not-logged
#[test]
fn answer_is_not_logged() {
    with_receiver(|port| async {
        let log = recorded();
        receiver(port, || Reply::new(201, json!({ "note": "x".repeat(5000), "mail": "firma@example.org" })));
        let app = started().await;
        list(&app, "a").await;
        settled(&app).await;
        let told = log.lines().join("\n");
        assert!(told.contains("201") && told.contains("postbox.send-transactional-template"), "{told}");
        for text in ["it-key", "firma@example.org", "xxx"] {
            assert!(!told.contains(text), "{text} in {told}");
        }
    });
}

// blueprint-test: R11-24.call-without-its-key-is-not-sent
#[test]
fn call_without_its_key_is_not_sent() {
    let set = |name: &str, value: Option<&str>| {
        // SAFETY: no other thread of this process writes or reads a variable at this moment.
        unsafe { value.map_or_else(|| std::env::remove_var(name), |value| std::env::set_var(name, value)) }
    };
    with_receiver(|port| async move {
        pauses::record();
        let mail = receiver(port, || Reply::new(201, "{}"));
        let unset = "postbox.send-transactional-template POST /smtp/email: POSTBOX_API_KEY is not set";
        for key in [None, Some("")] {
            set("POSTBOX_API_KEY", key);
            let failed = postbox_send_transactional_template(&json!({ "email": "a@x" }), &Value::Null, None).await.expect_err("a failure");
            assert_eq!((failed.message.as_str(), failed.is_transient()), (unset, false));
        }
        set("PSP_BASE_URL", None);
        let failed = psp_create_charge(&Value::Null, &json!({ "amount": 1, "currency": "EUR" }), None).await.expect_err("a failure");
        assert_eq!((failed.message.as_str(), failed.is_transient()), ("psp.create-charge POST /charges: PSP_BASE_URL is not set", false));
        let app = started().await;
        list(&app, "a").await;
        let halted = until(&app, "halted").await;
        assert!(halted["attempts"] == 3 && halted["error"].as_str().is_some_and(|e| e.ends_with(unset)), "{halted}");
        assert_eq!(mail.asked().len(), 0);
        set("POSTBOX_API_KEY", Some("key"));
        assert_eq!(ops(&app.settings, &["retry", ID]).await.code, 0);
        settled(&app).await;
        until(&app, "running").await;
        assert_eq!(mail.asked().len(), 1);
    });
}
