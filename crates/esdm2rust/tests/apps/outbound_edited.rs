use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::external::postbox_send_transactional_template;
use crate::failure::pauses;
use crate::kit::{App, ops, recorded};
use crate::mail::{ID, list, receiver, settled, signed, started, status, until, with_receiver, with_secret};
use crate::standin::Reply;

const CALL: &str = "postbox.send-transactional-template POST /smtp/{list}/mails";

async fn listed(app: &App, id: &str, name: &str, email: &str) {
    let listed = app.post("/listing/list-company", &json!({ "id": id, "name": name, "email": email })).await;
    assert_eq!(listed.status, 200, "{}", listed.text);
}

// blueprint-test: R9-4.handler-constraint-stops-the-call
#[test]
fn handler_constraint_stops_the_call() {
    with_receiver(|port| async {
        let log = recorded();
        let mail = receiver(port, || Reply::new(201, "{}"));
        let app = started().await;
        listed(&app, "a", "A", "").await;
        listed(&app, "b", "B", "b@example.org").await;
        settled(&app).await;
        assert_eq!(mail.asked().iter().map(|a| a.json()["to"].clone()).collect::<Vec<_>>(), [json!("b@example.org")]);
        assert_eq!(log.lines().iter().filter(|l| l.contains(" INFO ") && l.contains("reachable")).count(), 1);
        assert_eq!(status(&app).await["state"], "running");
    });
}

// blueprint-test: R9-9.path-value-is-one-segment
#[test]
fn path_value_is_one_segment() {
    with_receiver(|port| async {
        let mail = receiver(port, || Reply::new(201, "{}"));
        let app = started().await;
        listed(&app, "a", "a/b?c=1#d ü%", "a@example.org").await;
        settled(&app).await;
        assert_eq!(mail.asked().iter().map(|a| a.path.clone()).collect::<Vec<_>>(), ["/smtp/a%2Fb%3Fc%3D1%23d%20%C3%BC%25/mails"]);
    });
}

// blueprint-test: R9-9.path-value-that-leaves-the-path-counts
#[test]
fn path_value_that_leaves_the_path_counts() {
    with_receiver(|port| async {
        pauses::record();
        let mail = receiver(port, || Reply::new(201, "{}"));
        let app = started().await;
        for (id, name) in [("a", ""), ("b", "."), ("c", "..")] {
            listed(&app, id, name, "a@example.org").await;
            let halted = until(&app, "halted").await;
            assert_eq!((&halted["attempts"], mail.asked().len()), (&json!(3), 0), "{name:?}");
            assert_eq!(ops(&app.settings, &["skip", ID, halted["event"]["id"].as_str().expect("an event")]).await.code, 0);
            until(&app, "running").await;
        }
    });
}

// blueprint-test: R9-20.logged-answer-is-cut
#[test]
fn logged_answer_is_cut() {
    with_receiver(|port| async {
        let log = recorded();
        receiver(port, || Reply::new(201, json!({ "note": "x".repeat(5000) })));
        let app = started().await;
        list(&app, "a").await;
        settled(&app).await;
        let told = log.lines().join("\n");
        assert!(told.contains(&"x".repeat(2000 - "{\"note\":\"".len())) && !told.contains(&"x".repeat(2001 - "{\"note\":\"".len())));
        assert!(!told.contains("it-key"));
    });
}

// blueprint-test: R10-3.webhook-values-are-checked
#[test]
fn webhook_values_are_checked() {
    with_secret(async {
        let app = App::ready().await;
        let settle = async |amount: i64| {
            let body = json!({ "paymentId": "p1", "amount": amount }).to_string();
            app.post_text("/hooks/psp/payment-settled", &body, &[("x-signature", &signed(body.as_bytes()))]).await
        };
        assert_eq!(settle(0).await.refusal(), (400, "INVALID_INPUT".to_owned()));
        assert_eq!(settle(1).await.status, 200);
        assert_eq!(app.events().await.iter().map(|e| e.data["amount"].clone()).collect::<Vec<_>>(), [json!(1)]);
    });
}

/// A server that answers the first bytes with these and ends; a reset instead of an end when it leaves bytes unread.
async fn server(answer: &'static [u8], reset: bool) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("a port");
    let url = format!("http://{}", listener.local_addr().expect("an address"));
    tokio::spawn(async move {
        while let Ok((mut line, _)) = listener.accept().await {
            let mut first = [0; 65_536];
            let _ = line.read(if reset { &mut first[..1] } else { &mut first }).await;
            let _ = line.write_all(answer).await;
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    });
    url
}

// blueprint-test: R10-6.failed-call-names-one-word
#[test]
fn failed_call_names_one_word() {
    let calls = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("a runtime");
    calls.block_on(async {
        let log = recorded();
        pauses::record();
        let closed = { std::net::TcpListener::bind("127.0.0.1:0").expect("a port").local_addr().expect("an address") };
        let plain = server(b"", false).await;
        let cases = [
            ("refused", format!("http://{closed}"), true),
            ("dns", "http://no-such-host.invalid".to_owned(), true),
            ("tls", plain.replace("http:", "https:"), true),
            ("reset", server(b"", true).await, true),
            ("broken-answer", server(b"HTTP/1.1 201 Created\r\ncontent-length: 40\r\n\r\n{\"trunca", false).await, false),
            ("HTTP 500", server(b"HTTP/1.1 500 X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n", false).await, false),
        ];
        for (word, url, transient) in &cases {
            // SAFETY: the calls of this test run one after the other on this thread.
            unsafe { std::env::set_var("POSTBOX_BASE_URL", url) };
            let failed = postbox_send_transactional_template(&json!({ "name": "Secret", "email": "a@example.org" }), &Value::Null, None).await.expect_err("a failure");
            assert_eq!((failed.message.clone(), failed.is_transient()), (format!("{CALL}: {word}"), *transient));
        }
        let app = started().await;
        listed(&app, "a", "Secret", "a@example.org").await;
        let halted = until(&app, "halted").await;
        assert_eq!((&halted["attempts"], &halted["error"]), (&json!(3), &json!(format!("{CALL}: HTTP 500"))));
        let told = log.lines().join("\n");
        for text in ["Secret", "it-key", "a@example.org"] {
            assert!(!told.contains(text), "{text} in {told}");
        }
    });
}
