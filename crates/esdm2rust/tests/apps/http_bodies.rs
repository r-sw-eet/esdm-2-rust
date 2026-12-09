use std::io::Write;
use std::process::{Command, Stdio};

use axum::body::Body;
use axum::http::Request;
use futures::stream;
use serde_json::{Value, json};

use crate::kit::{Answer, App};
use crate::mail::{signed, with_secret};

const LIST: &str = "/listing/list-company";
const HOOK: &str = "/hooks/psp/payment-settled";
const MIB: usize = 1_048_576;

fn firm(id: &str) -> Value {
    json!({ "id": id, "name": "Firma", "email": "a@example.org" })
}

async fn send(app: &App, path: &str, body: impl Into<Body>, headers: &[(&str, &str)]) -> Answer {
    let mut request = Request::post(path).header("content-type", "application/json");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    app.send(request.body(body.into()).expect("a request")).await
}

fn refusal(message: &str, code: &str) -> Value {
    json!({ "error": "INVALID_INPUT", "message": message, "details": { "errorCode": code } })
}

// blueprint-test: R11-20.body-above-the-limit-is-413
#[tokio::test]
async fn body_above_the_limit_is_413() {
    let app = App::ready().await;
    let filled = |id: &str, size: usize| {
        let body = firm(id).to_string();
        let blanks = size - body.len();
        (body + &" ".repeat(blanks)).into_bytes()
    };
    // Without a length, in parts of 64 KiB.
    let in_parts = |bytes: Vec<u8>| Body::from_stream(stream::iter(bytes.chunks(65_536).map(|part| Ok::<_, std::io::Error>(part.to_vec())).collect::<Vec<_>>()));
    assert_eq!(send(&app, LIST, filled("a", MIB), &[]).await.status, 200);
    assert_eq!(send(&app, LIST, in_parts(filled("b", MIB)), &[]).await.status, 200);
    let answers = [
        send(&app, LIST, filled("c", MIB + 1), &[]).await,
        send(&app, LIST, in_parts(filled("d", MIB + 1)), &[]).await,
        send(&app, LIST, filled("e", 17 * MIB), &[]).await,
        // Before the signature is looked at.
        send(&app, HOOK, filled("f", MIB + 1), &[]).await,
    ];
    for answer in answers {
        let want = json!({ "error": "BODY_TOO_LARGE", "message": "The request body has more than 1048576 bytes", "details": { "errorCode": "BODY_TOO_LARGE" } });
        assert_eq!((answer.status, answer.json()), (413, want));
    }
    assert_eq!(app.get("/health").await.json()["status"]["httpApi"], "OK");
    assert_eq!(app.events().await.iter().map(|e| e.data["id"].clone()).collect::<Vec<_>>(), [json!("a"), json!("b")]);
}

// blueprint-test: R11-36.body-that-is-no-utf-8-is-400
#[tokio::test]
async fn body_that_is_no_utf_8_is_400() {
    let app = App::ready().await;
    let around = |bytes: &[u8]| [br#"{"id":"a","name":""#, bytes, br#"","email":"a@example.org"}"#].concat();
    for bytes in [&[0xff][..], &[0xc3], &[0xc0, 0xaf], &[0xed, 0xa0, 0x80], &[0xf4, 0x90, 0x80, 0x80]] {
        let refused = send(&app, LIST, around(bytes), &[]).await;
        assert_eq!((refused.status, refused.json()), (400, refusal("The request body is not valid JSON", "INVALID_BODY")), "{bytes:?}");
    }
    assert_eq!(send(&app, LIST, around(&[0xc3, 0xa4]), &[]).await.status, 200);
    assert_eq!(app.events().await.iter().map(|e| e.data["name"].clone()).collect::<Vec<_>>(), [json!("ä")]);
}

fn packed(bytes: &[u8]) -> Vec<u8> {
    let mut gzip = Command::new("gzip").arg("-c").stdin(Stdio::piped()).stdout(Stdio::piped()).spawn().expect("gzip");
    let (mut to, bytes) = (gzip.stdin.take().expect("a pipe"), bytes.to_vec());
    let writer = std::thread::spawn(move || to.write_all(&bytes).expect("bytes to pack"));
    let out = gzip.wait_with_output().expect("gzip").stdout;
    writer.join().expect("all bytes");
    out
}

// blueprint-test: R11-36.marked-or-encoded-body-is-400
#[test]
fn marked_or_encoded_body_is_400() {
    with_secret(async {
        let app = App::ready().await;
        let plain = firm("a").to_string().into_bytes();
        let marked = [&[0xef, 0xbb, 0xbf][..], &plain].concat();
        let gzip = [("content-encoding", "gzip")];
        let small = packed(&plain);
        let answers = [
            send(&app, LIST, marked.clone(), &[]).await,
            send(&app, LIST, small.clone(), &gzip).await,
            send(&app, LIST, plain.clone(), &gzip).await,
            send(&app, LIST, packed(&[plain.clone(), vec![b' '; 50 * MIB]].concat()), &gzip).await,
            send(&app, HOOK, marked.clone(), &[("x-signature", &signed(&marked))]).await,
            send(&app, HOOK, small.clone(), &[gzip[0], ("x-signature", &signed(&small))]).await,
        ];
        for (n, answer) in answers.iter().enumerate() {
            assert_eq!(answer.refusal(), (400, "INVALID_BODY".to_owned()), "{n}");
        }
        assert_eq!(send(&app, LIST, plain, &[("content-encoding", "identity")]).await.status, 200);
        assert_eq!(app.events().await.len(), 1);
    });
}

// blueprint-test: R11-34.id-has-a-maximum
#[tokio::test]
async fn id_has_a_maximum() {
    let app = App::ready().await;
    assert_eq!(app.post(LIST, &firm(&"b".repeat(200))).await.status, 200);
    for (id, message) in [("a", "The id may have at most 200 characters"), ("/", "The id may only hold ASCII letters, digits, underscore and hyphen")] {
        let refused = app.post(LIST, &firm(&id.repeat(201))).await;
        assert_eq!((refused.status, refused.json()), (400, refusal(message, "INVALID_ID")));
    }
    // A reaction passes on an id from before the limit.
    crate::listing::company::run_list_company(&app.state, firm(&"c".repeat(300)), "c", Some("policy:1:0")).await.expect("a company");
    assert_eq!(app.events().await.iter().map(|e| e.data["id"].as_str().map(str::len)).collect::<Vec<_>>(), [Some(200), Some(300)]);
}

// blueprint-test: R11-37.correlation-header-counts-when-it-is-plain
#[tokio::test]
async fn correlation_header_counts_when_it_is_plain() {
    let app = App::ready().await;
    let (most, more) = ("c".repeat(200), "c".repeat(201));
    let cases: [(&[(&str, &str)], Option<&str>); 6] = [
        (&[("x-correlation-id", &most)], Some(&most)),
        (&[("x-correlation-id", &more)], None),
        (&[("x-correlation-id", ""), ("x-request-id", "second")], Some("second")),
        (&[("x-correlation-id", "two words"), ("request-id", "third")], Some("third")),
        (&[("x-correlation-id", "café")], None),
        (&[], None),
    ];
    for (n, (headers, want)) in cases.into_iter().enumerate() {
        let answer = send(&app, LIST, firm(&format!("id{n}")).to_string(), headers).await;
        assert_eq!(answer.status, 200, "{}", answer.text);
        let given = answer.header("x-correlation-id").to_owned();
        assert_eq!(app.events().await.last().expect("an event").correlation, given.as_str());
        match want {
            Some(want) => assert_eq!(given, want),
            None => assert!(given.len() == 26 && given.chars().all(|c| c.is_ascii_digit() || (c.is_ascii_uppercase() && !"ILOU".contains(c))), "{given}"),
        }
    }
}
