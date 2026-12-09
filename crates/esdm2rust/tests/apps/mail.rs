//! The handler that sends a mail, and the receiver it sends it to.

use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::external::{key_send_welcome_mail, on_send_welcome_mail};
use crate::kit::{App, eventually};
use crate::standin::{Reply, StandIn};

pub const ID: &str = "handler_send_welcome_mail_1";

/// Runs the test with the address of the mail receiver in the environment, before any thread reads it.
pub fn with_receiver<F: Future<Output = ()>>(test: impl FnOnce(std::net::TcpListener) -> F) {
    let port = std::net::TcpListener::bind("127.0.0.1:0").expect("a port");
    port.set_nonblocking(true).expect("a port");
    let url = format!("http://{}", port.local_addr().expect("an address"));
    // SAFETY: no other thread runs yet.
    unsafe { std::env::set_var("POSTBOX_BASE_URL", url) };
    tokio::runtime::Runtime::new().expect("a runtime").block_on(test(port));
}

pub fn receiver(port: std::net::TcpListener, answer: impl Fn() -> Reply + Send + Sync + 'static) -> StandIn {
    StandIn::at(TcpListener::from_std(port).expect("a port"), None, move |_| answer())
}

pub async fn started() -> App {
    let app = App::ready().await;
    tokio::spawn(crate::projection::run(app.state.clone(), ID, on_send_welcome_mail, key_send_welcome_mail));
    app
}

pub async fn list(app: &App, id: &str) -> String {
    let listed = app.post("/listing/list-company", &json!({ "id": id, "name": "Firma", "email": "firma@example.org" })).await;
    assert_eq!(listed.status, 200, "{}", listed.text);
    let event = app.events().await.pop().expect("an event").id;
    format!("{ID}:{event}:0")
}

pub async fn status(app: &App) -> Value {
    app.state.subscriptions.all().await.expect("the status").iter().map(|s| s.entry()).find(|s| s["id"] == ID).expect("a subscription")
}

pub async fn until(app: &App, state: &str) -> Value {
    eventually(state, || async { status(app).await["state"] == state }).await;
    status(app).await
}

pub async fn settled(app: &App) {
    let last = app.events().await.last().expect("an event").position();
    eventually("the cursor is at the end", || async { crate::cursor::load(&app.state.db, ID).await.expect("a cursor") == Some(last) }).await;
}

pub fn keys(receiver: &StandIn) -> Vec<String> {
    receiver.asked().iter().map(|a| a.header("idempotency-key").to_owned()).collect()
}

/// The signature of a webhook body under the secret of `with_secret`.
pub fn signed(body: &[u8]) -> String {
    use hmac::{Hmac, KeyInit, Mac};
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(b"hook-secret").expect("a key");
    mac.update(body);
    hex::encode(mac.finalize().into_bytes())
}

/// Runs the test with the secret of the webhooks in the environment.
pub fn with_secret(test: impl Future<Output = ()>) {
    // SAFETY: no other thread runs yet.
    unsafe { std::env::set_var("PSP_WEBHOOK_SECRET", "hook-secret") };
    tokio::runtime::Runtime::new().expect("a runtime").block_on(test);
}
