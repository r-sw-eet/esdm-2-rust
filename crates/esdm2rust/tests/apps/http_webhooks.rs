use futures::future::join_all;
use mongodb::bson::{Document, doc};
use serde_json::json;

use crate::kit::{App, env, fact, store_fact};
use crate::mail::{signed, with_secret};

/// The same webhook eight times at once, and once more when the read store has forgotten it.
async fn repeated(app: &App, before: usize) {
    let body = json!({ "paymentId": "p1", "amount": 5 }).to_string();
    let signature = signed(body.as_bytes());
    let settle = || async { app.post_text("/hooks/psp/payment-settled", &body, &[("x-signature", &signature)]).await };
    for answer in join_all((0..8).map(|_| settle())).await {
        assert_eq!((answer.status, answer.json()), (200, json!({ "id": "p1" })), "{}", answer.text);
    }
    assert_eq!(app.events().await.len(), before + 1);
    let notes: Vec<String> = app.state.db.list_collection_names().await.expect("the collections").into_iter().filter(|name| name.contains("inbound")).collect();
    assert!(!notes.is_empty());
    for name in notes {
        app.state.db.collection::<Document>(&name).delete_many(doc! {}).await.expect("no notes");
    }
    let late = settle().await;
    assert_eq!((late.status, late.json(), app.events().await.len()), (200, json!({ "id": "p1" }), before + 1), "{}", late.text);
}

// blueprint-test: R10-8.webhook-repeat-is-known-to-the-event-store
#[test]
fn webhook_repeat_is_known_to_the_event_store() {
    with_secret(async {
        let app = App::ready().await;
        let changes = env("APP_SUITE") == "inbound-mutate";
        if changes {
            store_fact(&app.state.store, "/payment/p1", fact("storefront.payment.settled", json!({ "id": "p1", "amount": 1, "status": "settled" })), Vec::new()).await.expect("a payment");
        }
        repeated(&app, usize::from(changes)).await;
    });
}
