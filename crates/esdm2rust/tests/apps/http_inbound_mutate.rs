use serde_json::json;

use crate::kit::{App, fact, store_fact};
use crate::mail::{signed, with_secret};

// blueprint-test: R7-11.inbound-mutate-answers-the-id
#[test]
fn inbound_mutate_answers_the_id() {
    with_secret(async {
        let app = App::ready().await;
        store_fact(&app.state.store, "/payment/p1", fact("storefront.payment.settled", json!({ "id": "p1", "amount": 1, "status": "settled" })), Vec::new()).await.expect("a payment");
        let body = json!({ "paymentId": "p1", "amount": 5 }).to_string();
        let answer = app.post_text("/hooks/psp/payment-settled", &body, &[("x-signature", &signed(body.as_bytes()))]).await;
        assert_eq!((answer.status, answer.json()), (200, json!({ "id": "p1" })), "{}", answer.text);
        let stored: Vec<_> = app.events().await.into_iter().map(|e| (e.subject, e.data["amount"].clone())).collect();
        assert_eq!(stored, [("/payment/p1".to_owned(), json!(1)), ("/payment/p1".to_owned(), json!(5))]);
    });
}
