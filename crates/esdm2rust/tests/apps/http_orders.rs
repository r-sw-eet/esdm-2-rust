use serde_json::{Value, json};

use crate::kit::App;

const PAY: &str = "/orders/pay-order";

fn illegal() -> (u16, String) {
    (409, "ILLEGAL_TRANSITION".to_owned())
}

// blueprint-test: R3-1.unsafe-mutate-id-is-an-unknown-subject
#[tokio::test]
async fn unsafe_mutate_id_is_an_unknown_subject() {
    let app = App::ready().await;
    assert_eq!(app.post(PAY, &json!({ "id": "a.1", "paidAmount": 5 })).await.refusal(), illegal());
    assert_eq!(app.events().await.len(), 0);
}

// blueprint-test: R4-2.wrong-typed-id-on-a-mutate-is-an-unknown-subject
#[tokio::test]
async fn wrong_typed_id_on_a_mutate_is_an_unknown_subject() {
    let app = App::ready().await;
    assert_eq!(app.post(PAY, &json!({ "id": 7, "paidAmount": 5 })).await.refusal(), illegal());
    assert_eq!(app.post(PAY, &json!({ "id": Value::Null, "paidAmount": 5 })).await.refusal(), illegal());
    assert_eq!(app.post(PAY, &json!({ "paidAmount": 5 })).await.refusal(), (400, "INVALID_INPUT".to_owned()));
    assert_eq!(app.post(PAY, &json!({ "id": "gone-1", "paidAmount": 5 })).await.refusal(), illegal());
}

// blueprint-test: P1002-5.lost-race-decides-again
#[tokio::test]
async fn lost_race_decides_again() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::kit::{fact, store_fact};
    let app = App::ready().await;
    let placed = app.post("/orders/place-order", &json!({ "customerName": "C", "total": 5 })).await;
    assert_eq!(placed.status, 200, "{}", placed.text);
    let id = placed.json()["id"].as_str().expect("an id").to_owned();
    assert_eq!(app.post(PAY, &json!({ "id": id, "paidAmount": 5 })).await.status, 200);
    let (rival, shipped) = (app.state.store.clone(), std::sync::Arc::new(AtomicBool::new(false)));
    crate::store::hook::before_append(move |subject| {
        let (rival, first) = (rival.clone(), !shipped.swap(true, Ordering::SeqCst));
        Box::pin(async move {
            if first {
                let id = subject.rsplit('/').next().expect("an id");
                store_fact(&rival, &subject, fact("orders.order.order-shipped", json!({ "id": id, "status": "shipped" })), Vec::new()).await.expect("a rival");
            }
        })
    });
    let answer = app.post("/orders/ship-order", &json!({ "id": id })).await;
    assert_eq!((answer.refusal(), answer.json()["message"].clone()), (illegal(), json!("ship-order is not allowed while \"shipped\"")));
    let shipped: Vec<_> = app.events().await.into_iter().filter(|e| e.ty.ends_with("order-shipped")).map(|e| e.correlation).collect();
    assert_eq!(shipped, ["corr"], "the rival shipped it");
}
