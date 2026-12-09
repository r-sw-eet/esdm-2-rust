use serde_json::json;

use crate::kit::App;

// blueprint-test: R8-17.create-under-admits-is-accepted
#[tokio::test]
async fn create_under_admits_is_accepted() {
    let app = App::ready().await;
    let charged = app.post("/fines/charge-fine", &json!({ "loanId": "l1", "readerId": "r1", "amount": 200, "reason": "late" })).await;
    assert_eq!(charged.status, 200, "{}", charged.text);
    let events = app.events().await;
    assert_eq!((events.len(), events[0].ty.as_str()), (1, "library.fine.fine-charged"));
}
