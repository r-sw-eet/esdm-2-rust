use serde_json::json;

use crate::kit::{App, fact, store_fact};
use crate::kit_store::event_at;
use crate::policies::{key_block_on_fee, on_block_on_fee};

// blueprint-test: P0005.default-mapping-changes-nothing
#[tokio::test]
async fn default_mapping_changes_nothing() {
    let app = App::ready().await;
    for (ty, data) in [("reader-registered", json!({ "id": "f1", "name": "R", "email": "r@x" })), ("card-issued", json!({ "id": "f1", "cardNumber": "n", "validUntil": "2099-01-01" }))] {
        store_fact(&app.state.store, "/reader/f1", fact(&format!("library.reader.{ty}"), data), Vec::new()).await.expect("a reader");
    }
    // Without a mapping the id of the fine is the one of the command.
    let charged = event_at(9, "library.fine.fine-charged", "/fine/f1", json!({ "id": "f1", "loanId": "l1", "readerId": "r1", "amount": 200, "status": "open" }));
    assert_eq!(key_block_on_fee(&charged).as_deref(), Some("/reader/f1"));
    on_block_on_fee(app.state.clone(), charged).await.expect("a reaction");
    let blocked = app.events().await.pop().expect("an event");
    assert_eq!((blocked.ty.as_str(), blocked.subject.as_str(), &blocked.data["id"], &blocked.data["reason"]), ("library.reader.reader-blocked", "/reader/f1", &json!("f1"), &json!("unpaid fee")));
}
