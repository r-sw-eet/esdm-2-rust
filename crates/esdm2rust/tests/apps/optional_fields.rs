use mongodb::bson::{Document, doc};
use serde_json::{Value, json};

use crate::kit::{App, read_model};
use crate::kit_store::event_at;
use crate::process::{FeedEvent, on_event};
use crate::store::DomainEvent;
use crate::work::item::{ItemEvent, ItemState};
use crate::work::read::{key_invoices, project_invoices, project_items};

async fn rows(app: &App, collection: &str) -> Vec<Document> {
    let mut found = read_model(collection).rows(&app.state.db).find(doc! {}).await.expect("the rows");
    let mut rows = Vec::new();
    while found.advance().await.expect("a row") {
        rows.push(found.deserialize_current().expect("a row"));
    }
    rows
}

// blueprint-test: R8-9.absent-optional-field-is-not-stated
#[tokio::test]
async fn absent_optional_field_is_not_stated() {
    let app = App::ready().await;
    let (mut stored, mut seen) = (Vec::new(), Vec::new());
    let given = [("added", json!({})), ("changed", json!({ "note": "a", "size": 3, "extra": "x" })), ("changed", json!({})), ("changed", json!({ "extra": null }))];
    for (position, (name, mut data)) in (1..).zip(given) {
        data["id"] = json!("i1");
        let ty = format!("lab.item.item-{name}");
        stored.push(ItemEvent::from_wire(&ty, &data).expect("an event"));
        project_items(app.state.clone(), event_at(position, &ty, "/item/i1", data)).await.expect("a projection");
        let row = rows(&app, "rm_items").await.remove(0);
        let state = ItemState::fold("i1", &stored);
        let of = |name: &str| row.get(name).cloned().map_or(Value::Null, mongodb::bson::Bson::into_relaxed_extjson);
        seen.push((json!([of("note"), of("size"), of("extra")]), json!([state.note, state.size, state.extra])));
    }
    let want = [json!([null, 7, null]), json!(["a", 3, "x"]), json!(["a", 3, "x"]), json!(["a", 3, null])];
    assert_eq!(seen, want.map(|v| (v.clone(), v)));
}

// blueprint-test: R8-9.mapped-null-leaves-an-optional-field-out
#[tokio::test]
async fn mapped_null_leaves_an_optional_field_out() {
    let app = App::ready().await;
    let data = json!({ "id": "i1", "extra": null });
    crate::policies::on_copy_item(app.state.clone(), event_at(1, "lab.item.item-added", "/item/i1", data.clone())).await.expect("a reaction");
    let copies: Vec<_> = app.events().await.into_iter().map(|e| e.data).collect();
    let event = FeedEvent { id: "1".to_owned(), position: 1, ty: "lab.item.item-added".to_owned(), time: "2026-01-01T00:00:00.000Z".to_owned(), data: data.clone() };
    let step = on_event(&crate::processes::Copies, None, &event).expect("a step").expect("a change");
    assert_eq!((copies, step.commands.into_iter().map(|c| c.data).collect()), (vec![data.clone()], vec![data]));
}

#[tokio::test]
async fn id_the_mapping_omits_is_minted() {
    use crate::process::Process;
    let app = App::ready().await;
    let data = json!({ "id": "i1", "note": "n" });
    let added = event_at(1, "lab.item.item-added", "/item/i1", data.clone());
    assert_eq!(crate::policies::key_slip_of_item(&added).as_deref(), Some("/item/i1"));
    for _ in 0..2 {
        crate::policies::on_slip_of_item(app.state.clone(), added.clone()).await.expect("a reaction");
    }
    let event = FeedEvent { id: "1".to_owned(), position: 1, ty: "lab.item.item-added".to_owned(), time: "2026-01-01T00:00:00.000Z".to_owned(), data };
    let step = on_event(&crate::processes::Slips, None, &event).expect("a step").expect("a change");
    let emitted = &step.commands[0];
    let minted = [crate::reaction::causation_id("policy_slip_of_item_1", added.id(), 0), emitted.id.clone()].map(|cause| uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, cause.as_bytes()).to_string());
    assert_eq!((step.commands.len(), &emitted.data), (1, &json!({ "id": minted[1], "note": "n" })));
    for _ in 0..2 {
        crate::processes::Slips.dispatch(&app.state, &emitted.command, &emitted.id, emitted.data.clone()).await.expect("a command");
    }
    let stored: Vec<_> = app.events().await.into_iter().map(|e| (e.subject, e.data)).collect();
    assert_eq!(stored, minted.map(|id| (format!("/slip/{id}"), json!({ "id": id, "note": "n" }))));
}

// blueprint-test: P1001-2.row-key-is-the-declared-field
#[tokio::test]
async fn row_key_is_the_declared_field() {
    let app = App::ready().await;
    let shown = async || rows(&app, "rm_invoices").await.into_iter().map(|r| (r.get_str("_id").expect("a key").to_owned(), r.contains_key("id"))).collect::<Vec<_>>();
    let raised = event_at(1, "lab.invoice.invoice-raised", "/invoice/i1", json!({ "id": "i1", "invoiceNumber": "R-7" }));
    let printed = event_at(2, "lab.invoice.invoice-printed", "/invoice/i1", json!({ "id": "i1" }));
    assert_eq!((key_invoices(&raised).as_deref(), key_invoices(&printed)), (Some("R-7"), None));
    project_invoices(app.state.clone(), raised).await.expect("a projection");
    project_invoices(app.state.clone(), printed).await.expect("an event of no rule");
    assert_eq!(shown().await, [("R-7".to_owned(), false)]);
}
