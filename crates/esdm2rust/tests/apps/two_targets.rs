use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use serde_json::json;

use crate::kit::{App, eventually};
use crate::store::hook::before_append;

// blueprint-test: R9-17.several-targets-have-one-lane
#[tokio::test]
async fn several_targets_have_one_lane() {
    let app = App::ready().await;
    app.put("lab.right.right-opened", "/right/r", json!({ "right": "r", "note": "n" })).await;
    for left in ["l1", "l2"] {
        app.put("lab.left.left-opened", &format!("/left/{left}"), json!({ "id": left, "right": "r" })).await;
    }
    let (begun, open, held) = (Arc::<Mutex<Vec<String>>>::default(), Arc::new(tokio::sync::Notify::new()), Arc::new(AtomicBool::new(true)));
    let (noted, waiting) = (begun.clone(), open.clone());
    before_append(move |subject| {
        let (waiting, first) = (waiting.clone(), held.swap(false, Ordering::SeqCst));
        noted.lock().expect("the commands").push(subject);
        async move {
            if first {
                waiting.notified().await;
            }
        }
        .boxed()
    });
    crate::worker(&app.state).await.expect("a worker");
    let sent = || begun.lock().expect("the commands").clone();
    eventually("a command", || async { !sent().is_empty() }).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(sent(), ["/left/l1"]);
    open.notify_one();
    eventually("all commands", || async { sent().len() == 4 }).await;
    assert_eq!(sent(), ["/left/l1", "/right/r", "/left/l2", "/right/r"]);
}
