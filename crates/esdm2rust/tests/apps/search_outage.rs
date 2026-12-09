use serde_json::json;

use crate::kit::{App, Proxy, fresh, recorded};

// blueprint-test: R11-33.answers-name-no-host
#[tokio::test]
async fn answers_name_no_host() {
    let log = recorded();
    let (mut settings, container) = fresh().await;
    let (proxy, url) = Proxy::before(&settings.mongo_url).await;
    settings.mongo_url = url;
    let app = App::on(settings, container).await;
    app.place().await;
    assert_eq!(app.get("/listing/find-companies").await.status, 200);
    proxy.cut();
    for path in ["/listing/find-companies", "/health/subscriptions"] {
        let answer = app.get(path).await;
        let want = json!({ "error": "SERVICE_UNAVAILABLE", "message": "A store gave no answer in time", "details": { "errorCode": "STORE_UNAVAILABLE" } });
        assert_eq!((answer.status, answer.json()), (503, want), "{path}");
        assert!(log.lines().iter().any(|l| (l.contains(" WARN ") || l.contains("ERROR")) && l.contains(&proxy.address)), "{path}: {:?}", log.lines());
    }
}
