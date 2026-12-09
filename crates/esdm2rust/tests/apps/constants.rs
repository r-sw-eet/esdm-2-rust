use std::time::Duration;

use crate::kit::{env, ran, value};
use crate::standin::{Reply, StandIn};

fn ms(of: Duration) -> u128 {
    of.as_millis()
}

// blueprint-test: S4.constants-have-their-values
#[tokio::test]
async fn constants_have_their_values() {
    use crate::{app, external_runtime as external, failure, health, http, ops, otel, process, registry, rows, search_runtime as search, subscription, text_runtime as text, write};
    assert_eq!((failure::DETERMINISTIC_ATTEMPTS, ms(failure::INITIAL_DELAY), ms(failure::MAX_DELAY), failure::UNREADABLE_ERROR), (3, 500, 30_000, "unreadable error"));
    assert_eq!((crate::error::MAX_CAUSES, write::ATTEMPTS, http::MAX_BODY_DEPTH), (32, 3, 100));
    assert_eq!((http::MAX_BODY_BYTES, write::MAX_ID_LENGTH, external::LOGGED_ANSWER_CHARS), (1_048_576, 200, 2_000));
    assert_eq!((ms(registry::DEGRADED_AFTER), registry::HALTED_LIST_CAP), (300_000, 100));
    assert_eq!((subscription::IN_FLIGHT, subscription::WINDOW, subscription::WINDOW_BYTES, ms(subscription::STOP_DEADLINE)), (16, 1024, 67_108_864, 8_000));
    assert_eq!((ms(subscription::SAVE_EVERY), ms(subscription::STANDSTILL), ms(subscription::RELEASE_POLL)), (100, 30_000, 1_000));
    assert_eq!((ms(app::BEAT_EVERY), ops::ALIVE_WITHIN.num_milliseconds(), ms(health::DEADLINE)), (5_000, 30_000, 2_000));
    assert_eq!((ms(app::WORKER_BEAT_EVERY), ms(registry::WORKER_BEAT_STALE), ms(app::STANDS_STILL)), (10_000, 60_000, 30_000));
    assert_eq!((app::MONGO_POOL, ms(app::MONGO_WAIT), ms(app::MONGO_LIFE), ms(app::MONGO_CONNECT), ms(app::MONGO_READ)), (100, 5_000, 30_000, 10_000, 10_000));
    assert_eq!((process::COMMIT_RACES, ms(process::TICK), process::MAX_DISPATCHES, ms(process::MAX_WAKE)), (16, 250, 8, 3_600_000));
    assert_eq!((rows::UPGRADE_BATCH, ms(rows::DELETED_KEEP), ms(rows::DELETED_SWEEP)), (500, 86_400_000, 3_600_000));
    assert_eq!((external::HANDLER_ROUNDS, ms(external::HANDLER_ROUND_PAUSE), ms(external::OUTBOUND_TIMEOUT)), (2, 1_000, 10_000));
    assert_eq!((text::FOLDED_LIMIT, search::FACTOR_LIMIT, otel::EXPORT_INTERVAL_MS), (50_000, 200_000, 10_000));
    crate::kit_store::constants();
}

// blueprint-test: S4.api-healthcheck-needs-200
#[tokio::test]
async fn api_healthcheck_needs_200() {
    let compose = std::fs::read_to_string(format!("{}/compose.yaml", env("APP_DIR"))).expect("the compose file");
    let api = &compose[compose.find("\n  api:\n").expect("the api")..compose.find("\n  worker:\n").expect("the worker")];
    let test = api.lines().find_map(|l| l.trim().strip_prefix("test: ")).expect("a healthcheck");
    let command: Vec<String> = serde_json::from_str(test).expect("a list");
    assert_eq!(command[..2], ["CMD", "app"]);
    let args: Vec<&str> = command[2..].iter().map(String::as_str).collect();
    let (settings, _container) = crate::kit::fresh().await;
    let mut codes = Vec::new();
    for status in [200, 503] {
        let api = StandIn::new(move |_| Reply::new(status, value(1))).await;
        let port = api.url.rsplit(':').next().expect("a port").to_owned();
        codes.push(ran(&settings, &args, &[("HTTP_PORT", &port)]).await.code);
        assert_eq!(api.asked().iter().map(|a| a.path.clone()).collect::<Vec<_>>(), ["/health"]);
    }
    let closed = std::net::TcpListener::bind("127.0.0.1:0").and_then(|l| l.local_addr()).expect("a port").port().to_string();
    codes.push(ran(&settings, &args, &[("HTTP_PORT", &closed)]).await.code);
    assert!(codes[0] == 0 && codes[1] != 0 && codes[2] != 0, "{codes:?}");
}
