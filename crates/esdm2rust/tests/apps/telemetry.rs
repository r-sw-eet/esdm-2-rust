use std::collections::{BTreeMap, BTreeSet};

use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, SpanData};
use serde_json::{Value, json};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use crate::kit::{App, on_postgres};
use crate::otel::Telemetry;

const LIST: &str = "/listing/list-company";
const COMMAND: &str = "directory.company.list-company";
const QUERY: &str = "directory.listing.find-companies";

/// What the app exports, kept in memory.
pub struct Exported {
    spans: InMemorySpanExporter,
    metrics: InMemoryMetricExporter,
    provider: SdkMeterProvider,
}

impl Exported {
    pub fn new() -> Self {
        let (spans, metrics) = (InMemorySpanExporter::default(), InMemoryMetricExporter::default());
        let provider = SdkMeterProvider::builder().with_reader(PeriodicReader::builder(metrics.clone()).build()).build();
        let telemetry = Telemetry::of(SdkTracerProvider::builder().with_simple_exporter(spans.clone()).build(), provider.clone());
        tracing_subscriber::registry().with(telemetry.layer()).init();
        Self { spans, metrics, provider }
    }

    /// The finished spans of this name, oldest first: kind, whether it is an error, and the attributes.
    pub fn named(&self, name: &str) -> Vec<(String, bool, Value)> {
        let shown = |s: &SpanData| {
            let attributes = s.attributes.iter().map(|a| (a.key.to_string(), a.value.as_str().parse::<i64>().map_or_else(|_| json!(a.value.as_str()), Value::from)));
            (format!("{:?}", s.span_kind), matches!(s.status, opentelemetry::trace::Status::Error { .. }), attributes.collect())
        };
        self.all().iter().filter(|s| s.name == name).map(shown).collect()
    }

    pub fn all(&self) -> Vec<SpanData> {
        self.spans.get_finished_spans().expect("the spans")
    }

    /// Every metric with its unit and its points: the labels, and the sum of a counter or the records of a histogram.
    pub fn measured(&self) -> BTreeMap<String, (String, Vec<(Value, u64)>)> {
        fn labels<'a>(of: impl Iterator<Item = &'a opentelemetry::KeyValue>) -> Value {
            of.map(|l| (l.key.to_string(), json!(l.value.as_str()))).collect()
        }
        fn points<T: Copy>(data: &MetricData<T>, sum: impl Fn(T) -> u64) -> Vec<(Value, u64)> {
            match data {
                MetricData::Sum(s) => s.data_points().map(|p| (labels(p.attributes()), sum(p.value()))).collect(),
                MetricData::Histogram(h) => h.data_points().map(|p| (labels(p.attributes()), p.count())).collect(),
                _ => panic!("another kind of metric"),
            }
        }
        self.metrics.reset();
        self.provider.force_flush().expect("the metrics");
        let Some(last) = self.metrics.get_finished_metrics().expect("the metrics").pop() else { return BTreeMap::new() };
        let metrics = last.scope_metrics().flat_map(|scope| scope.metrics());
        metrics
            .map(|m| {
                let mut points = match m.data() {
                    AggregatedMetrics::U64(data) => points(data, |v| v),
                    AggregatedMetrics::F64(data) => points(data, |v| v as u64),
                    AggregatedMetrics::I64(_) => panic!("another kind of number"),
                };
                points.sort_by_key(|(labels, _)| labels.to_string());
                (m.name().to_owned(), (m.unit().to_owned(), points))
            })
            .collect()
    }
}

pub fn store() -> &'static str {
    if on_postgres() { "postgresql" } else { "eventsourcingdb" }
}

fn company(slug: &str, name: Value) -> Value {
    json!({ "slug": slug, "name": name, "district": "ML", "branchCodes": [], "listedOn": "2026-01-01" })
}

async fn six_calls(app: &App) {
    let mut answers = Vec::new();
    for body in [company("a", json!("Firma")), company("b", json!("Firma")), company("c", json!(7))] {
        answers.push(app.post(LIST, &body).await.status);
    }
    answers.push(app.post_text(LIST, "not json", &[]).await.status);
    for request in ["page=two", "district=ML"] {
        answers.push(app.get(&format!("/listing/find-companies?{request}")).await.status);
    }
    assert_eq!(answers, [200, 200, 400, 400, 400, 400]);
}

// blueprint-test: R3-5.spans-are-the-contract
#[tokio::test]
async fn spans_are_the_contract() {
    let (app, exported) = (App::ready().await, Exported::new());
    six_calls(&app).await;
    let one = exported.named("HTTP POST /listing/list-company")[0].2["correlation_id"].clone();
    assert_eq!((&exported.named("router.route")[0].2["correlation_id"], &app.events().await[0].correlation), (&one, &one));
    let write = format!("{}.writeEvents", store());
    let (post, get) = ("HTTP POST /listing/list-company", "HTTP GET /listing/find-companies");
    let all = exported.all();
    let names: BTreeSet<&str> = all.iter().map(|s| s.name.as_ref()).collect();
    assert_eq!(names, BTreeSet::from([post, get, "router.route", &write]));
    let posts = exported.named(post);
    assert_eq!(posts.iter().map(|(kind, error, a)| (kind.as_str(), *error, a["http.status_code"].as_i64())).collect::<Vec<_>>(), [
        ("Server", false, Some(200)),
        ("Server", false, Some(200)),
        ("Server", true, Some(400)),
        ("Server", true, Some(400)),
    ]);
    for (_, _, a) in &posts {
        assert_eq!((&a["http.method"], &a["url.path"]), (&json!("POST"), &json!(LIST)));
        assert!(a["http.target"].as_str().is_some_and(|t| t.ends_with(LIST)) && a["correlation_id"].is_string(), "{a}");
    }
    let routed: Vec<_> = exported.named("router.route");
    let want = [(false, "commandRouter", COMMAND), (false, "commandRouter", COMMAND), (true, "commandRouter", COMMAND), (true, "queryRouter", QUERY), (true, "queryRouter", QUERY)];
    assert_eq!(routed.len(), want.len());
    for ((kind, error, a), (failed, router, destination)) in routed.iter().zip(want) {
        assert_eq!((kind.as_str(), *error, &a["messaging.router_name"], &a["messaging.destination"]), ("Internal", failed, &json!(router), &json!(destination)));
        assert_eq!((&a["messaging.system"], &a["messaging.operation"], a["correlation_id"].is_string()), (&json!("nimbusRouter"), &json!("route"), true));
    }
    let writes = exported.named(&write);
    assert_eq!(writes.len(), 2);
    for (kind, error, a) in writes {
        assert_eq!((kind.as_str(), error, &a["db.system"], &a["db.operation"]), ("Client", false, &json!(store()), &json!("writeEvents")));
    }
}

// blueprint-test: R3-5.metrics-are-the-contract
#[tokio::test(flavor = "multi_thread")]
async fn metrics_are_the_contract() {
    let (app, exported) = (App::ready().await, Exported::new());
    six_calls(&app).await;
    let store = store();
    let measured = exported.measured();
    let names = [
        format!("{store}_event_size_bytes"),
        format!("{store}_operation_duration_seconds"),
        format!("{store}_operation_total"),
        "router_messages_routed_total".to_owned(),
        "router_routing_duration_seconds".to_owned(),
    ];
    assert_eq!(measured.keys().cloned().collect::<Vec<_>>(), names);
    let count = |router: &str, message: &str, status: &str, n: u64| (json!({ "router_name": router, "message_type": message, "status": status }), n);
    let sorted = |points: &[(Value, u64)]| points.iter().map(|(l, n)| (serde_json::to_string(&l.as_object().expect("labels").iter().collect::<BTreeMap<_, _>>()).expect("labels"), *n)).collect::<BTreeSet<_>>();
    let routed = [count("commandRouter", COMMAND, "error", 1), count("commandRouter", COMMAND, "success", 2), count("queryRouter", QUERY, "error", 2)];
    assert_eq!(sorted(&measured[&names[3]].1), sorted(&routed));
    assert_eq!(measured[&names[4]].0, "s");
    for (labels, _) in &measured[&names[4]].1 {
        assert_eq!(labels.as_object().expect("labels").keys().map(String::as_str).collect::<BTreeSet<_>>(), BTreeSet::from(["router_name", "message_type"]));
    }
    assert_eq!(sorted(&measured[&names[2]].1), sorted(&[(json!({ "operation": "writeEvents", "status": "success" }), 2)]));
    assert_eq!(measured[&names[1]], ("s".to_owned(), vec![(json!({ "operation": "writeEvents" }), 2)]));
    assert_eq!(measured[&names[0]], ("By".to_owned(), vec![(json!({}), 2)]));
}

// blueprint-test: R3-6.refused-field-is-a-router-error
#[tokio::test(flavor = "multi_thread")]
async fn refused_field_is_a_router_error() {
    let (app, exported) = (App::ready().await, Exported::new());
    let refused = app.post(LIST, &company("a", json!(7))).await;
    assert_eq!((refused.status, &refused.json()["error"]), (400, &json!("INVALID_INPUT")));
    assert_eq!(exported.named("router.route").iter().map(|(_, error, _)| *error).collect::<Vec<_>>(), [true]);
    let (_, points) = exported.measured().remove("router_messages_routed_total").expect("a count");
    assert_eq!(points, [(json!({ "router_name": "commandRouter", "message_type": COMMAND, "status": "error" }), 1)]);
}

// blueprint-test: R3-6.not-json-never-reaches-the-router
#[tokio::test(flavor = "multi_thread")]
async fn not_json_never_reaches_the_router() {
    let (app, exported) = (App::ready().await, Exported::new());
    assert_eq!(app.post_text(LIST, "not json", &[]).await.refusal(), (400, "INVALID_BODY".to_owned()));
    let spans: Vec<_> = exported.all().iter().map(|s| s.name.to_string()).collect();
    assert_eq!(spans, ["HTTP POST /listing/list-company"]);
    assert!(exported.named(&spans[0])[0].1);
    assert!(!exported.measured().contains_key("router_messages_routed_total"));
}

// blueprint-test: R3-5.no-endpoint-no-telemetry
#[tokio::test]
async fn no_endpoint_no_telemetry() {
    for name in ["OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_SERVICE_NAME"] {
        assert!(std::env::var(name).is_err(), "{name} is set");
    }
    assert!(Telemetry::from_env("app").is_none());
    let collector = tokio::net::TcpListener::bind("127.0.0.1:4318").await;
    let app = App::ready().await;
    assert_eq!(app.get("/health").await.status, 200);
    // Only where the default port is free can a wrong export be seen at it.
    if let Ok(collector) = collector {
        let tried = tokio::time::timeout(std::time::Duration::from_secs(1), collector.accept()).await;
        assert!(tried.is_err(), "a connection to the default collector");
    }
}

// blueprint-test: R3-5.failed-append-is-an-error-span
#[tokio::test(flavor = "multi_thread")]
async fn failed_append_is_an_error_span() {
    let (app, exported) = (App::ready().await, Exported::new());
    use crate::listing::company::{CompanyEvent, Listed};
    let listed: Listed = serde_json::from_value(company("a", json!("Firma"))).expect("an event");
    let listed = Listed { id: Some("d1".to_owned()), ..listed };
    for taken in [false, true] {
        let stored = crate::write::create(&app.state.store, "/company/d1", "c", None, || Ok(vec![CompanyEvent::Listed(listed.clone())])).await;
        assert_eq!(stored.is_err(), taken);
    }
    let write = format!("{}.writeEvents", store());
    assert_eq!(exported.named(&write).iter().map(|(_, error, _)| *error).collect::<Vec<_>>(), [false, true]);
    let (_, points) = exported.measured().remove(&format!("{}_operation_total", store())).expect("a count");
    assert_eq!(points, [(json!({ "operation": "writeEvents", "status": "error" }), 1), (json!({ "operation": "writeEvents", "status": "success" }), 1)]);
}

// blueprint-test: R11-32.span-has-no-query
#[tokio::test]
async fn span_has_no_query() {
    let (app, exported) = (App::ready().await, Exported::new());
    app.get("/listing/find-companies?q=geheim&city=Probehausen").await;
    app.get("/nothing?card=4711").await;
    for path in ["/listing/find-companies", "/nothing"] {
        let spans = exported.named(&format!("HTTP GET {path}"));
        assert_eq!(spans.iter().map(|(_, _, a)| (&a["http.target"], &a["url.path"])).collect::<Vec<_>>(), [(&json!(path), &json!(path))]);
    }
    let told = format!("{:?}", exported.all().iter().map(|s| (s.name.clone(), s.attributes.clone())).collect::<Vec<_>>());
    assert!(!["geheim", "Probehausen", "4711"].iter().any(|text| told.contains(text)), "{told}");
}
