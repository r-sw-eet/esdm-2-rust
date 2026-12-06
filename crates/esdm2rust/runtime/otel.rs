//! OpenTelemetry, the family's telemetry contract: when OTEL_EXPORTER_OTLP_ENDPOINT is set, the app
//! exports the spans `HTTP <method> <path>`, `router.route` and `<store>.writeEvents` and their
//! metrics over OTLP/HTTP JSON; without it every span and instrument here is a no-op.

use std::collections::HashMap;
use std::future::Future;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use axum::extract::Request;
use axum::middleware::Next;
use axum::response::Response;
use opentelemetry::metrics::{Counter, Histogram, Meter, MeterProvider as _};
use opentelemetry::propagation::TextMapPropagator;
use opentelemetry::trace::{Status, TracerProvider as _};
use opentelemetry::{KeyValue, global};
use opentelemetry_otlp::{Protocol, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::propagation::TraceContextPropagator;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::Instrument;
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::Layer;
use tracing_subscriber::filter::filter_fn;
use tracing_subscriber::registry::LookupSpan;

/// Metrics leave every 10 s (nimbus's periodic reader).
pub const EXPORT_INTERVAL_MS: u64 = 10_000;
/// The tracing target of every exported span; spans of other crates stay out of the export.
pub const TARGET: &str = "otel";
/// The instrumentation scope; its name is not part of the family contract.
const SCOPE: &str = "esdm2rust";

/// The exporters of one process; `shutdown` flushes what is still buffered.
pub struct Telemetry {
    traces: SdkTracerProvider,
    metrics: SdkMeterProvider,
}

impl Telemetry {
    /// Registers the exporters when OTEL_EXPORTER_OTLP_ENDPOINT is set; telemetry never takes the app down.
    pub fn from_env(app_name: &str) -> Option<Self> {
        let endpoint = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok()?;
        let endpoint = endpoint.trim_end_matches('/');
        if endpoint.is_empty() {
            return None;
        }
        let service = std::env::var("OTEL_SERVICE_NAME").unwrap_or_else(|_| app_name.to_owned());
        match Self::start(endpoint, &service) {
            Ok(telemetry) => {
                eprintln!("OpenTelemetry SDK registered, exporting to {endpoint}");
                Some(telemetry)
            }
            Err(error) => {
                eprintln!("OpenTelemetry setup failed (continuing without): {error}");
                None
            }
        }
    }

    pub fn start(endpoint: &str, service: &str) -> Result<Self, String> {
        let resource = Resource::builder().with_service_name(service.to_owned()).build();
        let spans = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpJson)
            .with_endpoint(format!("{endpoint}/v1/traces"))
            .build()
            .map_err(|e| e.to_string())?;
        let traces = SdkTracerProvider::builder().with_resource(resource.clone()).with_batch_exporter(spans).build();
        let exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpJson)
            .with_endpoint(format!("{endpoint}/v1/metrics"))
            .build()
            .map_err(|e| e.to_string())?;
        let reader = PeriodicReader::builder(exporter).with_interval(Duration::from_millis(EXPORT_INTERVAL_MS)).build();
        let metrics = SdkMeterProvider::builder().with_resource(resource).with_reader(reader).build();
        global::set_text_map_propagator(TraceContextPropagator::new());
        let meter = metrics.meter(SCOPE);
        let _ = INSTRUMENTS.set(Instruments::new(&meter));
        let _ = METER.set(meter);
        Ok(Self { traces, metrics })
    }

    /// The tracing layer that hands the spans of TARGET to the trace exporter.
    pub fn layer<S>(&self) -> impl Layer<S> + use<S>
    where
        S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    {
        // Only the contract's attributes: no source location, thread, timing or target fields.
        tracing_opentelemetry::layer()
            .with_location(false)
            .with_threads(false)
            .with_tracked_inactivity(false)
            .with_target(false)
            .with_level(false)
            .with_tracer(self.traces.tracer(SCOPE))
            .with_filter(filter_fn(|meta| meta.target() == TARGET))
    }

    /// Flushes and stops both exporters; blocking, so call it off the async workers.
    pub fn shutdown(self) {
        let _ = self.traces.shutdown();
        let _ = self.metrics.shutdown();
    }
}

struct Instruments {
    routed: Counter<u64>,
    routing: Histogram<f64>,
}

impl Instruments {
    fn new(meter: &Meter) -> Self {
        Self {
            routed: meter.u64_counter("router_messages_routed_total").with_description("Total number of messages routed").build(),
            routing: meter
                .f64_histogram("router_routing_duration_seconds")
                .with_description("Duration of message routing in seconds")
                .with_unit("s")
                .build(),
        }
    }
}

static INSTRUMENTS: OnceLock<Instruments> = OnceLock::new();
/// The meter of the running exporter, for the store's own instruments.
static METER: OnceLock<Meter> = OnceLock::new();

fn status(ok: bool) -> &'static str {
    if ok { "success" } else { "error" }
}

/// `router.route`: one command or query, named by its message type, timed and counted like nimbus's router.
pub async fn routed<T, E, F>(router: &str, message_type: &str, correlation_id: &str, run: F) -> Result<T, E>
where
    F: Future<Output = Result<T, E>>,
{
    let span = tracing::info_span!(target: TARGET, "router.route", otel.kind = "internal");
    span.set_attribute("messaging.system", "nimbusRouter");
    span.set_attribute("messaging.router_name", router.to_owned());
    span.set_attribute("messaging.operation", "route");
    span.set_attribute("messaging.destination", message_type.to_owned());
    if !correlation_id.is_empty() {
        span.set_attribute("correlation_id", correlation_id.to_owned());
    }
    let started = Instant::now();
    let result = run.instrument(span.clone()).await;
    if result.is_err() {
        span.set_status(Status::error(""));
    }
    if let Some(m) = INSTRUMENTS.get() {
        let labels = [KeyValue::new("router_name", router.to_owned()), KeyValue::new("message_type", message_type.to_owned())];
        m.routed.add(1, &[labels[0].clone(), labels[1].clone(), KeyValue::new("status", status(result.is_ok()))]);
        m.routing.record(started.elapsed().as_secs_f64(), &labels);
    }
    result
}

/// `HTTP <method> <path>`: the server span of one request, child of the caller's `traceparent`.
pub async fn http(mut request: Request, next: Next) -> Response {
    // The request's correlation id is minted here when the caller sent none, so the span and the command share it.
    if !request.headers().contains_key("x-correlation-id") {
        let minted = axum::http::HeaderValue::from_str(&uuid::Uuid::new_v4().to_string()).expect("a UUID is a header value");
        request.headers_mut().insert("x-correlation-id", minted);
    }
    let method = request.method().to_string();
    let path = request.uri().path().to_owned();
    let span = tracing::info_span!(target: TARGET, "http", otel.name = format!("HTTP {} {}", method, path), otel.kind = "server");
    let headers: HashMap<String, String> = request
        .headers()
        .iter()
        .filter_map(|(name, value)| value.to_str().ok().map(|v| (name.as_str().to_owned(), v.to_owned())))
        .collect();
    let _ = span.set_parent(TraceContextPropagator::new().extract(&headers));
    let host = headers.get("host").map_or("localhost", String::as_str);
    span.set_attribute("http.method", method.clone());
    span.set_attribute("url.path", path.clone());
    span.set_attribute("http.target", format!("http://{host}{}", request.uri()));
    if let Some(correlation_id) = headers.get("x-correlation-id") {
        span.set_attribute("correlation_id", correlation_id.clone());
    }
    let response = next.run(request).instrument(span.clone()).await;
    let code = response.status().as_u16();
    span.set_attribute("http.status_code", i64::from(code));
    if code >= 400 {
        span.set_status(Status::error(""));
    }
    response
}

struct StoreInstruments {
    operations: Counter<u64>,
    duration: Histogram<f64>,
    event_size: Histogram<u64>,
}

static STORE_INSTRUMENTS: OnceLock<StoreInstruments> = OnceLock::new();

fn store_instruments() -> Option<&'static StoreInstruments> {
    let meter = METER.get()?;
    Some(STORE_INSTRUMENTS.get_or_init(|| StoreInstruments {
        operations: meter.u64_counter(format!("{STORE_SYSTEM}_operation_total")).with_description("Total number of event store operations").build(),
        duration: meter
            .f64_histogram(format!("{STORE_SYSTEM}_operation_duration_seconds"))
            .with_description("Duration of event store operations in seconds")
            .with_unit("s")
            .build(),
        event_size: meter
            .u64_histogram(format!("{STORE_SYSTEM}_event_size_bytes"))
            .with_description("Size of events written to the event store in bytes")
            .with_unit("By")
            .build(),
    }))
}

/// `<store>.<operation>`: one call to the event store as a client span, counted and timed.
pub async fn store_call<T, E, F>(operation: &'static str, run: F) -> Result<T, E>
where
    F: Future<Output = Result<T, E>>,
{
    let span = tracing::info_span!(target: TARGET, "store", otel.name = format!("{STORE_SYSTEM}.{operation}"), otel.kind = "client");
    span.set_attribute("db.system", STORE_SYSTEM);
    span.set_attribute("db.operation", operation);
    let started = Instant::now();
    let result = run.instrument(span.clone()).await;
    if result.is_err() {
        span.set_status(Status::error(""));
    }
    if let Some(m) = store_instruments() {
        m.operations.add(1, &[KeyValue::new("operation", operation), KeyValue::new("status", status(result.is_ok()))]);
        m.duration.record(started.elapsed().as_secs_f64(), &[KeyValue::new("operation", operation)]);
    }
    result
}

/// Records the size of one event written to the store, as the app serializes it.
pub fn event_size(bytes: usize) {
    if let Some(m) = store_instruments() {
        m.event_size.record(u64::try_from(bytes).unwrap_or(u64::MAX), &[]);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use axum::Router;
    use axum::body::Bytes;
    use axum::routing::{get, post};
    use tracing_subscriber::layer::SubscriberExt;

    use super::*;

    /// A stand-in OTLP collector that keeps every body posted to it, by path.
    async fn collector() -> (String, Arc<Mutex<Vec<(String, String)>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let keep = |path: &'static str, seen: Arc<Mutex<Vec<(String, String)>>>| {
            post(move |body: Bytes| async move {
                seen.lock().unwrap().push((path.to_owned(), String::from_utf8_lossy(&body).into_owned()));
                "{}"
            })
        };
        let app = Router::new().route("/v1/traces", keep("traces", seen.clone())).route("/v1/metrics", keep("metrics", seen.clone()));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url, seen)
    }

    use serde_json::{Value, json};

    use crate::error::ApiError;
    use crate::http::{CommandBody, CorrelationId, decode};

    #[derive(serde::Deserialize)]
    struct ListCompany {
        #[allow(dead_code, reason = "decoded only to be checked")]
        name: String,
    }

    type Attributes = Vec<(String, String)>;
    /// A span as the test compares it: kind, status code, attributes.
    type Shown = (u64, u64, Attributes);
    /// A metric as the test compares it: name, unit, points (labels, count or value).
    type Metric = (String, String, Vec<(Attributes, u64)>);

    const COMMAND: &str = "directory.company.list-company";
    const QUERY: &str = "directory.listing.find-companies";

    /// A create in the shape the generator emits: the body decoded inside `router.route`, one append.
    async fn list_company(CorrelationId(correlation_id): CorrelationId, CommandBody(body): CommandBody) -> Result<axum::Json<Value>, ApiError> {
        let run = async {
            let _command: ListCompany = decode(body)?;
            store_call("writeEvents", async {
                event_size(r#"{"type":"listed"}"#.len());
                Ok::<_, ApiError>(())
            })
            .await?;
            Ok(json!({ "id": crate::write::minted_id(None) }))
        };
        routed("commandRouter", COMMAND, &correlation_id, run).await.map(axum::Json)
    }

    /// A query whose parameters are refused inside the routed query.
    async fn find_companies(CorrelationId(correlation_id): CorrelationId) -> Result<axum::Json<Value>, ApiError> {
        let run = async { Err::<Value, _>(ApiError::bad_parameter(QUERY, "page", "page is not an integer", "INVALID_PARAMETER")) };
        routed("queryRouter", QUERY, &correlation_id, run).await.map(axum::Json)
    }

    fn text(value: &Value) -> String {
        value.as_str().map_or_else(|| value.to_string(), str::to_owned)
    }

    fn number(value: &Value) -> u64 {
        text(value).parse().unwrap_or_default()
    }

    fn attributes(of: &Value) -> Attributes {
        let mut found: Vec<(String, String)> = of["attributes"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|a| (text(&a["key"]), a["value"].as_object().and_then(|v| v.values().next()).map(text).unwrap_or_default()))
            .collect();
        found.sort();
        found
    }

    // The telemetry contract of the family: the exact span set, kinds, statuses, attributes, metric names, units,
    // labels and counts; a refused field is a router error, a body that is not JSON never reaches the router.
    // The metrics are process-wide totals, so this runs in its own process, spawned by the parent test below.
    #[ignore = "spawned by the_family_telemetry_contract_runs_isolated_from_the_suite"]
    #[tokio::test(flavor = "multi_thread")]
    async fn the_spans_and_metrics_are_the_family_contract_and_a_refused_field_is_a_router_error() {
        assert_eq!(EXPORT_INTERVAL_MS, 10_000);
        let (url, seen) = collector().await;
        let telemetry = Telemetry::start(&url, "otel-test").expect("the exporters start");
        // Global: the server runs each connection on its own task, which a scoped subscriber would miss.
        tracing::subscriber::set_global_default(tracing_subscriber::registry().with(telemetry.layer())).expect("no other test sets one");
        let app: Router = Router::new()
            .route("/listing/list-company", post(list_company))
            .route("/listing/find-companies", get(find_companies))
            .layer(axum::middleware::from_fn(http));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let parent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        let call = |method: &'static str, path: &'static str, body: Option<&'static str>, traceparent: Option<&'static str>| async move {
            tokio::task::spawn_blocking(move || {
                use std::io::{Read, Write};
                let mut stream = std::net::TcpStream::connect(address).unwrap();
                let body = body.unwrap_or_default();
                let trace = traceparent.map(|t| format!("traceparent: {t}\r\n")).unwrap_or_default();
                write!(stream, "{method} {path} HTTP/1.1\r\nHost: {address}\r\n{trace}content-length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                let mut answer = String::new();
                stream.read_to_string(&mut answer).unwrap();
                let status: u16 = answer[9..12].parse().unwrap();
                let json = answer.split_once("\r\n\r\n").map_or(Value::Null, |(_, b)| serde_json::from_str(b).unwrap_or(Value::Null));
                (status, json)
            })
            .await
            .unwrap()
        };
        let first = call("POST", "/listing/list-company", Some(r#"{"name":"Firma"}"#), Some(parent)).await;
        assert_eq!(first.0, 200, "{first:?}");
        let second = call("POST", "/listing/list-company", Some(r#"{"name":"Firma"}"#), None).await;
        let bad_field = call("POST", "/listing/list-company", Some(r#"{"name":7}"#), None).await;
        let not_json = call("POST", "/listing/list-company", Some("not json"), None).await;
        let empty = call("POST", "/listing/list-company", None, None).await;
        let bad_parameter = call("GET", "/listing/find-companies?page=two", None, None).await;
        assert_eq!(second.0, 200);
        let code = |answer: &(u16, Value)| (answer.0, text(&answer.1["error"]), text(&answer.1["details"]["errorCode"]));
        assert_eq!(code(&bad_field), (400, "INVALID_INPUT".into(), "INVALID_INPUT".into()));
        assert_eq!(code(&not_json), (400, "INVALID_INPUT".into(), "INVALID_BODY".into()));
        assert_eq!(code(&empty), (400, "INVALID_INPUT".into(), "INVALID_BODY".into()));
        assert_eq!(code(&bad_parameter), (400, "INVALID_INPUT".into(), "INVALID_PARAMETER".into()));
        tokio::task::spawn_blocking(move || telemetry.shutdown()).await.unwrap();
        let seen = seen.lock().unwrap().clone();

        let spans: Vec<Value> = seen
            .iter()
            .filter(|(p, _)| p == "traces")
            .flat_map(|(_, body)| {
                let body: Value = serde_json::from_str(body).unwrap();
                let mut spans = Vec::new();
                for resource in body["resourceSpans"].as_array().into_iter().flatten() {
                    assert!(attributes(&resource["resource"]).contains(&("service.name".into(), "otel-test".into())));
                    for scope in resource["scopeSpans"].as_array().into_iter().flatten() {
                        spans.extend(scope["spans"].as_array().into_iter().flatten().cloned());
                    }
                }
                spans
            })
            .collect();
        let named = |name: &str| spans.iter().filter(|s| s["name"] == name).collect::<Vec<_>>();
        let mut names: Vec<String> = spans.iter().map(|s| text(&s["name"])).collect();
        names.sort();
        names.dedup();
        let store_span = format!("{STORE_SYSTEM}.writeEvents");
        let mut expected = vec!["HTTP GET /listing/find-companies".to_owned(), "HTTP POST /listing/list-company".to_owned(), "router.route".to_owned(), store_span.clone()];
        expected.sort();
        assert_eq!(names, expected, "no other span");
        // OTLP kinds: 1 internal, 2 server, 3 client; status code 2 is ERROR.
        let shape = |s: &Value| (number(&s["kind"]), number(&s["status"]["code"]));
        let mut server: Vec<(u64, u64, String)> = named("HTTP POST /listing/list-company")
            .iter()
            .map(|s| {
                let attrs = attributes(s);
                let keys: Vec<&str> = attrs.iter().map(|(k, _)| k.as_str()).collect();
                assert_eq!(keys, ["correlation_id", "http.method", "http.status_code", "http.target", "url.path"]);
                (shape(s).0, shape(s).1, attrs[2].1.clone())
            })
            .collect();
        server.sort();
        let at = |status: &str| (2, if status.starts_with('4') { 2 } else { 0 }, status.to_owned());
        assert_eq!(server, [at("200"), at("200"), at("400"), at("400"), at("400")]);
        assert_eq!(named("HTTP POST /listing/list-company").iter().filter(|s| s["traceId"] == "0af7651916cd43dd8448eb211c80319c").count(), 1);
        let mut routed: Vec<Shown> = named("router.route")
            .iter()
            .map(|s| {
                let mut attrs = attributes(s);
                assert!(!attrs[0].1.is_empty() && attrs[0].0 == "correlation_id", "{attrs:?}");
                attrs.remove(0);
                (shape(s).0, shape(s).1, attrs)
            })
            .collect();
        routed.sort();
        let route = |router: &str, ty: &str, error: bool| {
            let attrs = [("messaging.destination", ty), ("messaging.operation", "route"), ("messaging.router_name", router), ("messaging.system", "nimbusRouter")];
            (1, if error { 2 } else { 0 }, attrs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect::<Vec<_>>())
        };
        let mut expected = vec![route("commandRouter", COMMAND, false), route("commandRouter", COMMAND, false), route("commandRouter", COMMAND, true), route("queryRouter", QUERY, true)];
        expected.sort();
        assert_eq!(routed, expected, "the body that is not JSON never reaches the router; every other refusal is a failed route");
        let writes: Vec<Shown> = named(&store_span).iter().map(|s| (shape(s).0, shape(s).1, attributes(s))).collect();
        let write = (3, 0, vec![("db.operation".to_owned(), "writeEvents".to_owned()), ("db.system".to_owned(), STORE_SYSTEM.to_owned())]);
        assert_eq!(writes, [write.clone(), write]);

        // Cumulative metrics: the last export holds the totals.
        let last = seen.iter().rev().find(|(p, _)| p == "metrics").map(|(_, b)| serde_json::from_str::<Value>(b).unwrap()).expect("metrics were exported");
        let mut metrics: Vec<Metric> = Vec::new();
        for resource in last["resourceMetrics"].as_array().into_iter().flatten() {
            for scope in resource["scopeMetrics"].as_array().into_iter().flatten() {
                for metric in scope["metrics"].as_array().into_iter().flatten() {
                    let (points, total) = if metric["sum"].is_object() { (&metric["sum"]["dataPoints"], true) } else { (&metric["histogram"]["dataPoints"], false) };
                    let mut points: Vec<(Attributes, u64)> =
                        points.as_array().into_iter().flatten().map(|p| (attributes(p), if total { number(&p["asInt"]) } else { number(&p["count"]) })).collect();
                    points.sort();
                    metrics.push((text(&metric["name"]), metric["unit"].as_str().unwrap_or_default().to_owned(), points));
                }
            }
        }
        metrics.sort();
        let labels = |pairs: &[(&str, &str)]| pairs.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect::<Vec<_>>();
        let mut expected = vec![
            (format!("{STORE_SYSTEM}_event_size_bytes"), "By".to_owned(), vec![(vec![], 2)]),
            (format!("{STORE_SYSTEM}_operation_duration_seconds"), "s".to_owned(), vec![(labels(&[("operation", "writeEvents")]), 2)]),
            (format!("{STORE_SYSTEM}_operation_total"), String::new(), vec![(labels(&[("operation", "writeEvents"), ("status", "success")]), 2)]),
            (
                "router_messages_routed_total".to_owned(),
                String::new(),
                vec![
                    (labels(&[("message_type", COMMAND), ("router_name", "commandRouter"), ("status", "error")]), 1),
                    (labels(&[("message_type", COMMAND), ("router_name", "commandRouter"), ("status", "success")]), 2),
                    (labels(&[("message_type", QUERY), ("router_name", "queryRouter"), ("status", "error")]), 1),
                ],
            ),
            (
                "router_routing_duration_seconds".to_owned(),
                "s".to_owned(),
                vec![(labels(&[("message_type", COMMAND), ("router_name", "commandRouter")]), 3), (labels(&[("message_type", QUERY), ("router_name", "queryRouter")]), 1)],
            ),
        ];
        expected.sort();
        assert_eq!(metrics, expected);
        println!("contract-proven");
    }

    /// Runs the contract above in its own process: its totals are process-wide, so no other test
    /// of this binary may run while they are collected. The marker proves the run happened.
    #[test]
    fn the_family_telemetry_contract_runs_isolated_from_the_suite() {
        let run = std::process::Command::new(std::env::current_exe().expect("the test binary"))
            .args(["--ignored", "--exact", "otel::tests::the_spans_and_metrics_are_the_family_contract_and_a_refused_field_is_a_router_error", "--nocapture"])
            .output()
            .expect("the test binary re-runs itself");
        let shown = format!("{}{}", String::from_utf8_lossy(&run.stdout), String::from_utf8_lossy(&run.stderr));
        assert!(run.status.success() && shown.contains("contract-proven"), "the isolated telemetry contract failed:\n{shown}");
    }
}
