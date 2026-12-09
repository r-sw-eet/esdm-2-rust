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
use tracing_subscriber::filter::dynamic_filter_fn;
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
        Ok(Self::of(traces, metrics))
    }

    /// Hands the app's spans and metrics to these providers.
    pub fn of(traces: SdkTracerProvider, metrics: SdkMeterProvider) -> Self {
        global::set_text_map_propagator(TraceContextPropagator::new());
        let meter = metrics.meter(SCOPE);
        let _ = INSTRUMENTS.set(Instruments::new(&meter));
        let _ = METER.set(meter);
        Self { traces, metrics }
    }

    /// The tracing layer that hands the spans of TARGET to the trace exporter.
    pub fn layer<S>(&self) -> impl Layer<S> + use<S>
    where
        S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    {
        // Only the contract's attributes. The filter is dynamic, so every span is judged anew: with a static one, a
        // library that only asks whether it may log leaves its answer behind for the next span.
        tracing_opentelemetry::layer()
            .with_location(false)
            .with_threads(false)
            .with_tracked_inactivity(false)
            .with_target(false)
            .with_level(false)
            .with_tracer(self.traces.tracer(SCOPE))
            .with_filter(dynamic_filter_fn(|meta, _| meta.target() == TARGET))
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
pub async fn http(request: Request, next: Next) -> Response {
    let method = request.method().to_string();
    let path = request.uri().path().to_owned();
    let span = tracing::info_span!(target: TARGET, "http", otel.name = format!("HTTP {} {}", method, path), otel.kind = "server");
    let headers: HashMap<String, String> = request
        .headers()
        .iter()
        .filter_map(|(name, value)| value.to_str().ok().map(|v| (name.as_str().to_owned(), v.to_owned())))
        .collect();
    let _ = span.set_parent(TraceContextPropagator::new().extract(&headers));
    span.set_attribute("http.method", method.clone());
    // The query string may hold what a user typed, so no attribute has it.
    span.set_attribute("url.path", path.clone());
    span.set_attribute("http.target", path.clone());
    if let Some(id) = request.extensions().get::<crate::http::CorrelationId>() {
        span.set_attribute("correlation_id", id.0.clone());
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
