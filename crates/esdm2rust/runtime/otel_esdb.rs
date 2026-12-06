// The EventSourcingDB store's name in the telemetry and the trace context of written events; appended to otel.rs.

const STORE_SYSTEM: &str = "eventsourcingdb";

/// The W3C trace context of the current span, for the `traceparent` of a written event.
pub fn traceparent() -> Option<(String, Option<String>)> {
    let mut carrier = std::collections::HashMap::new();
    TraceContextPropagator::new().inject_context(&tracing::Span::current().context(), &mut carrier);
    let parent = carrier.remove("traceparent")?;
    Some((parent, carrier.remove("tracestate").filter(|s| !s.is_empty())))
}
