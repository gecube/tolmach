//! Logging, and with the `otlp` feature, span export over OTLP.
//!
//! Spans leave the process only when an OTLP endpoint is configured through the standard
//! variables: `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` or `OTEL_EXPORTER_OTLP_ENDPOINT` (HTTP/protobuf,
//! usually port 4318). `OTEL_SERVICE_NAME` (default `tolmach`), `OTEL_RESOURCE_ATTRIBUTES`,
//! `OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_TRACES_SAMPLER` and `OTEL_SDK_DISABLED` work as in other
//! OpenTelemetry SDKs. Without an endpoint nothing is exported and nothing changes.
//!
//! Trace context crosses the WebSocket protocol as optional `traceparent` and `tracestate` fields
//! of an operation (W3C Trace Context), so a client's trace continues into the gateway and, for an
//! order a standby forwards, into the leader.

use tracing::Span;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

/// Keeps the exporter alive; [`Telemetry::shutdown`] flushes what is buffered.
pub struct Telemetry {
    #[cfg(feature = "otlp")]
    provider: Option<opentelemetry_sdk::trace::SdkTracerProvider>,
}

impl Telemetry {
    /// Flushes buffered spans and stops the exporter. Call it outside the async runtime, once.
    pub fn shutdown(self) {
        #[cfg(feature = "otlp")]
        if let Some(p) = self.provider
            && let Err(e) = p.shutdown()
        {
            eprintln!("otlp: shutdown: {e}");
        }
    }
}

/// Installs the global subscriber: `RUST_LOG` filtering (default `info`), text or JSON lines on
/// stdout, and when `export` is set and an endpoint is configured, the OTLP span exporter.
pub fn init(json: bool, export: bool) -> Telemetry {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let fmt =
        if json { tracing_subscriber::fmt::layer().json().boxed() } else { tracing_subscriber::fmt::layer().boxed() };
    #[cfg(feature = "otlp")]
    {
        let (tracer, provider, note) = if export { otlp::tracer() } else { (None, None, None) };
        let otel = tracer.map(|t| tracing_opentelemetry::layer().with_tracer(t));
        tracing_subscriber::registry().with(filter).with(fmt).with(otel).init();
        if let Some(note) = note {
            tracing::info!("{note}");
        }
        Telemetry { provider }
    }
    #[cfg(not(feature = "otlp"))]
    {
        let _ = export;
        tracing_subscriber::registry().with(filter).with(fmt).init();
        Telemetry {}
    }
}

/// Makes `span` a child of the remote span named by a W3C `traceparent` (and `tracestate`), if
/// one is given and well formed. Without the `otlp` feature it does nothing.
pub fn set_remote_parent(span: &Span, traceparent: Option<&str>, tracestate: Option<&str>) {
    #[cfg(feature = "otlp")]
    otlp::set_remote_parent(span, traceparent, tracestate);
    #[cfg(not(feature = "otlp"))]
    let _ = (span, traceparent, tracestate);
}

/// The W3C trace context of the current span, as (`traceparent`, `tracestate`), when it is
/// being recorded; for an operation sent on to another replica.
pub fn current_context() -> Option<(String, Option<String>)> {
    #[cfg(feature = "otlp")]
    return otlp::current_context();
    #[cfg(not(feature = "otlp"))]
    None
}

#[cfg(feature = "otlp")]
mod otlp {
    use std::collections::HashMap;

    use opentelemetry::propagation::TextMapPropagator;
    use opentelemetry::trace::{TraceContextExt, TracerProvider as _};
    use opentelemetry_sdk::propagation::TraceContextPropagator;
    use opentelemetry_sdk::trace::{SdkTracer, SdkTracerProvider};
    use tracing::Span;
    use tracing_opentelemetry::OpenTelemetrySpanExt;

    fn set(name: &str) -> Option<String> {
        std::env::var(name).ok().filter(|v| !v.trim().is_empty())
    }

    /// The tracer and its provider, or none when export is off or cannot start (said on
    /// stderr: the gateway runs without traces rather than not at all).
    pub(super) fn tracer() -> (Option<SdkTracer>, Option<SdkTracerProvider>, Option<String>) {
        if set("OTEL_SDK_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true"))
            || set("OTEL_TRACES_EXPORTER").is_some_and(|v| v.eq_ignore_ascii_case("none"))
        {
            return (None, None, None);
        }
        let Some(endpoint) = set("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").or_else(|| set("OTEL_EXPORTER_OTLP_ENDPOINT"))
        else {
            return (None, None, None);
        };
        if set("OTEL_EXPORTER_OTLP_PROTOCOL").is_some_and(|p| p.eq_ignore_ascii_case("grpc")) {
            eprintln!("otlp: OTEL_EXPORTER_OTLP_PROTOCOL=grpc is not supported; tolmach sends http/protobuf");
        }
        let exporter = match opentelemetry_otlp::SpanExporter::builder().with_http().build() {
            Ok(e) => e,
            Err(e) => {
                eprintln!("otlp: span export off: {e}");
                return (None, None, None);
            }
        };
        let mut resource = opentelemetry_sdk::Resource::builder();
        if set("OTEL_SERVICE_NAME").is_none() {
            resource = resource.with_service_name("tolmach");
        }
        let resource =
            resource.with_attribute(opentelemetry::KeyValue::new("service.version", env!("CARGO_PKG_VERSION"))).build();
        let provider = SdkTracerProvider::builder().with_batch_exporter(exporter).with_resource(resource).build();
        let tracer = provider.tracer("tolmach");
        opentelemetry::global::set_text_map_propagator(TraceContextPropagator::new());
        let note = format!("otlp: exporting spans to {endpoint} (http/protobuf)");
        (Some(tracer), Some(provider), Some(note))
    }

    pub(super) fn set_remote_parent(span: &Span, traceparent: Option<&str>, tracestate: Option<&str>) {
        let Some(tp) = traceparent else { return };
        let mut carrier = HashMap::from([("traceparent".to_string(), tp.to_string())]);
        if let Some(ts) = tracestate {
            carrier.insert("tracestate".to_string(), ts.to_string());
        }
        let cx = TraceContextPropagator::new().extract(&carrier);
        if cx.span().span_context().is_valid() {
            let _ = span.set_parent(cx);
        }
    }

    pub(super) fn current_context() -> Option<(String, Option<String>)> {
        let cx = Span::current().context();
        if !cx.span().span_context().is_valid() {
            return None;
        }
        let mut carrier: HashMap<String, String> = HashMap::new();
        TraceContextPropagator::new().inject_context(&cx, &mut carrier);
        let tp = carrier.remove("traceparent")?;
        Some((tp, carrier.remove("tracestate").filter(|s| !s.is_empty())))
    }
}
