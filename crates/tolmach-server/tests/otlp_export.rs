//! With an OTLP endpoint set, `serve`'s telemetry exports spans over HTTP/protobuf, continues a
//! caller's trace, and flushes on shutdown.
#![cfg(feature = "otlp")]

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Bytes;
use axum::http::HeaderMap;
use axum::routing::post;
use tolmach_server::telemetry;

type Seen = Arc<Mutex<Vec<(String, usize, Vec<u8>)>>>;

#[test]
fn spans_reach_the_collector_with_the_callers_trace() {
    // A collector that records what is posted to /v1/traces.
    let seen: Seen = Arc::default();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listener = rt.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
    let addr = listener.local_addr().unwrap();
    let s = seen.clone();
    let app = Router::new().route(
        "/v1/traces",
        post(move |h: HeaderMap, body: Bytes| {
            let s = s.clone();
            async move {
                let ct = h.get("content-type").and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
                s.lock().unwrap().push((ct, body.len(), body.to_vec()));
                ""
            }
        }),
    );
    rt.spawn(async move { axum::serve(listener, app).await.unwrap() });

    // SAFETY: this test binary has one test, and nothing else reads the environment meanwhile.
    unsafe {
        std::env::set_var("OTEL_EXPORTER_OTLP_ENDPOINT", format!("http://{addr}"));
        std::env::set_var("OTEL_SERVICE_NAME", "tolmach-test");
    }
    let t = telemetry::init(false, true);

    let trace_id = "4bf92f3577b34da6a3ce929d0e0e4736";
    let forwarded = {
        let span = tracing::info_span!("ws op", otel.name = "ws place", op = "place");
        telemetry::set_remote_parent(&span, Some(&format!("00-{trace_id}-00f067aa0ba902b7-01")), None);
        let _g = span.enter();
        telemetry::current_context()
    };
    let (tp, _) = forwarded.expect("a recorded span has a trace context");
    assert!(tp.starts_with(&format!("00-{trace_id}-")), "the caller's trace continues: {tp}");
    assert!(!tp.contains("00f067aa0ba902b7"), "as a new span, not the caller's: {tp}");

    t.shutdown();
    let seen = seen.lock().unwrap();
    assert!(!seen.is_empty(), "nothing was exported");
    let (ct, len, body) = &seen[0];
    assert_eq!(ct, "application/x-protobuf");
    assert!(*len > 0);
    let has = |needle: &[u8]| body.windows(needle.len()).any(|w| w == needle);
    assert!(has(b"ws place"), "the span's name is in the export");
    assert!(has(b"tolmach-test"), "OTEL_SERVICE_NAME names the service");
    let raw_trace_id: Vec<u8> = (0..16).map(|i| u8::from_str_radix(&trace_id[2 * i..2 * i + 2], 16).unwrap()).collect();
    assert!(has(&raw_trace_id), "the exported span carries the caller's trace id");
}
