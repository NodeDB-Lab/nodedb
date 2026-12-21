use super::*;

#[test]
fn generate_unique_ids() {
    let id1 = generate_trace_id();
    let id2 = generate_trace_id();
    assert_ne!(id1, id2);
}

#[test]
fn generate_produces_nonzero_id() {
    let id = generate_trace_id();
    assert_ne!(id, TraceId::ZERO);
}

#[test]
fn extract_from_traceparent_header() {
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        "traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
            .parse()
            .unwrap(),
    );
    let id = extract_from_headers(&headers);
    assert_eq!(id.to_string(), "4bf92f3577b34da6a3ce929d0e0e4736");
}

#[test]
fn extract_from_x_trace_id_header() {
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        "x-trace-id",
        "4bf92f3577b34da6a3ce929d0e0e4736".parse().unwrap(),
    );
    let id = extract_from_headers(&headers);
    assert_eq!(id.to_string(), "4bf92f3577b34da6a3ce929d0e0e4736");
}

#[test]
fn traceparent_takes_priority_over_x_trace_id() {
    let mut headers = axum::http::HeaderMap::new();
    headers.insert(
        "traceparent",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
            .parse()
            .unwrap(),
    );
    headers.insert(
        "x-trace-id",
        "aaaabbbbccccddddaaaabbbbccccdddd".parse().unwrap(),
    );
    let id = extract_from_headers(&headers);
    assert_eq!(id.to_string(), "4bf92f3577b34da6a3ce929d0e0e4736");
}

#[test]
fn extract_generates_when_missing() {
    let headers = axum::http::HeaderMap::new();
    let id = extract_from_headers(&headers);
    assert_ne!(id, TraceId::ZERO);
}

#[test]
fn pgwire_param_extraction_roundtrips() {
    let tid = TraceId::generate();
    let mut params = std::collections::HashMap::new();
    params.insert("trace_id".into(), tid.to_string());
    let extracted = extract_from_pgwire_params(&params);
    assert_eq!(extracted, tid);
}

#[test]
fn pgwire_param_generates_when_missing() {
    let params = std::collections::HashMap::new();
    let id = extract_from_pgwire_params(&params);
    assert_ne!(id, TraceId::ZERO);
}
