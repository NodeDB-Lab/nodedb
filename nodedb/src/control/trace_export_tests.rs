use super::*;

#[test]
fn disabled_is_noop() {
    let exp = TraceExporter::disabled();
    assert!(!exp.is_enabled());
    let now = SystemTime::now();
    // emit on disabled exporter must not panic — the internal
    // spawn path is guarded behind the is_enabled check.
    exp.emit(EmitSpanParams {
        span_name: "noop",
        trace_id: nodedb_types::TraceId::ZERO,
        start: now,
        end: now,
        tenant_id: 0,
        vshard_id: 0,
        status_ok: true,
    });
}

fn collector_policy() -> Arc<EgressPolicy> {
    Arc::new(EgressPolicy::from_parts(true, &["collector".into()], &[]).expect("valid policy"))
}

#[test]
fn endpoint_controls_enabled_flag() {
    let on = TraceExporter::new(
        "http://collector:4318",
        Duration::from_secs(1),
        collector_policy(),
    )
    .expect("an allow-listed endpoint");
    let off = TraceExporter::new(String::new(), Duration::from_secs(1), collector_policy())
        .expect("an empty endpoint");
    assert!(on.is_enabled());
    assert!(!off.is_enabled());
}

#[test]
fn an_endpoint_outside_the_egress_policy_is_refused() {
    let strict = Arc::new(EgressPolicy::strict());
    for endpoint in [
        "http://collector:4318",
        "https://127.0.0.1:4318",
        "http://169.254.169.254/latest",
    ] {
        let refused = TraceExporter::new(endpoint, Duration::from_secs(1), Arc::clone(&strict));
        assert!(
            matches!(refused, Err(TraceExporterError::Egress(_))),
            "{endpoint}"
        );
    }
}
