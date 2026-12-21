use super::*;
use crate::control::security::audit::{AuditEntry, AuditEvent};
use crate::control::security::siem::config::SiemConfig;

fn entry() -> AuditEntry {
    AuditEntry {
        seq: 1,
        timestamp_us: 0,
        event: AuditEvent::AdminAction,
        tenant_id: None,
        database_id: None,
        auth_user_id: String::new(),
        auth_user_name: String::new(),
        session_id: String::new(),
        source: "test".into(),
        detail: "d".into(),
        prev_hash: String::new(),
    }
}

#[test]
fn unconfigured_exporter_renders_nothing() {
    let mut out = String::new();
    render_prometheus(
        &SiemExporter::strict_for_test(SiemConfig::default()),
        &mut out,
    );
    assert!(out.is_empty());
}

#[test]
fn surfaces_buffer_overflow_drops() {
    let exporter = SiemExporter::strict_for_test(SiemConfig {
        destinations: vec!["webhook".into()],
        buffer_size: 1,
        ..Default::default()
    });
    exporter.push_audit(entry());
    exporter.push_audit(entry()); // Evicts the first.

    let mut out = String::new();
    render_prometheus(&exporter, &mut out);
    assert!(out.contains("nodedb_siem_dropped_events_total{buffer=\"audit\"} 1"));
    assert!(out.contains("nodedb_siem_dropped_events_total{buffer=\"auth\"} 0"));
    assert!(out.contains("nodedb_siem_buffered_events 1"));
    assert!(out.contains("nodedb_siem_buffer_capacity 1"));
    assert!(out.contains("nodedb_siem_delivery_failures_total 0"));
}
