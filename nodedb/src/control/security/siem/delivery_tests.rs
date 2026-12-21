use super::*;
use crate::control::security::audit::AuditEvent;
use crate::control::security::siem::config::SiemConfig;

fn exporter(config: SiemConfig) -> SiemExporter {
    SiemExporter::strict_for_test(config)
}

fn entry(seq: u64) -> AuditEntry {
    AuditEntry {
        seq,
        timestamp_us: 0,
        event: AuditEvent::AuthSuccess,
        tenant_id: None,
        database_id: None,
        auth_user_id: "u1".into(),
        auth_user_name: "alice".into(),
        session_id: "s1".into(),
        source: "10.0.0.1".into(),
        detail: "test".into(),
        prev_hash: String::new(),
    }
}

#[tokio::test]
async fn no_webhook_url_is_idle_and_keeps_the_buffer() {
    let exporter = exporter(SiemConfig {
        destinations: vec!["splunk".into()],
        ..Default::default()
    });
    exporter.push_audit(entry(1));
    assert_eq!(exporter.flush_webhook().await, DeliveryOutcome::Idle);
    assert_eq!(exporter.buffered_count(), 1);
}

#[tokio::test]
async fn empty_buffers_are_idle() {
    let exporter = exporter(SiemConfig {
        destinations: vec!["webhook".into()],
        webhook_url: "http://127.0.0.1:1/ingest".into(),
        ..Default::default()
    });
    assert_eq!(exporter.flush_webhook().await, DeliveryOutcome::Idle);
}

/// No local HTTP sink is available in unit tests, so the success path is
/// covered by payload-construction tests; here the reachable behaviour is
/// the failure path. The strict egress policy refuses the IP-literal URL,
/// and the refusal must requeue every event and count the failure rather
/// than silently discarding the batch.
#[tokio::test]
async fn failed_delivery_requeues_both_buffers() {
    let exporter = exporter(SiemConfig {
        destinations: vec!["webhook".into()],
        webhook_url: "http://127.0.0.1:1/ingest".into(),
        webhook_timeout_secs: 2,
        ..Default::default()
    });
    exporter.push_audit(entry(1));
    exporter.push_audit(entry(2));
    exporter.push_auth(entry(3));

    assert_eq!(exporter.flush_webhook().await, DeliveryOutcome::Failed(3));
    assert_eq!(exporter.delivery_failures(), 1);
    assert_eq!(exporter.delivered_events(), 0);
    assert_eq!(exporter.buffered_count(), 3, "batch must be retryable");
    assert_eq!(exporter.dropped_audit_events(), 0);
    assert_eq!(exporter.dropped_auth_events(), 0);

    let audit: Vec<u64> = exporter.drain_audit().iter().map(|e| e.seq).collect();
    let auth: Vec<u64> = exporter.drain_auth().iter().map(|e| e.seq).collect();
    assert_eq!(audit, vec![1, 2], "audit events return to the audit buffer");
    assert_eq!(auth, vec![3], "auth events return to the auth buffer");
}
