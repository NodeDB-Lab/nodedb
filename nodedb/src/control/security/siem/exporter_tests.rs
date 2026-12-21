use super::*;
use crate::control::security::audit::AuditEvent;

fn test_entry(seq: u64) -> AuditEntry {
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

fn webhook_config(buffer_size: usize) -> SiemConfig {
    SiemConfig {
        destinations: vec!["webhook".into()],
        webhook_url: "https://siem.invalid/ingest".into(),
        buffer_size,
        ..Default::default()
    }
}

#[test]
fn buffer_and_drain() {
    let exporter = SiemExporter::strict_for_test(SiemConfig::default());
    exporter.push_audit(test_entry(1));
    exporter.push_audit(test_entry(2));
    exporter.push_auth(test_entry(3));

    assert_eq!(exporter.buffered_count(), 3);

    let audit = exporter.drain_audit();
    assert_eq!(audit.len(), 2);
    assert_eq!(exporter.buffered_count(), 1); // auth still buffered.
}

#[test]
fn push_past_buffer_size_is_bounded_and_counted() {
    let exporter = SiemExporter::strict_for_test(webhook_config(3));
    for seq in 0..10 {
        exporter.push_audit(test_entry(seq));
    }
    assert_eq!(
        exporter.buffered_count(),
        3,
        "buffer must not grow past cap"
    );
    assert_eq!(exporter.dropped_audit_events(), 7);
    assert_eq!(exporter.dropped_auth_events(), 0);

    // Eviction is oldest-first: the newest events survive.
    let remaining: Vec<u64> = exporter.drain_audit().iter().map(|e| e.seq).collect();
    assert_eq!(remaining, vec![7, 8, 9]);
}

#[test]
fn zero_capacity_buffers_nothing_and_counts_every_event() {
    let exporter = SiemExporter::strict_for_test(webhook_config(0));
    exporter.push_audit(test_entry(1));
    exporter.push_auth(test_entry(2));
    assert_eq!(exporter.buffered_count(), 0);
    assert_eq!(exporter.dropped_audit_events(), 1);
    assert_eq!(exporter.dropped_auth_events(), 1);
}

#[test]
fn requeue_restores_order_and_respects_the_ceiling() {
    let exporter = SiemExporter::strict_for_test(webhook_config(3));
    exporter.push_audit(test_entry(10));
    // Two in-flight events come back ahead of the one that arrived after.
    exporter.requeue_audit(vec![test_entry(1), test_entry(2)]);
    let order: Vec<u64> = exporter.drain_audit().iter().map(|e| e.seq).collect();
    assert_eq!(order, vec![1, 2, 10]);
    assert_eq!(exporter.dropped_audit_events(), 0);

    // Requeueing more than fits drops the oldest requeued entries.
    exporter.push_audit(test_entry(20));
    exporter.push_audit(test_entry(21));
    exporter.requeue_audit(vec![test_entry(1), test_entry(2), test_entry(3)]);
    let order: Vec<u64> = exporter.drain_audit().iter().map(|e| e.seq).collect();
    assert_eq!(order, vec![3, 20, 21]);
    assert_eq!(exporter.dropped_audit_events(), 2);
}

#[test]
fn webhook_payload_with_hmac() {
    let config = SiemConfig {
        webhook_hmac_secret: "test_secret".into(),
        ..Default::default()
    };
    let exporter = SiemExporter::strict_for_test(config);

    let (body, signature) = exporter
        .build_webhook_payload(&[test_entry(1)])
        .expect("payload builds");
    assert!(body.contains("nodedb"));
    assert!(!signature.is_empty());
    assert_eq!(signature.len(), 64); // SHA-256 hex = 64 chars.
    assert_eq!(signature, compute_hmac("test_secret", &body));
}

#[test]
fn webhook_payload_carries_the_whole_drained_batch() {
    let exporter = SiemExporter::strict_for_test(webhook_config(10));
    let batch = vec![test_entry(1), test_entry(2), test_entry(3)];
    let (body, signature) = exporter
        .build_webhook_payload(&batch)
        .expect("payload builds");
    assert!(body.contains("\"event_count\":3"));
    assert!(signature.is_empty(), "no secret configured → no signature");
}

#[test]
fn hmac_consistency() {
    let sig1 = compute_hmac("secret", "hello");
    let sig2 = compute_hmac("secret", "hello");
    assert_eq!(sig1, sig2);

    let sig3 = compute_hmac("secret", "world");
    assert_ne!(sig1, sig3);
}

#[test]
fn default_exporter_is_not_configured() {
    assert!(!SiemExporter::strict_for_test(SiemConfig::default()).is_configured());
    assert!(SiemExporter::strict_for_test(webhook_config(1)).is_configured());
}
