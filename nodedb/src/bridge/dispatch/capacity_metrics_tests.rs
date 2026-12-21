use super::*;
use crate::types::{DatabaseId, TenantId};

fn tenant_scope() -> DispatchCapacityScope {
    DispatchCapacityScope::TenantInflight {
        tenant_id: TenantId::new(7),
        inflight: 4,
        cap: 4,
    }
}

fn database_scope() -> DispatchCapacityScope {
    DispatchCapacityScope::DatabaseSuspended {
        database_id: DatabaseId::new(3),
        core_id: 1,
    }
}

fn queue_scope() -> DispatchCapacityScope {
    DispatchCapacityScope::QueueFull {
        core_id: 0,
        capacity: 8,
    }
}

#[test]
fn each_scope_counts_apart() {
    let metrics = DispatchCapacityMetrics::new();
    metrics.record(&tenant_scope());
    metrics.record(&tenant_scope());
    metrics.record(&queue_scope());

    assert_eq!(metrics.refusals(&tenant_scope()), 2);
    assert_eq!(metrics.refusals(&database_scope()), 0);
    assert_eq!(metrics.refusals(&queue_scope()), 1);
}

#[test]
fn the_label_is_the_scope_not_its_ids() {
    let metrics = DispatchCapacityMetrics::new();
    metrics.record(&tenant_scope());
    metrics.record(&DispatchCapacityScope::TenantInflight {
        tenant_id: TenantId::new(99),
        inflight: 1,
        cap: 1,
    });
    assert_eq!(metrics.refusals(&tenant_scope()), 2);
}

#[test]
fn exposition_has_one_series_per_scope() {
    let metrics = DispatchCapacityMetrics::new();
    metrics.record(&database_scope());
    let mut out = String::new();
    metrics.write_prometheus(&mut out);

    assert!(
        out.contains("# TYPE nodedb_dispatch_capacity_busy_total counter"),
        "{out}"
    );
    assert!(
        out.contains(r#"nodedb_dispatch_capacity_busy_total{scope="tenant_inflight"} 0"#),
        "{out}"
    );
    assert!(
        out.contains(r#"nodedb_dispatch_capacity_busy_total{scope="database_suspended"} 1"#),
        "{out}"
    );
    assert!(
        out.contains(r#"nodedb_dispatch_capacity_busy_total{scope="queue_full"} 0"#),
        "{out}"
    );
    assert_eq!(out.lines().count(), 2 + SCOPE_LABELS.len(), "{out}");
}
