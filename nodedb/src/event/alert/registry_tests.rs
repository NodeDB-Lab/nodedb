use super::*;
use crate::event::alert::types::{AlertCondition, CompareOp};

fn make_alert(tenant_id: u64, name: &str) -> AlertDef {
    AlertDef {
        database_id: 0,
        tenant_id,
        name: name.into(),
        collection: "metrics".into(),
        where_filter: None,
        condition: AlertCondition {
            agg_func: "avg".into(),
            column: "temperature".into(),
            op: CompareOp::Gt,
            threshold: 90.0,
        },
        group_by: vec!["device_id".into()],
        window_ms: 300_000,
        fire_after: 3,
        recover_after: 2,
        severity: "critical".into(),
        notify_targets: Vec::new(),
        enabled: true,
        owner: "admin".into(),
        created_at: 0,
    }
}

#[test]
fn register_and_get() {
    let reg = AlertRegistry::new();
    reg.register(make_alert(1, "high_temp"));
    assert!(reg.get(0, 1, "high_temp").is_some());
    assert!(reg.get(0, 1, "other").is_none());
    assert!(reg.get(0, 2, "high_temp").is_none());
}

#[test]
fn unregister() {
    let reg = AlertRegistry::new();
    reg.register(make_alert(1, "a1"));
    assert!(reg.unregister(0, 1, "a1"));
    assert!(!reg.unregister(0, 1, "a1"));
    assert!(reg.get(0, 1, "a1").is_none());
}

#[test]
fn list_enabled() {
    let reg = AlertRegistry::new();
    reg.register(make_alert(1, "a1"));
    let mut disabled = make_alert(1, "a2");
    disabled.enabled = false;
    reg.register(disabled);
    let enabled = reg.list_all_enabled();
    assert_eq!(enabled.len(), 1);
    assert_eq!(enabled[0].name, "a1");
}
