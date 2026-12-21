use crate::control::security::catalog::types::SystemCatalog;
use crate::event::alert::types::*;

fn make_catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn make_alert(name: &str) -> AlertDef {
    AlertDef {
        database_id: 0,
        tenant_id: 1,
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
        notify_targets: vec![NotifyTarget::Topic {
            name: "alerts".into(),
        }],
        enabled: true,
        owner: "admin".into(),
        created_at: 1000,
    }
}

#[test]
fn put_and_load() {
    let cat = make_catalog();
    cat.put_alert_rule(&make_alert("high_temp")).unwrap();

    let all = cat.load_all_alert_rules().unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].name, "high_temp");
    assert_eq!(all[0].severity, "critical");
    assert_eq!(all[0].fire_after, 3);
}

#[test]
fn delete_alert_rule() {
    let cat = make_catalog();
    cat.put_alert_rule(&make_alert("a1")).unwrap();
    assert!(cat.delete_alert_rule(0, 1, "a1").unwrap());
    assert!(!cat.delete_alert_rule(0, 1, "a1").unwrap());
    assert!(cat.load_all_alert_rules().unwrap().is_empty());
}
