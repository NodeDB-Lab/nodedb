use super::*;
use crate::event::alert::types::{AlertCondition, AlertDef, CompareOp};

fn alert(database_id: u64, name: &str, enabled: bool) -> AlertDef {
    AlertDef {
        database_id,
        tenant_id: 1,
        name: name.into(),
        collection: "m".into(),
        where_filter: None,
        condition: AlertCondition {
            agg_func: "avg".into(),
            column: "t".into(),
            op: CompareOp::Gt,
            threshold: 1.0,
        },
        group_by: Vec::new(),
        window_ms: 1000,
        fire_after: 1,
        recover_after: 1,
        severity: "warning".into(),
        notify_targets: Vec::new(),
        enabled,
        owner: "o".into(),
        created_at: 0,
    }
}

/// Two databases may each hold an alert of one name that differ.
#[test]
fn one_name_in_two_databases_is_no_divergence() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
    let registry = AlertRegistry::new();
    for i in 0..16 {
        let name = format!("a{i}");
        for (database_id, enabled) in [(1, true), (2, false)] {
            let def = alert(database_id, &name, enabled);
            catalog.put_alert_rule(&def).expect("put");
            registry.register(def);
        }
    }

    let divergences = verify_alerts(&registry, &catalog).expect("verify");

    assert!(divergences.is_empty(), "{divergences:?}");
}
