use super::*;
use crate::control::security::catalog::trigger_types::{
    TriggerBatchMode, TriggerEvents, TriggerExecutionMode, TriggerGranularity, TriggerSecurity,
    TriggerTiming,
};

fn catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn trigger(database_id: DatabaseId, body_sql: &str) -> StoredTrigger {
    StoredTrigger {
        tenant_id: 1,
        database_id,
        name: "same_name".into(),
        collection: "items".into(),
        timing: TriggerTiming::After,
        events: TriggerEvents {
            on_insert: true,
            on_update: false,
            on_delete: false,
        },
        granularity: TriggerGranularity::Row,
        when_condition: None,
        body_sql: body_sql.into(),
        priority: 0,
        enabled: true,
        execution_mode: TriggerExecutionMode::Async,
        security: TriggerSecurity::Invoker,
        batch_mode: TriggerBatchMode::BatchSafe,
        owner: "admin".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: Default::default(),
    }
}

#[test]
fn triggers_are_isolated_by_database() {
    let catalog = catalog();
    let db1 = DatabaseId::new(1);
    let db2 = DatabaseId::new(2);
    catalog
        .put_trigger(&trigger(db1, "BEGIN SELECT 1; END"))
        .unwrap();
    catalog
        .put_trigger(&trigger(db2, "BEGIN SELECT 2; END"))
        .unwrap();

    assert_eq!(
        catalog
            .get_trigger_in_database(db1, 1, "same_name")
            .unwrap()
            .unwrap()
            .body_sql,
        "BEGIN SELECT 1; END"
    );
    assert_eq!(
        catalog
            .get_trigger_in_database(db2, 1, "same_name")
            .unwrap()
            .unwrap()
            .body_sql,
        "BEGIN SELECT 2; END"
    );
    assert_eq!(catalog.load_triggers_in_database(db1, 1).unwrap().len(), 1);
    assert_eq!(catalog.load_triggers_in_database(db2, 1).unwrap().len(), 1);
    assert!(
        catalog
            .delete_trigger_in_database(db1, 1, "same_name")
            .unwrap()
    );
    assert!(
        catalog
            .get_trigger_in_database(db1, 1, "same_name")
            .unwrap()
            .is_none()
    );
    assert!(
        catalog
            .get_trigger_in_database(db2, 1, "same_name")
            .unwrap()
            .is_some()
    );
}
