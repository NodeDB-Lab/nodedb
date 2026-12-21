use super::*;
use crate::event::scheduler::types::{MissedPolicy, ScheduleScope};
fn schedule(database_id: u64) -> ScheduleDef {
    ScheduleDef {
        database_id,
        tenant_id: 1,
        name: "same".into(),
        cron_expr: "* * * * *".into(),
        body_sql: "BEGIN RETURN; END".into(),
        scope: ScheduleScope::Normal,
        missed_policy: MissedPolicy::Skip,
        allow_overlap: true,
        enabled: true,
        target_collection: None,
        owner: "admin".into(),
        created_at: 0,
    }
}
#[test]
fn same_name_in_different_databases_coexists() {
    let registry = ScheduleRegistry::new();
    registry.register(schedule(1));
    registry.register(schedule(2));
    assert_eq!(registry.list_all().len(), 2);
    assert_eq!(
        registry
            .get(DatabaseId::new(1), 1, "same")
            .unwrap()
            .database_id,
        1
    );
    assert!(registry.unregister(DatabaseId::new(1), 1, "same"));
    assert!(registry.get(DatabaseId::new(2), 1, "same").is_some());
}
