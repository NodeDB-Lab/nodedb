use super::*;
use crate::event::scheduler::types::*;

fn make_catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}
fn schedule(database_id: u64, name: &str) -> ScheduleDef {
    ScheduleDef {
        database_id,
        tenant_id: 1,
        name: name.into(),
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
fn v2_schedules_are_scoped_by_database() {
    let cat = make_catalog();
    cat.put_schedule(&schedule(1, "cleanup")).unwrap();
    cat.put_schedule(&schedule(2, "cleanup")).unwrap();
    assert_eq!(cat.load_all_schedules().unwrap().len(), 2);
    assert_eq!(
        cat.get_schedule_in_database(DatabaseId::new(1), 1, "cleanup")
            .unwrap()
            .unwrap()
            .database_id,
        1
    );
    assert!(
        cat.delete_schedule_in_database(DatabaseId::new(1), 1, "cleanup")
            .unwrap()
    );
    assert!(
        cat.get_schedule_in_database(DatabaseId::new(2), 1, "cleanup")
            .unwrap()
            .is_some()
    );
}

#[test]
fn default_database_schedule_round_trips_and_deletes() {
    let cat = make_catalog();
    cat.put_schedule(&schedule(0, "cleanup")).unwrap();
    assert_eq!(
        cat.get_schedule(1, "cleanup").unwrap().unwrap().database_id,
        0
    );
    assert_eq!(cat.load_all_schedules().unwrap().len(), 1);
    assert!(cat.delete_schedule(1, "cleanup").unwrap());
    assert!(cat.get_schedule(1, "cleanup").unwrap().is_none());
}
