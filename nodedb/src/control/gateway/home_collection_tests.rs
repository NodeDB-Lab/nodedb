use super::*;
use nodedb_physical::physical_plan::KvOp;
use nodedb_types::{DatabaseId, QualifiedCollection};

#[test]
fn a_constraint_install_homes_to_its_collection() {
    let set = PhysicalPlan::Crdt(CrdtOp::SetConstraints {
        collection: QualifiedCollection::new(DatabaseId::new(7), "users"),
        constraint_version: 2,
        constraints: Vec::new(),
    });
    assert_eq!(home_collection(&set).as_deref(), Some("7/users"));
    let drop = PhysicalPlan::Crdt(CrdtOp::DropConstraints {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
        constraint_version: 3,
    });
    assert_eq!(home_collection(&drop).as_deref(), Some("users"));
}

#[test]
fn a_refresh_wait_homes_to_its_root_source() {
    let wait = PhysicalPlan::Meta(MetaOp::AwaitContinuousAggregateRefresh {
        collection: QualifiedCollection::new(DatabaseId::new(7), "metrics"),
        name: "metrics_1m".into(),
        refresh_id: 9,
    });
    assert_eq!(home_collection(&wait).as_deref(), Some("7/metrics"));
}

#[test]
fn a_data_plan_homes_to_its_first_collection() {
    let get = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sessions"),
        key: b"k".to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert_eq!(home_collection(&get).as_deref(), Some("sessions"));
}
