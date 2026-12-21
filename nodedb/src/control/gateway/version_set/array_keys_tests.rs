use super::*;
use nodedb_physical::physical_plan::{ExchangeMode, ExchangeOp, QueryOp};

fn aid(name: &str) -> ArrayId {
    ArrayId::in_database(TenantId::new(1), DatabaseId::new(1), name)
}

fn flush(name: &str) -> PhysicalPlan {
    PhysicalPlan::Array(ArrayOp::Flush {
        array_id: aid(name),
        wal_lsn: 0,
    })
}

#[test]
fn a_nested_array_op_is_found() {
    let plan = PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(flush("scene")),
        mode: ExchangeMode::Broadcast,
    }));
    assert_eq!(array_names(&plan), vec!["scene".to_string()]);
}

#[test]
fn a_plan_without_arrays_names_none() {
    let plan = PhysicalPlan::Query(QueryOp::ProviderScan {
        provider: None,
        rows: Vec::new(),
        sources: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        system_time: nodedb_types::SystemTimeScope::Current,
        spill_path: None,
    });
    assert!(array_names(&plan).is_empty());
}
