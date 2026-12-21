use nodedb_sql::temporal::TemporalScope;
use nodedb_sql::types::{EngineType, SqlValue};
use nodedb_types::SystemTimeScope;

use super::*;

/// A loop's inner scan reads the statement's system time.
#[test]
fn a_loop_inner_scan_gives_its_system_time() {
    let scope = SystemTimeScope::AsOf(5);
    let inner = SqlPlan::Scan {
        collection: "inner".to_string(),
        alias: None,
        engine: EngineType::DocumentSchemaless,
        filters: Vec::new(),
        projection: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: TemporalScope {
            system_time: scope,
            ..TemporalScope::default()
        },
    };
    assert_eq!(inner_system_time_from_plan(&inner).ok(), Some(scope));
}

/// A plan with no temporal scope cannot read the cut, so it is refused
/// and never reads the current state.
#[test]
fn a_plan_with_no_system_time_is_refused() {
    let inner = SqlPlan::ConstantResult {
        columns: vec!["x".to_string()],
        values: vec![SqlValue::Int(1)],
        cast_types: vec![None],
        volatile: false,
    };
    assert!(matches!(
        inner_system_time_from_plan(&inner),
        Err(crate::Error::PlanError { .. })
    ));
}
