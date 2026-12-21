use super::*;

fn provider(name: &str) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::ProviderScan {
        provider: Some(name.into()),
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
    })
}

#[test]
fn nested_providers_are_found() {
    let plan = PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(provider("cpu_1m")),
        mode: nodedb_physical::physical_plan::ExchangeMode::Broadcast,
    }));
    assert_eq!(provider_names(&plan), vec!["cpu_1m".to_string()]);
    assert!(
        provider_names(&PhysicalPlan::Query(QueryOp::ProviderScan {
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
        }))
        .is_empty()
    );
}
