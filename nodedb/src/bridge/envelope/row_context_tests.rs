use super::*;
use nodedb_physical::physical_plan::{ExchangeMode, ExchangeOp};
use nodedb_types::{DatabaseId, QualifiedCollection};

fn scan() -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Scan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        limit: 10,
        offset: 0,
        sort_keys: Vec::new(),
        distinct: false,
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
    })
}

#[test]
fn a_scan_and_its_gather_carry_envelopes() {
    assert_eq!(describe_row_context(&scan()), RowContext::ScanEnvelope);
    let gather = PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(scan()),
        mode: ExchangeMode::Gather {
            as_aggregate: false,
        },
    }));
    assert_eq!(describe_row_context(&gather), RowContext::ScanEnvelope);
}

#[test]
fn a_set_op_carries_flat_rows() {
    let plan = PhysicalPlan::Query(QueryOp::SetOp {
        inputs: vec![scan(), scan()],
        op: nodedb_physical::physical_plan::SetOpKind::UnionDistinct,
        columns: vec![Vec::new(), Vec::new()],
        computed: vec![Vec::new(), Vec::new()],
    });
    assert_eq!(describe_row_context(&plan), RowContext::Flat);
}
