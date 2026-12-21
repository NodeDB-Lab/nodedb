use super::*;

fn point_get(system_time: SystemTimeScope) -> DocumentOp {
    DocumentOp::PointGet {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "docs",
        ),
        document_id: "a".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time,
        valid_at_ms: None,
        include_version: false,
    }
}

fn update_from_join(target_system_time: SystemTimeScope) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
        target_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "t",
        ),
        source: RowSource::whole_collection(nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "s",
        )),
        source_alias: "s".into(),
        target_join_col: "id".into(),
        source_join_col: "id".into(),
        updates: Vec::new(),
        target_filters: Vec::new(),
        returning: None,
        source_rows: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        target_system_time,
    })
}

/// A join write's target match is a cut site, as its paged source is,
/// so a transaction block pins both to its snapshot.
#[test]
fn a_join_target_match_is_a_cut_site() {
    let mut plan = update_from_join(SystemTimeScope::Current);
    assert_eq!(
        plan_scopes(&plan),
        vec![SystemTimeScope::Current, SystemTimeScope::Current]
    );
    let snapshot = SystemTimeScope::TxnSnapshot {
        ordinal: 42,
        cut_marker: 1,
    };
    for_each_cut_site(&mut plan, &mut |scope| *scope = snapshot);
    let PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
        target_system_time, ..
    }) = plan
    else {
        panic!("expected UpdateFromJoin");
    };
    assert_eq!(target_system_time, snapshot);
}

/// The shared and the mutable walk reach the same sites in one order.
#[test]
fn both_walks_reach_the_same_sites() {
    let mut plan = PhysicalPlan::Document(DocumentOp::ResolveWrite(Box::new(point_get(
        SystemTimeScope::AsOf(7),
    ))));
    assert_eq!(plan_scopes(&plan), vec![SystemTimeScope::AsOf(7)]);
    for_each_cut_site(&mut plan, &mut |scope| *scope = SystemTimeScope::Current);
    assert_eq!(plan_scopes(&plan), vec![SystemTimeScope::Current]);
}
