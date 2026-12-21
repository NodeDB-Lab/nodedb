use nodedb_physical::physical_plan::UpdateValue;
use nodedb_physical::physical_task::PostSetOp;
use nodedb_query::expr::{BinaryOp, CastType, SqlExpr};
use nodedb_types::{
    DatabaseId, QualifiedCollection, ReturningColumns, ReturningItem, ReturningSpec, RlsWriteCheck,
    Surrogate, Value,
};

use super::super::payload_bound::{
    column_cell_bytes, envelope_bytes, literal_cell_bytes, string_bytes,
};
use super::*;
use crate::types::{TenantId, VShardId};

/// [`returning_can_fail`] on a schemaless collection, nothing announced.
fn can_fail(plan: &PhysicalPlan, network: &NetworkTuning) -> bool {
    returning_can_fail(plan, network, RowFields::Unbounded, None)
}

fn collection() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "items")
}

fn spec(items: Vec<ReturningItem>) -> Option<ReturningSpec> {
    let list = ReturningColumns::Named(items);
    Some(ReturningSpec {
        columns: list.clone(),
        precommit: Some(list),
    })
}

fn column(name: &str) -> ReturningItem {
    ReturningItem::Column {
        name: name.into(),
        alias: None,
    }
}

fn computed(name: &str, expression: SqlExpr) -> ReturningItem {
    ReturningItem::Computed {
        expression: zerompk::to_msgpack_vec(&expression).expect("encode expression"),
        name: name.into(),
    }
}

fn point_insert(returning: Option<ReturningSpec>) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: collection(),
        document_id: "a".into(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(1),
        returning,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

fn batch_insert(returning: Option<ReturningSpec>) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: collection(),
        documents: vec![("a".into(), Vec::new()), ("b".into(), Vec::new())],
        if_absent: false,
        surrogates: vec![Surrogate::new(1), Surrogate::new(2)],
        returning,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        valid_times: vec![Default::default(); 2],
    })
}

fn updates() -> Vec<(String, UpdateValue)> {
    vec![(
        "n".into(),
        UpdateValue::Literal(zerompk::to_msgpack_vec(&Value::Integer(1)).expect("encode")),
    )]
}

fn point_update(returning: Option<ReturningSpec>) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointUpdate {
        collection: collection(),
        document_id: "a".into(),
        surrogate: Some(Surrogate::new(1)),
        pk_bytes: b"a".to_vec(),
        updates: updates(),
        returning,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        valid_time: Default::default(),
    })
}

fn bulk_update(returning: Option<ReturningSpec>) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::BulkUpdate {
        collection: collection(),
        filters: Vec::new(),
        updates: updates(),
        returning,
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        system_time: Default::default(),
        valid_time: Default::default(),
    })
}

/// A node with no byte, column or cell limit.
fn unbounded() -> NetworkTuning {
    NetworkTuning {
        max_query_result_bytes: u64::MAX,
        max_returning_columns: u64::MAX,
        max_returning_cells: u64::MAX,
        ..NetworkTuning::default()
    }
}

fn sequence_call(name: &str) -> SqlExpr {
    SqlExpr::Function {
        name: name.into(),
        args: vec![SqlExpr::Literal(Value::String("s".into()))],
    }
}

#[test]
fn a_column_list_on_a_point_insert_cannot_fail() {
    let plan = point_insert(spec(vec![column("id"), column("n")]));
    assert!(!can_fail(&plan, &unbounded()));
}

#[test]
fn columns_literals_and_a_star_on_point_writes_cannot_fail() {
    let items = vec![
        column("id"),
        ReturningItem::Star,
        computed("one", SqlExpr::Literal(Value::Integer(1))),
    ];
    assert!(!can_fail(&point_insert(spec(items.clone())), &unbounded()));
    assert!(!can_fail(&point_update(spec(items)), &unbounded()));
}

/// The payload bound of `id` and the literal `1`, named `one`, in one
/// row.
fn id_and_one_bound() -> usize {
    envelope_bytes(2)
        + string_bytes("id".len())
        + string_bytes("one".len())
        + column_cell_bytes()
        + literal_cell_bytes(&Value::Integer(1)).expect("literal")
}

#[test]
fn a_fixed_list_fits_at_exactly_its_bound() {
    let plan = point_insert(spec(vec![
        column("id"),
        computed("one", SqlExpr::Literal(Value::Integer(1))),
    ]));
    let at = |bytes: usize| NetworkTuning {
        max_query_result_bytes: bytes as u64,
        ..unbounded()
    };
    let bound = id_and_one_bound();
    assert!(!can_fail(&plan, &at(bound)));
    assert!(can_fail(&plan, &at(bound - 1)));
}

#[test]
fn returning_id_on_a_point_write_cannot_fail_by_default() {
    let network = NetworkTuning::default();
    for plan in [
        point_insert(spec(vec![column("id")])),
        point_update(spec(vec![column("id")])),
    ] {
        assert!(!can_fail(&plan, &network));
    }
}

#[test]
fn a_star_on_a_strict_collection_with_few_columns_cannot_fail_by_default() {
    let plan = point_insert(spec(vec![ReturningItem::Star]));
    let fields = RowFields::declared(["id", "name", "email", "balance"]);
    let network = NetworkTuning::default();
    assert!(!returning_can_fail(&plan, &network, fields, None));
    let star_only = point_insert(Some(ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: Some(ReturningColumns::Star),
    }));
    assert!(!returning_can_fail(&star_only, &network, fields, None));
}

#[test]
fn a_star_past_the_byte_or_column_limit_can_fail() {
    let plan = point_insert(spec(vec![ReturningItem::Star]));
    let network = NetworkTuning::default();
    let wide = |count: usize| RowFields::Declared {
        count,
        name_bytes: count,
    };
    // Each column cell can render a whole stored row, so a default
    // byte limit holds far fewer columns than the column limit.
    let cells_per_payload = network.max_query_result_bytes as usize / column_cell_bytes();
    assert!(returning_can_fail(
        &plan,
        &network,
        wide(cells_per_payload + 1),
        None
    ));
    let no_bytes = NetworkTuning {
        max_query_result_bytes: u64::MAX,
        ..NetworkTuning::default()
    };
    let columns = network.max_returning_columns as usize;
    assert!(!returning_can_fail(&plan, &no_bytes, wide(columns), None));
    assert!(returning_can_fail(
        &plan,
        &no_bytes,
        wide(columns + 1),
        None
    ));
}

#[test]
fn a_star_on_a_schemaless_collection_can_fail() {
    let plan = point_insert(spec(vec![ReturningItem::Star]));
    assert!(can_fail(&plan, &NetworkTuning::default()));
    let capped_bytes = NetworkTuning {
        max_query_result_bytes: 1 << 40,
        ..unbounded()
    };
    assert!(can_fail(&plan, &capped_bytes));
}

#[test]
fn announced_names_count_toward_the_bound() {
    let plan = point_insert(spec(vec![
        column("id"),
        computed("one", SqlExpr::Literal(Value::Integer(1))),
    ]));
    let named = |name: &str| AnnouncedColumn {
        name: name.into(),
        ty: "text".into(),
    };
    let network = NetworkTuning {
        max_query_result_bytes: id_and_one_bound() as u64,
        ..unbounded()
    };
    let same = [named("id"), named("one")];
    assert!(!returning_can_fail(
        &plan,
        &network,
        RowFields::Unbounded,
        Some(&same)
    ));
    let longer = [named("id"), named("one_longer")];
    assert!(returning_can_fail(
        &plan,
        &network,
        RowFields::Unbounded,
        Some(&longer)
    ));
    let fewer = [named("id")];
    assert!(returning_can_fail(
        &plan,
        &network,
        RowFields::Unbounded,
        Some(&fewer)
    ));
}

#[test]
fn a_statement_can_fail_when_any_task_can() {
    let task = |plan| PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let network = NetworkTuning::default();
    let point = task(point_insert(spec(vec![column("id")])));
    let batch = task(batch_insert(spec(vec![column("id")])));
    let unbounded_fields = |_: &PhysicalPlan| RowFields::Unbounded;
    assert!(!tasks_returning_can_fail(
        std::slice::from_ref(&point),
        &network,
        None,
        unbounded_fields
    ));
    assert!(tasks_returning_can_fail(
        &[point, batch],
        &network,
        None,
        unbounded_fields
    ));
}

#[test]
fn a_list_past_the_column_or_cell_limit_can_fail() {
    let plan = point_insert(spec(vec![column("a"), column("b")]));
    for network in [
        NetworkTuning {
            max_returning_columns: 1,
            ..unbounded()
        },
        NetworkTuning {
            max_returning_cells: 1,
            ..unbounded()
        },
        NetworkTuning {
            max_returning_rows: 0,
            ..unbounded()
        },
    ] {
        assert!(can_fail(&plan, &network));
    }
    let star = point_insert(spec(vec![ReturningItem::Star]));
    let capped = NetworkTuning {
        max_returning_columns: 1_024,
        ..unbounded()
    };
    assert!(can_fail(&star, &capped), "a star has no width cap");
}

#[test]
fn a_division_can_fail() {
    let divide = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Integer(1))),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Column("x".into())),
    };
    let plan = point_insert(spec(vec![column("id"), computed("q", divide)]));
    assert!(can_fail(&plan, &unbounded()));
}

#[test]
fn a_sequence_accessor_can_fail() {
    for name in ["nextval", "currval", "setval"] {
        let plan = point_insert(spec(vec![computed("n", sequence_call(name))]));
        assert!(can_fail(&plan, &unbounded()), "{name}");
    }
}

#[test]
fn a_cast_can_fail() {
    let cast = SqlExpr::Cast {
        expr: Box::new(SqlExpr::Column("n".into())),
        to_type: CastType::Int,
    };
    let plan = point_insert(spec(vec![computed("n", cast)]));
    assert!(can_fail(&plan, &unbounded()));
}

#[test]
fn an_update_by_predicate_can_fail() {
    let plan = bulk_update(spec(vec![column("id")]));
    assert!(can_fail(&plan, &unbounded()));
}

#[test]
fn a_multi_row_insert_can_fail() {
    let plan = batch_insert(spec(vec![column("id")]));
    assert!(can_fail(&plan, &unbounded()));
}

fn insert_select(returning: Option<ReturningSpec>) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::InsertSelect {
        target_collection: collection(),
        source: nodedb_physical::physical_plan::RowSource::whole_collection(
            QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
        ),
        returning,
        rls_filters: Vec::new(),
    })
}

/// A copy's row count has no bound, so any response limit can fail it.
/// With no limit at all, only an item that can fail does.
#[test]
fn a_copy_cannot_fail_only_with_no_limit() {
    let columns = insert_select(spec(vec![column("id")]));
    assert!(can_fail(&columns, &NetworkTuning::default()));
    let no_limit = NetworkTuning {
        max_returning_rows: u64::MAX,
        ..unbounded()
    };
    assert!(!can_fail(&columns, &no_limit));
    let divide = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Integer(1))),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Column("n".into())),
    };
    assert!(can_fail(
        &insert_select(spec(vec![computed("q", divide)])),
        &no_limit
    ));
}

#[test]
fn an_undecodable_item_can_fail() {
    let item = ReturningItem::Computed {
        expression: vec![0xc1],
        name: "bad".into(),
    };
    assert!(can_fail(&point_insert(spec(vec![item])), &unbounded()));
}

#[test]
fn a_write_with_no_contract_has_nothing_to_fail() {
    assert!(!can_fail(&bulk_update(None), &NetworkTuning::default()));
    let stored_only = Some(ReturningSpec {
        columns: ReturningColumns::Named(vec![column("id")]),
        precommit: None,
    });
    assert!(!can_fail(
        &batch_insert(stored_only),
        &NetworkTuning::default()
    ));
}

fn vector_update(targets: VectorWriteTargets, returning: Option<ReturningSpec>) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::DirectUpdate {
        collection: collection(),
        field: "emb".into(),
        targets,
        new_vector: None,
        payload_patch: Vec::new(),
        quantization: Default::default(),
        storage_dtype: Default::default(),
        payload_indexes: Vec::new(),
        returning,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    })
}

fn vector_delete(targets: VectorWriteTargets, returning: Option<ReturningSpec>) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::DirectDelete {
        collection: collection(),
        field: "emb".into(),
        targets,
        returning,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    })
}

#[test]
fn vector_point_write_with_column_returning_cannot_fail() {
    let cols = spec(vec![column("id"), column("n")]);
    for targets in [
        VectorWriteTargets::Surrogates(Vec::new()),
        VectorWriteTargets::Surrogates(vec![Surrogate::new(7)]),
    ] {
        assert!(!can_fail(
            &vector_update(targets.clone(), cols.clone()),
            &unbounded()
        ));
        assert!(!can_fail(
            &vector_delete(targets, cols.clone()),
            &unbounded()
        ));
    }
}

#[test]
fn vector_predicate_multi_point_or_computed_returning_can_fail() {
    let cols = spec(vec![column("id")]);
    assert!(can_fail(
        &vector_update(VectorWriteTargets::Predicate(Vec::new()), cols.clone()),
        &unbounded()
    ));
    assert!(can_fail(
        &vector_delete(
            VectorWriteTargets::Surrogates(vec![Surrogate::new(1), Surrogate::new(2)]),
            cols,
        ),
        &unbounded()
    ));
    let divide = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Integer(1))),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Column("n".into())),
    };
    assert!(can_fail(
        &vector_update(
            VectorWriteTargets::Surrogates(Vec::new()),
            spec(vec![computed("q", divide)]),
        ),
        &unbounded()
    ));
}
