use super::*;
use nodedb_types::QualifiedCollection;

const ROW: Surrogate = Surrogate(77);

fn literal(value: serde_json::Value) -> UpdateValue {
    UpdateValue::Literal(nodedb_types::json_to_msgpack(&value).expect("encode literal"))
}

fn assignments() -> Vec<(String, UpdateValue)> {
    vec![(
        "account_id".to_string(),
        literal(serde_json::json!("acc-2")),
    )]
}

fn point_delete() -> DocumentOp {
    DocumentOp::PointDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_string(),
        surrogate: Some(ROW),
        pk_bytes: b"e1".to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
    }
}

fn point_update() -> DocumentOp {
    DocumentOp::PointUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_string(),
        surrogate: Some(ROW),
        pk_bytes: b"e1".to_vec(),
        updates: assignments(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        valid_time: Default::default(),
    }
}

fn point_put() -> DocumentOp {
    DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_string(),
        value: Vec::new(),
        surrogate: ROW,
        pk_bytes: b"e1".to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    }
}

fn upsert() -> DocumentOp {
    DocumentOp::Upsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_string(),
        value: Vec::new(),
        on_conflict_updates: assignments(),
        surrogate: ROW,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        valid_time: None,
        on_conflict_valid_time: Default::default(),
    }
}

fn point_insert() -> DocumentOp {
    DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_string(),
        value: Vec::new(),
        if_absent: false,
        surrogate: ROW,
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    }
}

/// Every point-shaped write that can land on an EXISTING row names that row
/// for the resolution — including the two that carry a body, whose body
/// names only the target the row moves ONTO.
#[test]
fn every_point_shape_names_the_stored_row_it_rewrites() {
    for op in [point_delete(), point_update(), point_put(), upsert()] {
        let scope = stored_row_scope(&op, None)
            .unwrap_or_else(|| panic!("a point write must name its stored row: {op:?}"));
        assert_eq!(scope.collection, "entries");
        assert_eq!(scope.document_id, "e1");
        assert_eq!(
            scope.surrogate, ROW,
            "the row is addressed by its surrogate, never by the primary-key string"
        );
    }
}

/// An insert's row is new by construction, so there is no stored image to
/// read and no round trip to spend learning that.
#[test]
fn an_insert_names_no_stored_row() {
    assert!(stored_row_scope(&point_insert(), None).is_none());
}

/// The assignments travel on the scope, so a write that rewrites the join
/// column resolves the target it moves the row ONTO as well as the one it
/// moves it off. An upsert's conflict-branch assignments count for exactly
/// the same reason.
#[test]
fn assignments_that_rewrite_the_join_column_travel_on_the_scope() {
    for op in [point_update(), upsert()] {
        let scope = stored_row_scope(&op, None).expect("a point write names its stored row");
        assert_eq!(
            scope.updates.len(),
            1,
            "the statement's assignments must reach the resolution: {op:?}"
        );
        assert_eq!(scope.updates[0].0, "account_id");
    }
}

/// A delete and a whole-row put assign nothing: the stored row's own join
/// value is the whole of what each owes.
#[test]
fn the_shapes_without_assignments_carry_none() {
    for op in [point_delete(), point_put()] {
        let scope = stored_row_scope(&op, None).expect("a point write names its stored row");
        assert!(scope.updates.is_empty(), "{op:?}");
    }
}

fn body(account: &str, amount: i64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({
        "account_id": account,
        "amount": amount,
    }))
    .expect("encode body")
}

fn upsert_with(value: Vec<u8>, on_conflict_updates: Vec<(String, UpdateValue)>) -> DocumentOp {
    DocumentOp::Upsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_string(),
        value,
        on_conflict_updates,
        surrogate: ROW,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        valid_time: None,
        on_conflict_valid_time: Default::default(),
    }
}

fn excluded(column: &str) -> UpdateValue {
    UpdateValue::Expr(nodedb_query::expr::SqlExpr::ExcludedColumn(
        column.to_string(),
    ))
}

fn amount_of(image: Option<&nodedb_types::Value>) -> Option<i64> {
    image
        .and_then(|row| row.get("amount"))
        .and_then(|v| match v {
            nodedb_types::Value::Integer(i) => Some(*i),
            _ => None,
        })
}

fn json_row(value: serde_json::Value) -> nodedb_types::Value {
    nodedb_types::Value::from(value)
}

/// The conflict branch's post-image takes its value from the SUBMITTED
/// body. `SET amount = EXCLUDED.amount` is the ordinary way to write the
/// statement, and evaluating it without that body resolves `EXCLUDED.amount`
/// to NULL — the fold then reads the post-image's value as zero and debits
/// the target the row's whole old contribution instead of crediting the
/// difference.
#[test]
fn an_upsert_conflict_branch_folds_the_submitted_body() {
    let op = upsert_with(
        body("acc-1", 60),
        vec![("amount".to_string(), excluded("amount"))],
    );
    let scope = stored_row_scope(&op, None).expect("an upsert names its stored row");
    let stored = json_row(serde_json::json!({"account_id": "acc-1", "amount": 25}));
    let images = images_of(
        &scope,
        Some(&stored),
        &SourceCoercer::none(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("images");

    assert_eq!(images.len(), 1);
    assert_eq!(images[0].0.as_ref(), Some(&stored));
    assert_eq!(amount_of(images[0].1.as_ref()), Some(60));
}

/// An upsert with NO conflict assignments merges the submitted body over
/// the stored row, so a body that raises the value settles the difference
/// rather than nothing at all.
#[test]
fn an_upsert_without_conflict_assignments_merges_the_body() {
    let op = upsert_with(body("acc-1", 60), Vec::new());
    let scope = stored_row_scope(&op, None).expect("an upsert names its stored row");
    let stored = json_row(serde_json::json!({"account_id": "acc-1", "amount": 25, "memo": "kept"}));
    let images = images_of(
        &scope,
        Some(&stored),
        &SourceCoercer::none(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("images");

    assert_eq!(amount_of(images[0].1.as_ref()), Some(60));
    assert_eq!(
        images[0]
            .1
            .as_ref()
            .and_then(|row| row.get("memo"))
            .and_then(nodedb_types::Value::as_str),
        Some("kept"),
        "a column the body omits survives the merge"
    );
}

/// A conflict assignment that rewrites the join column from `EXCLUDED`
/// moves the row between two targets, and the post-image names the one it
/// moves ONTO.
#[test]
fn an_upsert_conflict_branch_can_move_the_join_key() {
    let op = upsert_with(
        body("acc-2", 60),
        vec![
            ("account_id".to_string(), excluded("account_id")),
            ("amount".to_string(), excluded("amount")),
        ],
    );
    let scope = stored_row_scope(&op, None).expect("an upsert names its stored row");
    let stored = json_row(serde_json::json!({"account_id": "acc-1", "amount": 25}));
    let images = images_of(
        &scope,
        Some(&stored),
        &SourceCoercer::none(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("images");

    assert_eq!(
        images[0]
            .1
            .as_ref()
            .and_then(|row| row.get("account_id"))
            .and_then(nodedb_types::Value::as_str),
        Some("acc-2")
    );
    assert_eq!(amount_of(images[0].1.as_ref()), Some(60));
}

/// With no stored row the upsert INSERTS, so its post-image is the
/// submitted body and it owes the target the row's whole value.
#[test]
fn an_upsert_onto_no_row_folds_the_body_as_an_insert() {
    let op = upsert_with(
        body("acc-1", 60),
        vec![("amount".to_string(), excluded("amount"))],
    );
    let scope = stored_row_scope(&op, None).expect("an upsert names its stored row");
    let images = images_of(
        &scope,
        None,
        &SourceCoercer::none(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("images");

    assert_eq!(images.len(), 1);
    assert!(images[0].0.is_none(), "an insert has no pre-image");
    assert_eq!(amount_of(images[0].1.as_ref()), Some(60));
}

/// A whole-row PUT does not share the conflict branch's gap: it carries no
/// assignments at all, so its post-image is the submitted body and there is
/// no `EXCLUDED` reference to resolve.
#[test]
fn a_put_onto_an_existing_row_folds_the_body_wholesale() {
    let op = DocumentOp::PointPut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_string(),
        value: body("acc-1", 60),
        surrogate: ROW,
        pk_bytes: b"e1".to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    };

    let scope = stored_row_scope(&op, None).expect("a put names its stored row");
    let stored = json_row(serde_json::json!({"account_id": "acc-1", "amount": 25}));
    let images = images_of(
        &scope,
        Some(&stored),
        &SourceCoercer::none(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("images");

    assert_eq!(images[0].0.as_ref(), Some(&stored));
    assert_eq!(amount_of(images[0].1.as_ref()), Some(60));
}

#[test]
fn decimal_assignment_expression_preserves_precision_on_stored_row() {
    use rust_decimal::Decimal;
    use std::collections::HashMap;
    use std::str::FromStr;

    let old_amount = Decimal::from_str("123456789012345678.95").expect("decimal");
    let step = Decimal::from_str("0.05").expect("decimal");
    let expected = Decimal::from_str("123456789012345679.00").expect("decimal");

    let mut fields = HashMap::new();
    fields.insert(
        "account_id".to_string(),
        nodedb_types::Value::String("acc-1".to_string()),
    );
    fields.insert(
        "amount".to_string(),
        nodedb_types::Value::Decimal(old_amount),
    );
    let stored = nodedb_types::Value::Object(fields);

    let add_expr = UpdateValue::Expr(nodedb_query::expr::SqlExpr::BinaryOp {
        left: Box::new(nodedb_query::expr::SqlExpr::Column("amount".to_string())),
        op: nodedb_query::expr::BinaryOp::Add,
        right: Box::new(nodedb_query::expr::SqlExpr::Literal(
            nodedb_types::Value::Decimal(step),
        )),
    });
    let op = DocumentOp::PointUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_string(),
        surrogate: Some(ROW),
        pk_bytes: b"e1".to_vec(),
        updates: vec![("amount".to_string(), add_expr)],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        valid_time: Default::default(),
    };
    let scope = stored_row_scope(&op, None).expect("scope");
    let images = images_of(
        &scope,
        Some(&stored),
        &SourceCoercer::none(),
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("images");
    assert_eq!(
        images[0].1.as_ref().and_then(|r| r.get("amount")),
        Some(&nodedb_types::Value::Decimal(expected))
    );
}

#[test]
fn point_update_and_upsert_coerce_post_image_to_declared_decimal_scale() {
    use nodedb_physical::physical_plan::DeclaredColumn;
    use rust_decimal::Decimal;
    use std::collections::HashMap;
    use std::str::FromStr;

    let coercer = SourceCoercer::declared(
        vec![DeclaredColumn::from_declared("amount", "DECIMAL(12,2)").expect("declared decimal")],
        Vec::new(),
    )
    .expect("coercer");
    let old_amount = Decimal::from_str("11.05").expect("decimal");
    let factor = Decimal::from_str("1.10").expect("decimal");
    let rounded = Decimal::from_str("12.16").expect("12.16");

    let mut fields = HashMap::new();
    fields.insert(
        "account_id".to_string(),
        nodedb_types::Value::String("acc-1".to_string()),
    );
    fields.insert(
        "amount".to_string(),
        nodedb_types::Value::Decimal(old_amount),
    );
    let stored = nodedb_types::Value::Object(fields);

    let mul_expr = UpdateValue::Expr(nodedb_query::expr::SqlExpr::BinaryOp {
        left: Box::new(nodedb_query::expr::SqlExpr::Column("amount".to_string())),
        op: nodedb_query::expr::BinaryOp::Mul,
        right: Box::new(nodedb_query::expr::SqlExpr::Literal(
            nodedb_types::Value::Decimal(factor),
        )),
    });
    let update_op = DocumentOp::PointUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_string(),
        surrogate: Some(ROW),
        pk_bytes: b"e1".to_vec(),
        updates: vec![("amount".to_string(), mul_expr.clone())],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        valid_time: Default::default(),
    };
    let scope = stored_row_scope(&update_op, None).expect("scope");
    let images = images_of(
        &scope,
        Some(&stored),
        &coercer,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("point update images");
    assert_eq!(
        images[0].1.as_ref().and_then(|r| r.get("amount")),
        Some(&nodedb_types::Value::Decimal(rounded))
    );

    let upsert_op = upsert_with(body("acc-1", 11), vec![("amount".to_string(), mul_expr)]);
    let upsert_scope = stored_row_scope(&upsert_op, None).expect("upsert scope");
    let upsert_images = images_of(
        &upsert_scope,
        Some(&stored),
        &coercer,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("upsert conflict images");
    assert_eq!(
        upsert_images[0].1.as_ref().and_then(|r| r.get("amount")),
        Some(&nodedb_types::Value::Decimal(rounded))
    );
}

#[test]
fn point_update_and_upsert_recompute_generated_columns_on_post_image() {
    use nodedb_physical::physical_plan::{DeclaredColumn, GeneratedColumnSpec};
    use nodedb_query::expr::{BinaryOp, SqlExpr};
    use rust_decimal::Decimal;
    use std::collections::HashMap;
    use std::str::FromStr;

    let total_spec = GeneratedColumnSpec {
        name: "total".to_string(),
        expr: SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("qty".to_string())),
            op: BinaryOp::Mul,
            right: Box::new(SqlExpr::Column("price".to_string())),
        },
        depends_on: vec!["qty".to_string(), "price".to_string()],
    };
    let coercer = SourceCoercer::declared(
        vec![DeclaredColumn::from_declared("total", "DECIMAL(12,2)").expect("declared total")],
        vec![total_spec],
    )
    .expect("coercer");

    let stored = nodedb_types::Value::Object(HashMap::from([
        (
            "account_id".to_string(),
            nodedb_types::Value::String("acc-1".to_string()),
        ),
        ("qty".to_string(), nodedb_types::Value::Integer(2)),
        (
            "price".to_string(),
            nodedb_types::Value::Decimal(Decimal::from_str("5.00").expect("5.00")),
        ),
        (
            "total".to_string(),
            nodedb_types::Value::Decimal(Decimal::from_str("10.00").expect("10.00")),
        ),
    ]));

    let update_op = DocumentOp::PointUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".to_string(),
        surrogate: Some(ROW),
        pk_bytes: b"e1".to_vec(),
        updates: vec![("qty".to_string(), literal(serde_json::json!(3)))],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        valid_time: Default::default(),
    };
    let scope = stored_row_scope(&update_op, None).expect("scope");
    let images = images_of(
        &scope,
        Some(&stored),
        &coercer,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("point update generated");
    assert_eq!(
        images[0].1.as_ref().and_then(|r| r.get("total")),
        Some(&nodedb_types::Value::Decimal(
            Decimal::from_str("15.00").expect("15.00")
        ))
    );

    let upsert_body = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(HashMap::from([
        (
            "account_id".to_string(),
            nodedb_types::Value::String("acc-1".to_string()),
        ),
        ("qty".to_string(), nodedb_types::Value::Integer(4)),
        (
            "price".to_string(),
            nodedb_types::Value::Decimal(Decimal::from_str("5.00").expect("5.00")),
        ),
    ])))
    .expect("encode upsert body");
    let upsert_op = upsert_with(upsert_body, vec![("qty".to_string(), excluded("qty"))]);
    let upsert_scope = stored_row_scope(&upsert_op, None).expect("upsert scope");
    let upsert_images = images_of(
        &upsert_scope,
        Some(&stored),
        &coercer,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("upsert generated");
    assert_eq!(
        upsert_images[0].1.as_ref().and_then(|r| r.get("total")),
        Some(&nodedb_types::Value::Decimal(
            Decimal::from_str("20.00").expect("20.00")
        ))
    );
}
