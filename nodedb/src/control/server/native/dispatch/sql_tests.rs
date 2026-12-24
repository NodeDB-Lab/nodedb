use super::{bind_request_params, inline_params};
use crate::bridge::envelope::PhysicalPlan;
use nodedb_physical::physical_plan::{ColumnarOp, DocumentOp};
use nodedb_types::Value;

#[test]
fn native_params_use_canonical_literals_for_scalar_and_nested_values() {
    let values = [
        Value::String("x'; --".into()),
        Value::Array(vec![Value::Integer(1), Value::String("two".into())]),
    ];
    let sql = inline_params("SELECT $1, $2", &values).expect("binds");
    assert_eq!(sql, "SELECT 'x''; --', ARRAY[1, 'two']");
}

/// A UUID, an instant, bytes and a decimal inline as typed literals,
/// alone and inside an array.
#[test]
fn native_params_inline_typed_values_as_typed_literals() {
    let at = nodedb_types::NdbDateTime::from_micros(0);
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    let values = [
        Value::Uuid(uuid.into()),
        Value::DateTime(at),
        Value::Bytes(vec![1, 0xff]),
        Value::Decimal("12.50".parse().expect("decimal")),
        Value::Array(vec![Value::Uuid(uuid.into())]),
    ];
    let sql = inline_params("SELECT $1, $2, $3, $4, $5", &values).expect("binds");
    assert_eq!(
        sql,
        format!(
            "SELECT UUID '{uuid}', TIMESTAMPTZ '{}', BYTEA '\\x01ff', 12.50, \
             ARRAY[UUID '{uuid}']",
            at.to_iso8601()
        )
    );
}

/// A statement whose placeholders cannot bind is an error, never a
/// rewrite by another rule.
#[test]
fn unbindable_params_are_errors() {
    assert!(inline_params("SELECT 'open $1", &[Value::Integer(1)]).is_err());
    assert!(inline_params("SELECT $3", &[Value::Integer(1)]).is_err());
}

/// An empty or omitted parameter list still binds, so a placeholder with no
/// value is refused. A request with no list and no `$` keeps its SQL as sent.
#[test]
fn empty_or_omitted_param_list_refuses_unbound_placeholder() {
    let empty: &[Value] = &[];
    for params in [None, Some(empty)] {
        assert!(
            bind_request_params("SELECT $1", params).is_err(),
            "{params:?}"
        );
        assert!(
            bind_request_params("UPSERT INTO t (id) VALUES ($1)", params).is_err(),
            "{params:?}"
        );
        assert!(
            bind_request_params("SEARCH t USING FTS($1)", params).is_err(),
            "{params:?}"
        );
        assert_eq!(
            bind_request_params("SELECT 'price $1'", params).expect("binds"),
            Some("SELECT 'price $1'".to_string())
        );
    }
    assert_eq!(
        bind_request_params("SELECT 1", None).expect("no list"),
        None
    );
}

#[test]
fn columnar_scan_is_sharded_source() {
    let plan = PhysicalPlan::Columnar(ColumnarOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "metrics",
        ),
        projection: Vec::new(),
        limit: 10,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        sort_keys: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
        computed_columns: Vec::new(),
    });
    assert!(plan.is_sharded_source());
}

#[test]
fn document_scan_is_still_sharded_source() {
    let plan = PhysicalPlan::Document(DocumentOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "docs",
        ),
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
    });
    assert!(plan.is_sharded_source());
}
