use nodedb_query::expr::{BinaryOp, SqlExpr};
use nodedb_types::{DatabaseId, TenantId, Value};

use super::super::fixtures::{call, computed, finalize, limits, literal, registry};
use super::super::types::PrecommitReturning;
use crate::control::security::redaction::RedactionStore;
use crate::control::sequence::{SequenceAccess, SessionSequenceAccess};
use crate::control::server::response_shape::types::ShapedRow;
use crate::control::server::shared::returning::transcript::AccessorTranscript;
use crate::control::server::shared::returning::{ReturningColumns, ReturningSpec};

#[test]
fn late_evaluation_and_encoded_size_errors_remain_typed() {
    let registry = registry();
    let access = SessionSequenceAccess::new(&registry, None, DatabaseId::new(1), TenantId::new(7));
    let snapshot = RedactionStore::new().snapshot_rules(TenantId::new(7), "users", &[]);
    let spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            computed(
                "next",
                call("nextval", vec![literal(Value::String("s".into()))]),
            ),
            computed(
                "bad",
                SqlExpr::BinaryOp {
                    left: Box::new(literal(Value::Integer(1))),
                    op: BinaryOp::Div,
                    right: Box::new(literal(Value::Integer(0))),
                },
            ),
        ]),
        precommit: None,
    };
    let crs = nodedb_crs::CustomCrsSet::empty();
    let mut request = PrecommitReturning {
        spec: &spec,
        source_columns: &[],
        redaction: &snapshot,
        sequences: &access,
        projection: None,
        crs_set: crs,
        limits: limits(),
    };
    let transcript = AccessorTranscript::default();
    assert!(matches!(
        finalize(&request, vec![ShapedRow::new()], &transcript),
        Err(crate::Error::DivisionByZero)
    ));
    assert_eq!(transcript.entries().len(), 1);
    assert!(matches!(
        finalize(&request, vec![ShapedRow::new()], &transcript),
        Err(crate::Error::DivisionByZero)
    ));
    assert_eq!(access.nextval("s").expect("next"), 2);
    let spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![computed(
            "value",
            literal(Value::String("large".into())),
        )]),
        precommit: None,
    };
    request.spec = &spec;
    request.limits.payload_bytes = 1;
    assert!(matches!(
        finalize(
            &request,
            vec![ShapedRow::new()],
            &AccessorTranscript::default()
        ),
        Err(crate::Error::ExecutionLimitExceeded { .. })
    ));
}
