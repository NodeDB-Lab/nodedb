use super::*;
use crate::bridge::scan_filter::FilterOp;
use nodedb_types::{Surrogate, Value};

#[test]
fn native_predicate_reads_exact_fields_and_stored_identity() {
    let key = StorageKey::for_surrogate(Surrogate::new(7));
    let amount = Value::Decimal("9007199254740993.0001".parse().expect("decimal"));
    let doc = Value::Object(
        [
            ("amount".into(), amount.clone()),
            (nodedb_types::ROWID_COLUMN.into(), Value::Integer(42)),
        ]
        .into_iter()
        .collect(),
    );
    let bytes = zerompk::to_msgpack_vec(&doc).expect("native body");
    let filters = [
        ScanFilter {
            field: "amount".into(),
            op: FilterOp::Eq,
            value: amount,
            clauses: vec![],
            expr: None,
        },
        ScanFilter {
            field: "sku".into(),
            op: FilterOp::Eq,
            value: Value::String("42".into()),
            clauses: vec![],
            expr: None,
        },
    ];
    assert!(
        rls_then_where_with_resolved_schema(
            None,
            &[],
            &filters,
            &key,
            &bytes,
            "sku",
            &CrsContext::builtin_only()
        )
        .expect("predicate")
    );
    assert!(
        rls_then_where_with_resolved_schema(
            None,
            &[],
            &filters,
            &key,
            &[0x92, 0x01],
            "sku",
            &CrsContext::builtin_only()
        )
        .is_err()
    );
}
