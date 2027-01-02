// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use nodedb_query::expr::{BinaryOp, SqlExpr};
use nodedb_types::Value;

fn encode_row(pairs: &[(&str, Value)]) -> Vec<u8> {
    let map = pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    zerompk::to_msgpack_vec(&Value::Object(map)).expect("encode row")
}

#[test]
fn repeated_key_decodes_native_merged_body_across_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (core, _tx, _rx) = make_core_with_dir(dir.path());
    let scope = PageScope {
        database_id: 0,
        tid: 1,
        collection: "items",
        strict_schema: None,
    };
    let documents = vec![
        (
            "k1".to_string(),
            encode_row(&[
                ("a", Value::Integer(10)),
                ("tag", Value::String("keep".into())),
            ]),
        ),
        ("k1".to_string(), encode_row(&[("a", Value::Integer(1))])),
        ("k1".to_string(), encode_row(&[("a", Value::Integer(2))])),
    ];
    let surrogates = vec![Surrogate::new(1), Surrogate::new(1), Surrogate::new(1)];
    let updates = vec![(
        "a".to_string(),
        UpdateValue::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("a".into())),
            op: BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(Value::Integer(1))),
        }),
    )];
    let valid_times = vec![None, None, None];
    let planned = core
        .plan_upsert_page(
            &scope,
            PageRows {
                documents: &documents,
                surrogates: &surrogates,
                on_conflict_updates: &updates,
                valid_times: &valid_times,
                on_conflict_valid_time: ValidTimeChange::default(),
            },
        )
        .expect("three-row repeated key must decode native merged body");
    assert_eq!(planned.len(), 1);
    let decoded = crate::data::executor::doc_format::decode_document_value(&planned[0].post)
        .expect("decode final body");
    let fields = decoded.as_object().expect("final row object");
    assert_eq!(fields.get("a"), Some(&Value::Integer(12)));
    assert_eq!(fields.get("tag"), Some(&Value::String("keep".into())));

    let plain = core
        .plan_upsert_page(
            &scope,
            PageRows {
                documents: &documents,
                surrogates: &surrogates,
                on_conflict_updates: &[],
                valid_times: &valid_times,
                on_conflict_valid_time: ValidTimeChange::default(),
            },
        )
        .expect("three-row plain merge must keep unmentioned fields");
    let decoded_plain = crate::data::executor::doc_format::decode_document_value(&plain[0].post)
        .expect("decode plain body");
    let plain_fields = decoded_plain.as_object().expect("plain row object");
    assert_eq!(plain_fields.get("a"), Some(&Value::Integer(2)));
    assert_eq!(plain_fields.get("tag"), Some(&Value::String("keep".into())));
}
