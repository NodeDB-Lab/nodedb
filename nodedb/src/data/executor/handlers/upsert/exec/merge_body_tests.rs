use super::*;
use crate::data::executor::{
    core_loop::tests::make_core_with_dir,
    enforcement::typeguard::{CompiledTypeGuard, GuardScope},
    handlers::point::apply_put::stored_body::StoredBodyInput,
};
use crate::{
    engine::document::store::CollectionConfig,
    types::{DatabaseId, TenantId},
};
use nodedb_types::{Surrogate, TypeGuardFieldDef};

#[test]
fn merging_materialized_storage_retains_native_fields_and_defaults() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = (DatabaseId::DEFAULT, TenantId::new(1), "native_merge".into());
    let mut config = CollectionConfig::new("native_merge");
    config.type_guards = vec![CompiledTypeGuard::compile(
        "native_merge",
        &TypeGuardFieldDef {
            field: "status".into(),
            type_expr: "STRING".into(),
            required: false,
            check_expr: None,
            default_expr: Some("'ready'".into()),
            value_expr: None,
        },
    )];
    core.doc_configs.insert(key.clone(), config);
    let original = Value::Object(
        [
            (
                "decimal".into(),
                Value::Decimal("123456789.123456789".parse().expect("decimal")),
            ),
            (
                "uuid".into(),
                Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            ),
            (
                "nested".into(),
                Value::Array(vec![Value::Bytes(vec![0, 255])]),
            ),
        ]
        .into_iter()
        .collect(),
    );
    let input = zerompk::to_msgpack_vec(&original).expect("native input");
    let stored = core
        .build_stored_body(StoredBodyInput {
            config_key: &key,
            surrogate: Surrogate::new(1),
            value: &input,
            bitemporal: false,
            sys_from: 1,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            guards: GuardScope::Document,
        })
        .expect("materialized stored body")
        .stored;
    let incoming = Value::Object([("count".into(), Value::Integer(2))].into_iter().collect());
    let incoming = zerompk::to_msgpack_vec(&incoming).expect("incoming");
    let merged = merge_upsert_body(
        decode_stored_row(&stored, None).expect("stored native row"),
        &incoming,
        &[],
        false,
        &core.crs_context(),
    )
    .expect("merged row");
    let decoded = crate::data::executor::doc_format::decode_document_value(&merged.body)
        .expect("merged native body");
    let fields = decoded.as_object().expect("object");
    for (name, value) in original.as_object().expect("original object") {
        assert_eq!(fields.get(name), Some(value));
    }
    assert_eq!(fields.get("status"), Some(&Value::String("ready".into())));
    assert_eq!(fields.get("count"), Some(&Value::Integer(2)));
    let duplicate = merge_upsert_body(decoded, &incoming, &[], false, &core.crs_context())
        .expect("duplicate merge");
    assert_eq!(
        crate::data::executor::doc_format::decode_document_value(&duplicate.body)
            .expect("duplicate native"),
        crate::data::executor::doc_format::decode_document_value(&merged.body)
            .expect("merged native")
    );
}
