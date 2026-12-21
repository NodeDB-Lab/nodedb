use std::sync::Arc;

use nodedb_query::expr::{BinaryOp, SqlExpr};
use nodedb_types::{DatabaseId, TenantId};

use super::super::fixtures::{call, computed, finalize, limits, literal, prepared_rows, registry};
use super::super::types::PreparedRowIdentity;
use super::*;
use crate::control::security::redaction::{
    RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
};
use crate::control::sequence::{SequenceAccess, SessionSequenceAccess, SessionSequenceValues};
use crate::control::server::shared::returning::{ReturningColumns, ReturningItem, ReturningSpec};

#[test]
fn aliases_and_computed_fields_read_masked_sources() {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: "mask".into(),
        tenant_id: 7,
        collection: "users".into(),
        display_collection: "users".into(),
        for_role: "reader".into(),
        rules: vec![RedactionRule {
            field: "secret".into(),
            mode: RedactionMode::Mask("hidden".into()),
        }],
    });
    let snapshot = store.snapshot_rules(TenantId::new(7), "users", &["reader".into()]);
    let spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Column {
                name: "secret".into(),
                alias: Some("alias".into()),
            },
            computed("computed", SqlExpr::Column("secret".into())),
        ]),
        precommit: None,
    };
    let crs = nodedb_crs::CustomCrsSet::empty();
    let request = PrecommitReturning {
        spec: &spec,
        source_columns: &[],
        redaction: &snapshot,
        sequences: &crate::control::server::response_shape::stamp::NoSequenceAccess,
        projection: None,
        crs_set: crs,
        limits: limits(),
    };
    let result = finalize(
        &request,
        vec![ShapedRow::from([(
            "secret".into(),
            Value::String("raw".into()),
        )])],
        &AccessorTranscript::default(),
    )
    .expect("finalize");
    assert_eq!(result.shaped.columns, ["alias", "computed"]);
    assert_eq!(
        result.shaped.rows[0]["alias"],
        Value::String("hidden".into())
    );
    assert_eq!(
        result.shaped.rows[0]["computed"],
        Value::String("hidden".into())
    );
    let decoded: crate::data::executor::response_codec::ReturningRowsReply =
        zerompk::from_msgpack(&result.payload).expect("decode rows");
    assert_eq!(decoded.columns, result.shaped.columns);
    assert_eq!(decoded.rows[0][0].0, result.shaped.rows[0]["alias"]);
}

#[test]
fn nested_accessors_and_row_names_use_real_session_state_in_order() {
    let registry = registry();
    let session = Arc::new(SessionSequenceValues::new());
    let access = SessionSequenceAccess::new(
        &registry,
        Some(session),
        DatabaseId::new(1),
        TenantId::new(7),
    );
    let snapshot = RedactionStore::new().snapshot_rules(TenantId::new(7), "users", &[]);
    let seq = || SqlExpr::Column("seq".into());
    let spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            computed(
                "positioned",
                call(
                    "setval",
                    vec![
                        seq(),
                        SqlExpr::BinaryOp {
                            left: Box::new(call("nextval", vec![seq()])),
                            op: BinaryOp::Add,
                            right: Box::new(literal(Value::Integer(10))),
                        },
                    ],
                ),
            ),
            computed("current", call("currval", vec![seq()])),
            computed("next", call("nextval", vec![seq()])),
        ]),
        precommit: None,
    };
    let crs = nodedb_crs::CustomCrsSet::empty();
    let request = PrecommitReturning {
        spec: &spec,
        source_columns: &[],
        redaction: &snapshot,
        sequences: &access,
        projection: None,
        crs_set: crs,
        limits: limits(),
    };
    let rows: Vec<_> = ["s", "other"]
        .into_iter()
        .map(|name| ShapedRow::from([("seq".into(), Value::String(name.into()))]))
        .collect();
    let transcript = AccessorTranscript::default();
    let first = finalize(&request, rows.clone(), &transcript).expect("finalize");
    assert_eq!(first.shaped.columns, ["positioned", "current", "next"]);
    // A two-argument `setval` marks its value called, so `currval` reads
    // the value it set, as in PostgreSQL.
    for row in &first.shaped.rows {
        assert_eq!(row["positioned"], Value::Integer(11));
        assert_eq!(row["current"], Value::Integer(11));
        assert_eq!(row["next"], Value::Integer(12));
    }
    let replay = finalize(&request, rows, &transcript).expect("replay");
    assert_eq!(replay.payload, first.payload);
    assert_eq!(access.nextval("s").expect("next after replay"), 13);
    let changed = vec![ShapedRow::from([(
        "seq".into(),
        Value::String("other".into()),
    )])];
    assert!(matches!(
        finalize(&request, changed, &transcript),
        Err(crate::Error::CalvinSerializationConflict)
    ));
    assert_eq!(access.nextval("other").expect("next after mismatch"), 13);
}

#[test]
fn replacement_reorder_membership_and_expression_changes_conflict_before_sequence_access() {
    let registry = registry();
    let access = SessionSequenceAccess::new(&registry, None, DatabaseId::new(1), TenantId::new(7));
    let snapshot = RedactionStore::new().snapshot_rules(TenantId::new(7), "users", &[]);
    let next = computed(
        "n",
        call("nextval", vec![literal(Value::String("s".into()))]),
    );
    let spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![next.clone()]),
        precommit: None,
    };
    let mut request = PrecommitReturning {
        spec: &spec,
        source_columns: &[],
        redaction: &snapshot,
        sequences: &access,
        projection: None,
        crs_set: nodedb_crs::CustomCrsSet::empty(),
        limits: limits(),
    };
    let rows = prepared_rows(vec![ShapedRow::new(), ShapedRow::new()]);
    let transcript = AccessorTranscript::default();
    let first =
        super::finalize_returning(&request, rows.clone(), &transcript).expect("first input");
    let replay =
        super::finalize_returning(&request, rows.clone(), &transcript).expect("same input");
    assert_eq!(first.payload, replay.payload);
    let mut reordered = rows.clone();
    reordered.reverse();
    let mut replacement = rows.clone();
    replacement[0].identity.stable_row_key = b"replacement".to_vec();
    let removed = rows[..1].to_vec();
    let mut added = rows.clone();
    added.push(PreparedReturningRow {
        identity: PreparedRowIdentity {
            collection: "users".into(),
            stable_row_key: b"added".to_vec(),
            operation_index: 2,
        },
        fields: ShapedRow::new(),
    });
    let mut changed_image = rows.clone();
    changed_image[0]
        .fields
        .insert("value".into(), Value::Integer(3));
    for changed in [reordered, replacement, removed, added, changed_image] {
        assert!(matches!(
            super::finalize_returning(&request, changed, &transcript),
            Err(crate::Error::CalvinSerializationConflict)
        ));
    }
    let changed_spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            computed("constant", literal(Value::Integer(0))),
            next,
        ]),
        precommit: None,
    };
    request.spec = &changed_spec;
    assert!(matches!(
        super::finalize_returning(&request, rows, &transcript),
        Err(crate::Error::CalvinSerializationConflict)
    ));
    assert_eq!(
        access.nextval("s").expect("no new calls during conflicts"),
        3
    );
}

#[test]
fn announced_star_handles_zero_sparse_and_mixed_returning_rows() {
    use crate::control::server::response_shape::schema::OutputColumn;
    use crate::control::server::response_shape::types::DdlColType;

    let snapshot = RedactionStore::new().snapshot_rules(TenantId::new(7), "users", &[]);
    let announced = OutputSchema {
        columns: vec![
            OutputColumn {
                display_name: "id".into(),
                lookup_key: "id".into(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                display_name: "label".into(),
                lookup_key: "label".into(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                display_name: "n".into(),
                lookup_key: "n".into(),
                ty: DdlColType::Int4,
            },
        ],
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    };
    let star_spec = ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    };
    let req = PrecommitReturning {
        spec: &star_spec,
        source_columns: &["id".into()],
        redaction: &snapshot,
        sequences: &crate::control::server::response_shape::stamp::NoSequenceAccess,
        projection: Some(&announced),
        crs_set: nodedb_crs::CustomCrsSet::empty(),
        limits: limits(),
    };

    let zero = finalize(&req, Vec::new(), &AccessorTranscript::default()).expect("zero rows");
    assert_eq!(zero.shaped.columns, ["id", "label", "n"]);
    assert!(zero.shaped.rows.is_empty());

    let sparse_row = ShapedRow::from([
        ("id".into(), Value::String("a".into())),
        ("n".into(), Value::Integer(5)),
    ]);
    let sparse =
        finalize(&req, vec![sparse_row], &AccessorTranscript::default()).expect("sparse row");
    assert_eq!(sparse.shaped.columns, ["id", "label", "n"]);
    assert_eq!(sparse.shaped.rows[0]["id"], Value::String("a".into()));
    assert_eq!(sparse.shaped.rows[0]["label"], Value::Null);
    assert_eq!(sparse.shaped.rows[0]["n"], Value::Integer(5));

    let mixed_spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Column {
                name: "id".into(),
                alias: Some("k".into()),
            },
            ReturningItem::Star,
            computed("tag", literal(Value::Integer(9))),
        ]),
        precommit: None,
    };
    let mixed_announced = OutputSchema {
        columns: vec![
            OutputColumn {
                display_name: "k".into(),
                lookup_key: "k".into(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                display_name: "id".into(),
                lookup_key: "id".into(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                display_name: "n".into(),
                lookup_key: "n".into(),
                ty: DdlColType::Int4,
            },
            OutputColumn {
                display_name: "tag".into(),
                lookup_key: "tag".into(),
                ty: DdlColType::Int8,
            },
        ],
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    };
    let mixed_req = PrecommitReturning {
        spec: &mixed_spec,
        source_columns: &["id".into()],
        redaction: &snapshot,
        sequences: &crate::control::server::response_shape::stamp::NoSequenceAccess,
        projection: Some(&mixed_announced),
        crs_set: nodedb_crs::CustomCrsSet::empty(),
        limits: limits(),
    };
    let mixed = finalize(
        &mixed_req,
        vec![ShapedRow::from([
            ("id".into(), Value::String("a".into())),
            ("n".into(), Value::Integer(7)),
        ])],
        &AccessorTranscript::default(),
    )
    .expect("mixed star returning");
    assert_eq!(mixed.shaped.columns, ["k", "id", "n", "tag"]);
    assert_eq!(mixed.shaped.rows[0]["k"], Value::String("a".into()));
    assert_eq!(mixed.shaped.rows[0]["n"], Value::Integer(7));
    assert_eq!(mixed.shaped.rows[0]["tag"], Value::Integer(9));
}
