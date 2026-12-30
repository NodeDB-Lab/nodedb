use super::*;
use crate::engine::sparse::btree::SparseEngine;
use nodedb_types::Surrogate;
use nodedb_types::columnar::ColumnDef;

#[test]
fn tagged_period_fields_use_the_same_string_values() {
    let ts = nodedb_types::NdbDateTime::parse("2026-03-01T00:00:00Z").expect("ts");
    let dur = nodedb_types::NdbDuration::from_micros(3_600_000_000);
    let fields = std::collections::HashMap::from([
        (
            "period".into(),
            nodedb_types::Value::String("2026-03".into()),
        ),
        (
            "dec".into(),
            nodedb_types::Value::Decimal("2026.03".parse().expect("dec")),
        ),
        (
            "dec_whole".into(),
            nodedb_types::Value::Decimal("2026.00".parse().expect("dec_whole")),
        ),
        (
            "dec_neg_zero".into(),
            nodedb_types::Value::Decimal("-0.00".parse().expect("dec_neg_zero")),
        ),
        ("ts".into(), nodedb_types::Value::NaiveDateTime(ts)),
        ("tstz".into(), nodedb_types::Value::DateTime(ts)),
        ("dur".into(), nodedb_types::Value::Duration(dur)),
        ("bin".into(), nodedb_types::Value::Bytes(vec![0xde, 0xad])),
    ]);
    let bytes = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(fields)).unwrap();
    assert_eq!(
        extract_field_string(&bytes, "period"),
        Some("2026-03".into())
    );
    assert_eq!(extract_field_string(&bytes, "dec"), Some("2026.03".into()));
    assert_eq!(
        extract_field_string(&bytes, "dec_whole"),
        Some("2026".into())
    );
    assert_eq!(
        extract_field_string(&bytes, "dec_neg_zero"),
        Some("0".into())
    );
    assert_eq!(
        extract_field_string(&bytes, "ts"),
        Some("2026-03-01T00:00:00.000000Z".into())
    );
    assert_eq!(
        extract_field_string(&bytes, "tstz"),
        Some("2026-03-01T00:00:00.000000Z".into())
    );
    assert_eq!(extract_field_string(&bytes, "dur"), Some("01:00:00".into()));
    assert_eq!(extract_field_string(&bytes, "bin"), Some("\\xdead".into()));
}

/// Reads a reference row's current version from `sparse`.
fn reader(
    sparse: &SparseEngine,
) -> impl Fn(&str, &StorageKey) -> crate::Result<Option<Vec<u8>>> + '_ {
    move |table: &str, key: &StorageKey| sparse.get(DB, TID, table, key)
}

fn make_config(allowed: &[&str]) -> PeriodLockConfig {
    PeriodLockConfig {
        period_column: "fiscal_period".into(),
        ref_table: "fiscal_periods".into(),
        ref_pk: "period_key".into(),
        status_column: "status".into(),
        allowed_statuses: allowed.iter().map(|s| s.to_string()).collect(),
    }
}

#[test]
fn extract_field_from_json() {
    let doc = serde_json::json!({"fiscal_period": "2026-03", "amount": 100});
    let bytes = serde_json::to_vec(&doc).unwrap();
    assert_eq!(
        extract_field_string(&bytes, "fiscal_period"),
        Some("2026-03".into())
    );
}

#[test]
fn extract_field_from_msgpack() {
    let doc = serde_json::json!({"fiscal_period": "2026-04", "status": "OPEN"});
    let bytes = nodedb_types::json_to_msgpack(&doc).unwrap();
    assert_eq!(
        extract_field_string(&bytes, "fiscal_period"),
        Some("2026-04".into())
    );
    assert_eq!(extract_field_string(&bytes, "status"), Some("OPEN".into()));
}

#[test]
fn missing_field_returns_none() {
    let doc = serde_json::json!({"amount": 100});
    let bytes = serde_json::to_vec(&doc).unwrap();
    assert_eq!(extract_field_string(&bytes, "fiscal_period"), None);
}

#[test]
fn allowed_status_check() {
    let config = make_config(&["OPEN", "ADJUSTING"]);
    assert!(
        config
            .allowed_statuses
            .iter()
            .any(|s| s.eq_ignore_ascii_case("OPEN"))
    );
    assert!(
        config
            .allowed_statuses
            .iter()
            .any(|s| s.eq_ignore_ascii_case("adjusting"))
    );
    assert!(
        !config
            .allowed_statuses
            .iter()
            .any(|s| s.eq_ignore_ascii_case("CLOSED"))
    );
}

const DB: u64 = 0;
const TID: u64 = 1;
const REF_TABLE: &str = "fiscal_periods";
const REF_ROW: Surrogate = Surrogate(9001);

fn open_sparse(dir: &std::path::Path) -> SparseEngine {
    SparseEngine::open(&dir.join("sparse.redb")).expect("open sparse engine")
}

/// Seed the reference row through the surrogate a resolved target names —
/// never a bare string key. A bare-string seed is exactly the shape that
/// let the pre-fix lookup APPEAR to work while never matching a real row.
fn seed_ref_row(sparse: &SparseEngine, status: &str) {
    let doc = serde_json::json!({"period_key": "2024-Q1", "status": status});
    sparse
        .put(
            DB,
            TID,
            REF_TABLE,
            &StorageKey::for_surrogate(REF_ROW),
            &nodedb_types::json_to_msgpack(&doc).unwrap(),
            1,
        )
        .expect("seed reference row");
}

fn resolved(period_key: &str) -> Vec<ResolvedSumTarget> {
    vec![ResolvedSumTarget::new(REF_TABLE, period_key, REF_ROW)]
}

fn entry(period: &str) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({"fiscal_period": period})).unwrap()
}

#[test]
fn a_resolved_open_period_admits_the_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sparse = open_sparse(dir.path());
    seed_ref_row(&sparse, "OPEN");
    let config = make_config(&["OPEN", "ADJUSTING"]);

    assert!(
        check_period_lock(
            &reader(&sparse),
            "journal_entries",
            &entry("2024-Q1"),
            &config,
            &resolved("2024-Q1"),
        )
        .is_ok()
    );
}

#[test]
fn a_resolved_closed_period_refuses_the_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sparse = open_sparse(dir.path());
    seed_ref_row(&sparse, "CLOSED");
    let config = make_config(&["OPEN", "ADJUSTING"]);

    let err = check_period_lock(
        &reader(&sparse),
        "journal_entries",
        &entry("2024-Q1"),
        &config,
        &resolved("2024-Q1"),
    )
    .expect_err("a closed period must refuse the write");
    assert!(matches!(err, ErrorCode::PeriodLocked { .. }));
}

/// A period value with no entry in `resolved_targets` names no reference
/// row — an unknown period, refused exactly like a closed one.
#[test]
fn an_unresolved_period_refuses_the_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sparse = open_sparse(dir.path());
    seed_ref_row(&sparse, "OPEN");
    let config = make_config(&["OPEN", "ADJUSTING"]);

    let err = check_period_lock(
        &reader(&sparse),
        "journal_entries",
        &entry("2024-Q1"),
        &config,
        &[],
    )
    .expect_err("an unresolved period must refuse the write");
    assert!(matches!(err, ErrorCode::PeriodLocked { .. }));
}

/// A reference row that exists but is missing the configured
/// `status_column` names a misconfigured column, not a locked period —
/// a typo in `status_column` must not silently refuse every write.
#[test]
fn a_reference_row_missing_the_status_column_is_a_config_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sparse = open_sparse(dir.path());
    let doc = serde_json::json!({"period_key": "2024-Q1"});
    sparse
        .put(
            DB,
            TID,
            REF_TABLE,
            &StorageKey::for_surrogate(REF_ROW),
            &nodedb_types::json_to_msgpack(&doc).unwrap(),
            1,
        )
        .expect("seed reference row without a status column");
    let config = make_config(&["OPEN", "ADJUSTING"]);

    let err = check_period_lock(
        &reader(&sparse),
        "journal_entries",
        &entry("2024-Q1"),
        &config,
        &resolved("2024-Q1"),
    )
    .expect_err("a missing status column must refuse as a config error");
    match err {
        ErrorCode::PeriodLockMisconfigured {
            collection,
            ref_table,
            status_column,
            ..
        } => {
            assert_eq!(collection, "journal_entries");
            assert_eq!(ref_table, REF_TABLE);
            assert_eq!(status_column, "status");
        }
        other => panic!("expected PeriodLockMisconfigured, got {other:?}"),
    }
}

/// A document with no period column at all is not subject to the lock —
/// a schemaless collection may carry rows the lock never gates.
#[test]
fn a_missing_period_column_admits_the_write() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sparse = open_sparse(dir.path());
    let config = make_config(&["OPEN"]);
    let doc = nodedb_types::json_to_msgpack(&serde_json::json!({"amount": 100})).unwrap();

    assert!(check_period_lock(&reader(&sparse), "journal_entries", &doc, &config, &[]).is_ok());
}

fn strict_entries_schema() -> StrictSchema {
    StrictSchema {
        columns: vec![
            ColumnDef::required("id", nodedb_types::columnar::ColumnType::String)
                .with_primary_key(),
            ColumnDef::nullable("fiscal_period", nodedb_types::columnar::ColumnType::String),
            ColumnDef::required("amount", nodedb_types::columnar::ColumnType::Int64),
        ],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    }
}

fn strict_ref_schema() -> StrictSchema {
    StrictSchema {
        columns: vec![
            ColumnDef::required("period_key", nodedb_types::columnar::ColumnType::String)
                .with_primary_key(),
            ColumnDef::required("status", nodedb_types::columnar::ColumnType::String),
        ],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    }
}

fn encode_strict_entry(schema: &StrictSchema, period: Option<&str>) -> Vec<u8> {
    let mut fields = std::collections::HashMap::from([
        ("id".to_string(), nodedb_types::Value::String("e1".into())),
        ("amount".to_string(), nodedb_types::Value::Integer(100)),
    ]);
    fields.insert(
        "fiscal_period".to_string(),
        match period {
            Some(p) => nodedb_types::Value::String(p.to_string()),
            None => nodedb_types::Value::Null,
        },
    );
    crate::data::executor::strict_format::value_to_binary_tuple(
        &nodedb_types::Value::Object(fields),
        schema,
        "journal_entries",
    )
    .expect("encode strict gated entry")
}

fn encode_strict_ref(schema: &StrictSchema, status: &str) -> Vec<u8> {
    let fields = std::collections::HashMap::from([
        (
            "period_key".to_string(),
            nodedb_types::Value::String("2024-Q1".into()),
        ),
        (
            "status".to_string(),
            nodedb_types::Value::String(status.to_string()),
        ),
    ]);
    crate::data::executor::strict_format::value_to_binary_tuple(
        &nodedb_types::Value::Object(fields),
        schema,
        REF_TABLE,
    )
    .expect("encode strict ref row")
}

#[test]
fn strict_gated_and_strict_ref_collections_decode_binary_tuples() {
    let dir = tempfile::tempdir().expect("tempdir");
    let sparse = open_sparse(dir.path());
    let doc_schema = strict_entries_schema();
    let ref_schema = strict_ref_schema();
    let config = make_config(&["OPEN"]);

    sparse
        .put(
            DB,
            TID,
            REF_TABLE,
            &StorageKey::for_surrogate(REF_ROW),
            &encode_strict_ref(&ref_schema, "CLOSED"),
            1,
        )
        .expect("seed closed strict ref row");

    let closed_err = check_period_lock_with_schemas(
        &reader(&sparse),
        "journal_entries",
        &encode_strict_entry(&doc_schema, Some("2024-Q1")),
        Some(&doc_schema),
        Some(&ref_schema),
        &config,
        &resolved("2024-Q1"),
    )
    .expect_err("strict Binary Tuple in a closed strict period must be refused");
    assert!(matches!(closed_err, ErrorCode::PeriodLocked { .. }));

    let null_period = check_period_lock_with_schemas(
        &reader(&sparse),
        "journal_entries",
        &encode_strict_entry(&doc_schema, None),
        Some(&doc_schema),
        Some(&ref_schema),
        &config,
        &resolved("2024-Q1"),
    );
    assert!(
        null_period.is_ok(),
        "nullable period column holding NULL must be admitted"
    );

    sparse
        .put(
            DB,
            TID,
            REF_TABLE,
            &StorageKey::for_surrogate(REF_ROW),
            &encode_strict_ref(&ref_schema, "OPEN"),
            2,
        )
        .expect("seed open strict ref row");

    let open_ok = check_period_lock_with_schemas(
        &reader(&sparse),
        "journal_entries",
        &encode_strict_entry(&doc_schema, Some("2024-Q1")),
        Some(&doc_schema),
        Some(&ref_schema),
        &config,
        &resolved("2024-Q1"),
    );
    assert!(open_ok.is_ok(), "strict open period must admit the write");
}

#[test]
fn calvin_slice_skips_reference_row_read_and_refuses_unknown_period() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) =
        crate::data::executor::core_loop::tests::make_core_with_dir(dir.path());
    let doc_schema = strict_entries_schema();
    let mut coll_cfg = CollectionConfig::new("journal_entries");
    coll_cfg.storage_mode = StorageMode::Strict {
        schema: doc_schema.clone(),
    };
    core.doc_configs.insert(
        (
            DatabaseId::DEFAULT,
            TenantId::new(TID),
            "journal_entries".into(),
        ),
        coll_cfg,
    );
    let config = make_config(&["OPEN"]);
    let check = PeriodCheck {
        resolved: &resolved("2024-Q1"),
        read_row: false,
    };

    // Reference row is NOT stored in this core's `sparse`, yet `read_row: false`
    // admits both msgpack puts and strict Binary Tuple deletes whose period resolved.
    let msgpack = crate::data::executor::doc_format::encode_to_msgpack(
        &serde_json::json!({ "id": "e1", "fiscal_period": "2024-Q1", "amount": 5 }),
    );
    assert!(
        core.check_period_lock_as(
            DB,
            TID,
            "journal_entries",
            &msgpack,
            PeriodDocEncoding::IncomingMsgpack,
            &config,
            check,
        )
        .is_ok()
    );
    assert!(
        core.check_period_lock_as(
            DB,
            TID,
            "journal_entries",
            &encode_strict_entry(&doc_schema, Some("2024-Q1")),
            PeriodDocEncoding::Stored,
            &config,
            check,
        )
        .is_ok()
    );

    // An unmapped period is still refused even without reading the reference store.
    let err = core
        .check_period_lock_as(
            DB,
            TID,
            "journal_entries",
            &encode_strict_entry(&doc_schema, Some("2099-Q1")),
            PeriodDocEncoding::Stored,
            &config,
            check,
        )
        .expect_err("unmapped period must be refused");
    assert!(matches!(err, ErrorCode::PeriodLocked { .. }));
}

/// An integer period reads as its text. A type that holds no period key is
/// refused, and NULL names no period.
#[test]
fn a_period_key_is_text_or_an_integer() {
    let read = |value: nodedb_types::Value| {
        let doc = nodedb_types::Value::Object(std::collections::HashMap::from([(
            "period".to_string(),
            value,
        )]));
        let bytes = nodedb_types::value_to_msgpack(&doc).expect("encode");
        extract_field_string_for(&bytes, None, "period", "test document")
    };
    assert_eq!(
        read(nodedb_types::Value::Integer(202601)).expect("integer"),
        Some("202601".to_string())
    );
    assert_eq!(read(nodedb_types::Value::Null).expect("null"), None);
    assert!(matches!(
        read(nodedb_types::Value::Bool(true)),
        Err(ErrorCode::DataException { .. })
    ));
}
