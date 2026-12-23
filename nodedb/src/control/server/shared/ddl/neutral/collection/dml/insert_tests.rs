use super::*;

#[test]
fn extract_vector_fields_keeps_named_numeric_arrays() {
    let fields = std::collections::HashMap::from([
        (
            "embedding".to_string(),
            nodedb_types::Value::Array(vec![
                nodedb_types::Value::Float(1.0),
                nodedb_types::Value::Integer(2),
                nodedb_types::Value::Decimal("3.5".parse().expect("decimal")),
            ]),
        ),
        (
            "tags".to_string(),
            nodedb_types::Value::Array(vec![nodedb_types::Value::String("rust".into())]),
        ),
    ]);

    let vectors = extract_vector_fields(&fields);

    assert_eq!(
        vectors,
        vec![("embedding".to_string(), vec![1.0, 2.0, 3.5])]
    );
}

#[test]
fn inferred_fields_take_each_name_once_across_rows() {
    let first = std::collections::HashMap::from([
        ("id".to_string(), nodedb_types::Value::String("a".into())),
        ("n".to_string(), nodedb_types::Value::Integer(1)),
    ]);
    let second = std::collections::HashMap::from([
        ("n".to_string(), nodedb_types::Value::Integer(2)),
        ("tag".to_string(), nodedb_types::Value::String("x".into())),
    ]);
    let mut inferred = inferred_field_types(&[first, second]);
    inferred.sort();
    assert_eq!(
        inferred,
        vec![
            ("n".to_string(), "any".to_string()),
            ("tag".to_string(), "any".to_string()),
        ]
    );
}

fn test_state() -> (tempfile::TempDir, std::sync::Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open WAL"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct state");
    crate::bootstrap::state_wiring::install_gateway(&state).expect("install gateway");
    (dir, state)
}

fn test_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "insert-test",
        nodedb_types::TenantId::new(1),
        Vec::new(),
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    )
}

#[tokio::test]
async fn heterogeneous_insert_with_returning_is_refused() {
    let (_dir, state) = test_state();
    let identity = test_identity();
    let sessions = crate::control::server::shared::session::SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5432".parse().expect("socket addr");
    sessions.ensure_session(addr);
    let txn_ctx = DmlTxnCtx {
        sessions: &sessions,
        session_id: addr.into(),
    };
    let err = super::insert_document(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "INSERT INTO t [{ id: 'a', n: 1 }, { id: 'b' }] RETURNING id",
        &txn_ctx,
    )
    .await
    .expect("recognized as object-literal insert")
    .expect_err("heterogeneous RETURNING must fail");
    assert_eq!(err.sqlstate, "0A000");
    assert!(err.message.contains("same keys"), "{}", err.message);
}

struct DefaultCatalog;

impl nodedb_sql::SqlCatalog for DefaultCatalog {
    fn get_collection(
        &self,
        _: DatabaseId,
        name: &str,
    ) -> Result<Option<nodedb_sql::types::CollectionInfo>, nodedb_sql::SqlCatalogError> {
        if name != "t" {
            return Ok(None);
        }
        Ok(Some(nodedb_sql::types::CollectionInfo {
            name: "t".into(),
            engine: nodedb_sql::types::EngineType::DocumentStrict,
            columns: vec![
                nodedb_sql::types::ColumnInfo {
                    name: "id".into(),
                    data_type: nodedb_sql::types::SqlDataType::String,
                    nullable: false,
                    is_primary_key: true,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                },
                nodedb_sql::types::ColumnInfo {
                    name: "tag".into(),
                    data_type: nodedb_sql::types::SqlDataType::String,
                    nullable: true,
                    is_primary_key: false,
                    default: Some("'pending'".into()),
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                },
            ],
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: nodedb_sql::types::CollectionInfo::open_schema_for(
                nodedb_sql::types::EngineType::DocumentStrict,
            ),
            text_indexes: None,
            vector_indexes: None,
        }))
    }
}

#[test]
fn heterogeneous_insert_batches_preserve_omitted_defaults_when_planned() {
    let (_dir, state) = test_state();
    let identity = test_identity();
    let parsed = super::parse_write_statement(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "INSERT INTO t [{ id: 'a', tag: 'custom' }, { id: 'b' }]",
        "INSERT INTO ",
    )
    .expect("recognized")
    .expect("parses");
    let rows: Vec<HashMap<String, nodedb_types::Value>> =
        parsed.rows.into_iter().map(|r| r.fields).collect();
    let sqls = super::rows_to_insert_sqls("t", &rows).expect("renders");
    assert_eq!(sqls.len(), 2);

    let second_plans = nodedb_sql::plan_sql(&sqls[1], &DefaultCatalog).expect("plans");
    let nodedb_sql::types::SqlPlan::Insert(ref ins) = second_plans[0] else {
        panic!("expected Insert plan");
    };
    assert_eq!(
        ins.rows[0],
        vec![
            (
                "id".to_string(),
                nodedb_sql::types::SqlValue::String("b".into())
            ),
            (
                "tag".to_string(),
                nodedb_sql::types::SqlValue::String("pending".into())
            ),
        ]
    );
}

#[test]
fn write_sql_plans_mixed_case_keyword_and_space_collection_names() {
    struct QuotedCatalog;
    impl nodedb_sql::SqlCatalog for QuotedCatalog {
        fn get_collection(
            &self,
            _: DatabaseId,
            name: &str,
        ) -> Result<Option<nodedb_sql::types::CollectionInfo>, nodedb_sql::SqlCatalogError>
        {
            if !matches!(name, "MixedCase" | "select" | "my coll" | "a\"b") {
                return Ok(None);
            }
            Ok(Some(nodedb_sql::types::CollectionInfo {
                name: name.into(),
                engine: nodedb_sql::types::EngineType::DocumentSchemaless,
                columns: Vec::new(),
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: nodedb_sql::types::CollectionInfo::open_schema_for(
                    nodedb_sql::types::EngineType::DocumentSchemaless,
                ),
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    let (_dir, state) = test_state();
    let identity = test_identity();
    for (raw_token, expected_name) in [
        ("\"MixedCase\"", "MixedCase"),
        ("\"select\"", "select"),
        ("\"my coll\"", "my coll"),
    ] {
        let parsed = super::parse_write_statement(
            &state,
            &identity,
            DatabaseId::DEFAULT,
            &format!("INSERT INTO {raw_token} {{ id: 'r1', val: 7 }}"),
            "INSERT INTO ",
        )
        .expect("recognized")
        .expect("parses");
        assert_eq!(parsed.coll_name, expected_name);
        let rows: Vec<HashMap<String, nodedb_types::Value>> =
            parsed.rows.into_iter().map(|r| r.fields).collect();
        let sqls = super::rows_to_insert_sqls(&parsed.coll_name, &rows).expect("renders");
        let plans = nodedb_sql::plan_sql(&sqls[0], &QuotedCatalog).expect("plans");
        let nodedb_sql::types::SqlPlan::Insert(ref ins) = plans[0] else {
            panic!("expected Insert plan");
        };
        assert_eq!(ins.collection, expected_name);
    }

    // A doubled quote inside a quoted name reaches the planner as one name,
    // which the planner refuses as an invalid identifier.
    let parsed = super::parse_write_statement(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "INSERT INTO \"a\"\"b\" { id: 'r1', val: 7 }",
        "INSERT INTO ",
    )
    .expect("recognized")
    .expect("parses");
    assert_eq!(parsed.coll_name, "a\"b");
    let rows: Vec<HashMap<String, nodedb_types::Value>> =
        parsed.rows.into_iter().map(|r| r.fields).collect();
    let sqls = super::rows_to_insert_sqls(&parsed.coll_name, &rows).expect("renders");
    let refusal = nodedb_sql::plan_sql(&sqls[0], &QuotedCatalog).expect_err("refused");
    assert!(
        matches!(refusal, nodedb_sql::SqlError::InvalidIdentifier { ref name, .. } if name == "a\"b"),
        "{refusal:?}"
    );
}

#[test]
fn object_literal_insert_evaluates_constant_expressions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = std::sync::Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open WAL"),
    );
    let (dispatcher, _data_sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct state");
    let identity = AuthenticatedIdentity::new_internal_service(
        1,
        "insert-test",
        nodedb_types::TenantId::new(1),
        Vec::new(),
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    );
    let parsed = super::parse_write_statement(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "INSERT INTO docs { id: 'r1', n: 1 + 2, up: upper('hi'), ts: now() }",
        "INSERT INTO ",
    )
    .expect("recognized")
    .expect("parses");
    let fields = &parsed.rows[0].fields;
    assert_eq!(fields.get("n"), Some(&nodedb_types::Value::Integer(3)));
    assert_eq!(
        fields.get("up"),
        Some(&nodedb_types::Value::String("HI".to_string()))
    );
    assert!(matches!(
        fields.get("ts"),
        Some(nodedb_types::Value::DateTime(_))
    ));
}
