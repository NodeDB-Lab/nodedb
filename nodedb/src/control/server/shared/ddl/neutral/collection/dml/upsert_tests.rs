use super::*;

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
        "upsert-test",
        nodedb_types::TenantId::new(1),
        Vec::new(),
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    )
}

#[tokio::test]
async fn heterogeneous_upsert_with_returning_is_refused() {
    let (_dir, state) = test_state();
    let identity = test_identity();
    let sessions = crate::control::server::shared::session::SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5433".parse().expect("socket addr");
    sessions.ensure_session(addr);
    let txn_ctx = DmlTxnCtx {
        sessions: &sessions,
        session_id: addr.into(),
    };
    let err = super::upsert_document(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "UPSERT INTO t [{ id: 'a', x: 1 }, { id: 'b', y: 2 }] RETURNING id",
        &txn_ctx,
    )
    .await
    .expect("recognized as object-literal upsert")
    .expect_err("heterogeneous RETURNING must fail");
    assert_eq!(err.sqlstate, "0A000");
    assert!(err.message.contains("same keys"), "{}", err.message);
}

#[test]
fn heterogeneous_upsert_splits_omitting_unmentioned_fields() {
    let (_dir, state) = test_state();
    let identity = test_identity();
    let parsed = super::parse_write_statement(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "UPSERT INTO t [{ id: 'a', x: 1 }, { id: 'b', y: 2 }]",
        "UPSERT INTO ",
    )
    .expect("recognized")
    .expect("parses");
    let rows: Vec<HashMap<String, nodedb_types::Value>> =
        parsed.rows.into_iter().map(|r| r.fields).collect();
    let sqls = super::fields_to_upsert_sqls("t", &rows).expect("renders");
    assert_eq!(sqls.len(), 2);
    assert!(
        !sqls[0].contains("\"y\"") && !sqls[0].contains("NULL"),
        "{}",
        sqls[0]
    );
    assert!(
        !sqls[1].contains("\"x\"") && !sqls[1].contains("NULL"),
        "{}",
        sqls[1]
    );

    struct SchemalessCatalog;
    impl nodedb_sql::SqlCatalog for SchemalessCatalog {
        fn get_collection(
            &self,
            _: DatabaseId,
            name: &str,
        ) -> Result<Option<nodedb_sql::types::CollectionInfo>, nodedb_sql::SqlCatalogError>
        {
            if name != "t" {
                return Ok(None);
            }
            Ok(Some(nodedb_sql::types::CollectionInfo {
                name: "t".into(),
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

    let first_plans = nodedb_sql::plan_sql(&sqls[0], &SchemalessCatalog).expect("plans");
    let nodedb_sql::types::SqlPlan::Upsert(ref up) = first_plans[0] else {
        panic!("expected Upsert plan");
    };
    assert_eq!(
        up.rows[0],
        vec![
            (
                "id".to_string(),
                nodedb_sql::types::SqlValue::String("a".into())
            ),
            ("x".to_string(), nodedb_sql::types::SqlValue::Int(1)),
        ]
    );
}

#[test]
fn upsert_sql_plans_mixed_case_keyword_and_space_collection_names() {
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
            &format!("UPSERT INTO {raw_token} {{ id: 'r1', val: 7 }}"),
            "UPSERT INTO ",
        )
        .expect("recognized")
        .expect("parses");
        assert_eq!(parsed.coll_name, expected_name);
        let rows: Vec<HashMap<String, nodedb_types::Value>> =
            parsed.rows.into_iter().map(|r| r.fields).collect();
        let sqls = super::fields_to_upsert_sqls(&parsed.coll_name, &rows).expect("renders");
        let plans = nodedb_sql::plan_sql(&sqls[0], &QuotedCatalog).expect("plans");
        let nodedb_sql::types::SqlPlan::Upsert(ref up) = plans[0] else {
            panic!("expected Upsert plan");
        };
        assert_eq!(up.collection, expected_name);
    }

    // A doubled quote inside a quoted name reaches the planner as one name,
    // which the planner refuses as an invalid identifier.
    let parsed = super::parse_write_statement(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "UPSERT INTO \"a\"\"b\" { id: 'r1', val: 7 }",
        "UPSERT INTO ",
    )
    .expect("recognized")
    .expect("parses");
    assert_eq!(parsed.coll_name, "a\"b");
    let rows: Vec<HashMap<String, nodedb_types::Value>> =
        parsed.rows.into_iter().map(|r| r.fields).collect();
    let sqls = super::fields_to_upsert_sqls(&parsed.coll_name, &rows).expect("renders");
    let refusal = nodedb_sql::plan_sql(&sqls[0], &QuotedCatalog).expect_err("refused");
    assert!(
        matches!(refusal, nodedb_sql::SqlError::InvalidIdentifier { ref name, .. } if name == "a\"b"),
        "{refusal:?}"
    );
}

#[test]
fn object_literal_upsert_evaluates_constant_expressions() {
    let (_dir, state) = test_state();
    let identity = test_identity();
    let parsed = super::parse_write_statement(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "UPSERT INTO docs { id: 'u1', n: 2 + 3, up: upper('ok'), ts: now() }",
        "UPSERT INTO ",
    )
    .expect("recognized")
    .expect("parses");
    let fields = &parsed.rows[0].fields;
    assert_eq!(fields.get("n"), Some(&nodedb_types::Value::Integer(5)));
    assert_eq!(
        fields.get("up"),
        Some(&nodedb_types::Value::String("OK".to_string()))
    );
    assert!(matches!(
        fields.get("ts"),
        Some(nodedb_types::Value::DateTime(_))
    ));
}
