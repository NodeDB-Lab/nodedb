use super::*;
use nodedb_sql::types::{Filter, FilterExpr, SortKey};

fn ctx() -> ConvertContext {
    ConvertContext {
        purpose: crate::control::planner::sql_plan_convert::PlanningPurpose::Execute,
        retention_registry: None,
        array_catalog: None,
        credentials: None,
        surrogate_assigner: crate::control::planner::sql_plan_convert::test_support::test_assigner(
        ),
        bitemporal_retention_registry: None,
        max_vector_dim: 0,
        force_shuffle_join: false,
        shuffle_num_parts: 0,
        force_shuffle_agg: false,
        shuffle_agg_num_parts: 0,
        broadcast_threshold_bytes: 8 * 1024 * 1024,
        shuffle_agg_threshold: 10_000,
        prefetched: Default::default(),
        reads_txn_snapshot: false,
        database_id: crate::types::DatabaseId::DEFAULT,
        tenant_id: crate::types::TenantId::new(0),
    }
}

fn scan(engine: EngineType, limit: Option<usize>, sort: bool) -> SqlPlan {
    SqlPlan::Scan {
        collection: "src".into(),
        alias: None,
        engine,
        filters: vec![Filter {
            expr: FilterExpr::Comparison {
                field: "g".into(),
                op: nodedb_sql::types::CompareOp::Eq,
                value: SqlValue::Int(1),
            },
        }],
        projection: Vec::new(),
        sort_keys: if sort {
            vec![SortKey {
                expr: SqlExpr::Column {
                    table: None,
                    name: "score".into(),
                },
                ascending: false,
                nulls_first: false,
            }]
        } else {
            Vec::new()
        },
        limit,
        offset: 2,
        distinct: false,
        window_functions: Vec::new(),
        temporal: nodedb_sql::TemporalScope::default(),
    }
}

fn source_of(tasks: &[PhysicalTask]) -> &RowSource {
    match &tasks[0].plan {
        PhysicalPlan::Document(DocumentOp::InsertSelect { source, .. }) => source,
        other => panic!("expected DocumentOp::InsertSelect, got {other:?}"),
    }
}

/// A plain document scan reads page by page, with no row cap: no LIMIT
/// stays `None`. The scan used to stop at 10,000 rows.
#[test]
fn plain_document_scan_lowers_to_document_pages() {
    let source = scan(EngineType::DocumentSchemaless, None, false);
    let tasks = convert_insert_select(
        "dst",
        &source,
        ColumnMaps::PASSTHROUGH,
        TenantId::new(1),
        &ctx(),
    )
    .expect("converts");
    let RowSource::DocumentPages(page) = source_of(&tasks) else {
        panic!("expected a page source");
    };
    assert_eq!(page.collection.as_str(), "src");
    assert_eq!(page.limit, None);
    assert_eq!(page.offset, 2);
    assert!(!page.filters.is_empty(), "the WHERE clause travels");
}

#[test]
fn document_scan_limit_travels_to_the_page_source() {
    let source = scan(EngineType::DocumentStrict, Some(50), false);
    let tasks = convert_insert_select(
        "dst",
        &source,
        ColumnMaps::PASSTHROUGH,
        TenantId::new(1),
        &ctx(),
    )
    .expect("converts");
    let RowSource::DocumentPages(page) = source_of(&tasks) else {
        panic!("expected a page source");
    };
    assert_eq!(page.limit, Some(50));
}

/// An ordered scan needs the whole relation in order, so it reads as a
/// query. It used to be refused.
#[test]
fn sorted_document_scan_lowers_to_a_query_source() {
    let source = scan(EngineType::DocumentSchemaless, Some(2), true);
    let tasks = convert_insert_select(
        "dst",
        &source,
        ColumnMaps::PASSTHROUGH,
        TenantId::new(1),
        &ctx(),
    )
    .expect("converts");
    assert!(matches!(source_of(&tasks), RowSource::Query(_)));
}

/// A key-value source reads as a query through its own engine. It used
/// to be read as a document scan and copied no rows.
#[test]
fn kv_scan_lowers_to_a_query_source() {
    let source = scan(EngineType::KeyValue, None, false);
    let output = [("v".to_string(), "__nodedb_insert_select_0".to_string())];
    let tasks = convert_insert_select(
        "dst",
        &source,
        ColumnMaps {
            stored: &[],
            output: &output,
        },
        TenantId::new(1),
        &ctx(),
    )
    .expect("converts");
    let RowSource::Query(query) = source_of(&tasks) else {
        panic!("expected a query source");
    };
    assert!(
        !query.column_map.is_empty(),
        "the output columns are renamed to the target columns"
    );
    assert!(
        matches!(query.plan.collection(), Some("src")),
        "{:?}",
        query.plan
    );
}

/// `AS OF SYSTEM TIME NULL` reads every version, which a page scan does
/// not return, so it reads as a query.
#[test]
fn all_versions_scan_lowers_to_a_query_source() {
    let mut source = scan(EngineType::DocumentSchemaless, None, false);
    if let SqlPlan::Scan { temporal, .. } = &mut source {
        temporal.system_time = SystemTimeScope::AllVersions;
    }
    let tasks = convert_insert_select(
        "dst",
        &source,
        ColumnMaps::PASSTHROUGH,
        TenantId::new(1),
        &ctx(),
    )
    .expect("converts");
    assert!(matches!(source_of(&tasks), RowSource::Query(_)));
}

/// A copy into its own source reads the whole source before writing, so
/// the paged read never sees the rows the copy inserts.
#[test]
fn self_copy_lowers_to_a_query_source() {
    let source = scan(EngineType::DocumentSchemaless, None, false);
    let tasks = convert_insert_select(
        "src",
        &source,
        ColumnMaps::PASSTHROUGH,
        TenantId::new(1),
        &ctx(),
    )
    .expect("converts");
    assert!(matches!(source_of(&tasks), RowSource::Query(_)));
}

#[test]
fn as_of_scan_carries_its_cut_to_the_page_source() {
    let mut source = scan(EngineType::DocumentSchemaless, None, false);
    if let SqlPlan::Scan { temporal, .. } = &mut source {
        temporal.system_time = SystemTimeScope::AsOf(1_700_000_000_000);
    }
    let tasks = convert_insert_select(
        "dst",
        &source,
        ColumnMaps::PASSTHROUGH,
        TenantId::new(1),
        &ctx(),
    )
    .expect("converts");
    let RowSource::DocumentPages(page) = source_of(&tasks) else {
        panic!("expected a page source");
    };
    assert_eq!(page.system_time, SystemTimeScope::AsOf(1_700_000_000_000));
}

#[test]
fn metadata_allows_null_declared_pk_in_insert_select() {
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::credential::CredentialStore;
    use std::sync::Arc;

    let dir = tempfile::tempdir().expect("tempdir");
    let store =
        CredentialStore::open(&dir.path().join("system.redb")).expect("open credential store");
    let mut dst = StoredCollection::stamped_for_test(0, "dst", "owner");
    dst.declared_primary_key = vec!["id".to_string()];
    store
        .catalog()
        .put_collection(crate::types::DatabaseId::DEFAULT, &dst)
        .expect("put dst collection");

    let mut meta_ctx = ctx();
    meta_ctx.credentials = Some(Arc::new(store));
    meta_ctx.purpose = crate::control::planner::sql_plan_convert::PlanningPurpose::Metadata;

    let source = scan(EngineType::DocumentSchemaless, None, false);
    let stored_map = vec![("id".to_string(), SqlExpr::Literal(SqlValue::Null))];
    let maps = ColumnMaps {
        stored: &stored_map,
        output: &[],
    };
    convert_insert_select("dst", &source, maps, TenantId::new(0), &meta_ctx)
        .expect("Metadata allows NULL PK literal placeholder in INSERT ... SELECT");

    meta_ctx.purpose = crate::control::planner::sql_plan_convert::PlanningPurpose::Execute;
    let err = convert_insert_select("dst", &source, maps, TenantId::new(0), &meta_ctx)
        .expect_err("Execute must still refuse NULL PK literal in INSERT ... SELECT");
    assert!(matches!(
        err,
        crate::Error::RejectedConstraint { ref constraint, .. } if constraint == "not_null"
    ));
}

#[test]
fn computed_projection_with_empty_stored_map_lowers_to_query_source() {
    let source = SqlPlan::Scan {
        collection: "src".into(),
        alias: None,
        engine: EngineType::DocumentSchemaless,
        filters: Vec::new(),
        projection: vec![nodedb_sql::types::Projection::Computed {
            expr: SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "n".into(),
                }),
                op: nodedb_sql::types::BinaryOp::Mul,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(2))),
            },
            alias: "v".into(),
        }],
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: nodedb_sql::TemporalScope::default(),
    };
    let output = [("v".to_string(), "v".to_string())];
    let row_source = super::lower_row_source(
        &source,
        ColumnMaps {
            stored: &[],
            output: &output,
        },
        None,
        TenantId::new(1),
        &ctx(),
    )
    .expect("lowers");
    assert!(
        matches!(row_source, RowSource::Query(_)),
        "computed CTE projection must lower to RowSource::Query, got {row_source:?}"
    );
}
