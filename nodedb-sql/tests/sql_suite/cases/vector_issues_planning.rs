// SPDX-License-Identifier: Apache-2.0

//! Planner regression tests for vector index planning.

use nodedb_sql::planner::cte::inline_cte;
use nodedb_sql::types::{
    CollectionInfo, ColumnInfo, CtePlan, DistanceMetric, EngineType, Projection, SqlDataType,
    SqlExpr, SqlPlan, VectorIndexSpec,
};
use nodedb_sql::{SqlCatalog, SqlCatalogError, SqlError, plan_sql};
use nodedb_types::DatabaseId;

fn column(name: &str, data_type: SqlDataType, is_primary_key: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.into(),
        data_type,
        nullable: !is_primary_key,
        is_primary_key,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

fn schemaless_collection(name: &str, vector_indexes: Vec<VectorIndexSpec>) -> CollectionInfo {
    CollectionInfo {
        name: name.into(),
        engine: EngineType::DocumentSchemaless,
        columns: vec![column("id", SqlDataType::String, true)],
        primary_key: Some("id".into()),
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: true,
        text_indexes: None,
        vector_indexes: Some(vector_indexes),
    }
}

struct VectorCatalog;

impl SqlCatalog for VectorCatalog {
    fn get_collection(
        &self,
        _: DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
        Ok(match name {
            "docs_cos" => Some(schemaless_collection(
                "docs_cos",
                vec![VectorIndexSpec {
                    field: "emb".into(),
                    metric: DistanceMetric::Cosine,
                    dim: 3,
                }],
            )),
            "docs_l2" => Some(schemaless_collection(
                "docs_l2",
                vec![VectorIndexSpec {
                    field: "emb".into(),
                    metric: DistanceMetric::L2,
                    dim: 3,
                }],
            )),
            "docs_unindexed" => Some(schemaless_collection("docs_unindexed", Vec::new())),
            // A collection-level index: no field name.
            "docs_default" => Some(schemaless_collection(
                "docs_default",
                vec![VectorIndexSpec {
                    field: String::new(),
                    metric: DistanceMetric::L2,
                    dim: 3,
                }],
            )),
            "docs_one_vector" => {
                let mut info = schemaless_collection(
                    "docs_one_vector",
                    vec![VectorIndexSpec {
                        field: String::new(),
                        metric: DistanceMetric::L2,
                        dim: 3,
                    }],
                );
                info.columns
                    .push(column("vec", SqlDataType::Vector(3), false));
                Some(info)
            }
            _ => None,
        })
    }

    fn lookup_array(&self, _name: &str) -> Option<nodedb_sql::types::ArrayCatalogView> {
        None
    }

    fn array_exists(&self, _name: &str) -> bool {
        false
    }
}

fn plan(sql: &str) -> SqlPlan {
    let mut plans = plan_sql(sql, &VectorCatalog).unwrap_or_else(|e| panic!("plan {sql}: {e}"));
    assert_eq!(plans.len(), 1, "expected 1 plan for {sql}");
    plans.pop().expect("one plan")
}

#[test]
fn unbounded_order_by_vector_distance_sets_top_k_none_and_limit_sets_some() {
    match plan("SELECT id FROM docs_cos ORDER BY vector_distance(emb, ARRAY[1.0, 0.0, 0.0])") {
        SqlPlan::VectorSearch { top_k, metric, .. } => {
            assert_eq!(top_k, None);
            assert_eq!(metric, Some(DistanceMetric::Cosine));
        }
        other => panic!("expected VectorSearch, got {other:?}"),
    }

    match plan(
        "SELECT id FROM docs_cos ORDER BY vector_distance(emb, ARRAY[1.0, 0.0, 0.0]) LIMIT 25",
    ) {
        SqlPlan::VectorSearch { top_k, metric, .. } => {
            assert_eq!(top_k, Some(25));
            assert_eq!(metric, Some(DistanceMetric::Cosine));
        }
        other => panic!("expected VectorSearch, got {other:?}"),
    }
}

#[test]
fn explicit_metric_operators_override_collection_metric_and_scalar_distance_rewrites() {
    match plan("SELECT id FROM docs_l2 ORDER BY emb <=> ARRAY[1.0, 0.0, 0.0] LIMIT 3") {
        SqlPlan::VectorSearch { metric, top_k, .. } => {
            assert_eq!(metric, Some(DistanceMetric::Cosine));
            assert_eq!(top_k, Some(3));
        }
        other => panic!("expected VectorSearch, got {other:?}"),
    }

    match plan("SELECT id FROM docs_cos ORDER BY emb <#> ARRAY[1.0, 0.0, 0.0] LIMIT 3") {
        SqlPlan::VectorSearch { metric, .. } => {
            assert_eq!(metric, Some(DistanceMetric::InnerProduct));
        }
        other => panic!("expected VectorSearch, got {other:?}"),
    }

    match plan("SELECT id, vector_distance(emb, ARRAY[1.0, 0.0, 0.0]) AS d FROM docs_cos") {
        SqlPlan::Scan { projection, .. } => {
            let rewritten = projection.iter().any(|p| {
                matches!(
                    p,
                    Projection::Computed {
                        alias,
                        expr: SqlExpr::Function { name, args, .. }
                    } if alias == "d"
                        && name == "vector_metric_distance"
                        && args.len() == 3
                )
            });
            assert!(
                rewritten,
                "expected scalar vector_distance to rewrite to vector_metric_distance: {projection:?}"
            );
        }
        other => panic!("expected Scan, got {other:?}"),
    }
}

#[test]
fn unindexed_order_by_falls_back_to_scan_while_explicit_search_errors() {
    match plan(
        "SELECT id FROM docs_unindexed ORDER BY vector_distance(emb, ARRAY[1.0, 0.0, 0.0]) LIMIT 5",
    ) {
        SqlPlan::Scan {
            sort_keys, limit, ..
        } => {
            assert!(!sort_keys.is_empty());
            assert_eq!(limit, Some(5));
        }
        other => panic!("expected Scan fallback, got {other:?}"),
    }

    match plan_sql(
        "SEARCH docs_unindexed USING VECTOR(emb, ARRAY[1.0, 0.0, 0.0], 5)",
        &VectorCatalog,
    ) {
        Err(SqlError::VectorIndexNotFound { collection, column }) => {
            assert_eq!(collection, "docs_unindexed");
            assert_eq!(column, "emb");
        }
        other => panic!("expected VectorIndexNotFound, got {other:?}"),
    }
}

#[test]
fn outer_where_on_vector_search_subquery_does_not_push_before_top_k_cut() {
    let planned = plan(
        "SELECT id FROM \
         (SEARCH docs_cos USING VECTOR(emb, ARRAY[1.0, 0.0, 0.0], 2)) s \
         WHERE s.tag = 'keep'",
    );
    let SqlPlan::Cte(CtePlan { definitions, outer }) = planned else {
        panic!("expected Cte plan for derived SEARCH, got {planned:?}");
    };
    assert_eq!(definitions.len(), 1);
    let inlined = inline_cte(&outer, &definitions[0].0, &definitions[0].1);
    match inlined {
        SqlPlan::Subquery { filters, input, .. } => {
            assert!(!filters.is_empty(), "outer filter must stay on Subquery");
            assert!(matches!(
                *input,
                SqlPlan::VectorSearch {
                    top_k: Some(2),
                    ref filters,
                    ..
                } if filters.is_empty()
            ));
        }
        other => panic!("expected Subquery wrapping VectorSearch, got {other:?}"),
    }
}

#[test]
fn a_collection_level_index_covers_the_default_field_and_the_one_declared_column_only() {
    // The default field is covered.
    match plan("SEARCH docs_default USING VECTOR(embedding, ARRAY[1.0, 0.0, 0.0], 5)") {
        SqlPlan::VectorSearch { field, .. } => assert_eq!(field, "embedding"),
        other => panic!("expected VectorSearch, got {other:?}"),
    }
    // The one declared vector column is covered.
    match plan("SEARCH docs_one_vector USING VECTOR(vec, ARRAY[1.0, 0.0, 0.0], 5)") {
        SqlPlan::VectorSearch { field, .. } => assert_eq!(field, "vec"),
        other => panic!("expected VectorSearch, got {other:?}"),
    }
    // Any other name has no index.
    for (collection, column) in [("docs_default", "other"), ("docs_one_vector", "other")] {
        match plan_sql(
            &format!("SEARCH {collection} USING VECTOR({column}, ARRAY[1.0, 0.0, 0.0], 5)"),
            &VectorCatalog,
        ) {
            Err(SqlError::VectorIndexNotFound {
                collection: c,
                column: f,
            }) => {
                assert_eq!(c, collection);
                assert_eq!(f, column);
            }
            other => panic!("expected VectorIndexNotFound for {column}, got {other:?}"),
        }
    }
}
