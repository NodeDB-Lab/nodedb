// SPDX-License-Identifier: Apache-2.0

//! Detect equality on the primary key → convert Scan to PointGet.

use nodedb_types::DatabaseId;

use crate::catalog::SqlCatalog;
use crate::planner::cp_projection::to_cp_computed;
use crate::types::*;

/// If a Scan has a single equality filter on the collection's primary key,
/// convert it to a PointGet.
///
/// The primary key is resolved from the catalog rather than assumed to be the
/// conventional `id` / `document_id` / `key`: a collection created without an
/// explicit `PRIMARY KEY` gets an auto-generated `_rowid` key, so a filter on a
/// regular `id` column is NOT a point lookup and must stay a scan (routing it
/// to PointGet would resolve a surrogate for the wrong key and return zero
/// rows). A declared key of any name is a point lookup: `WHERE sku = 'p1'`
/// reads the one row keyed `p1`, as `WHERE id = 'p1'` does. When the catalog
/// cannot resolve a primary key (unknown collection), the conventional names
/// apply. A catalog error fails the plan: `RetryableSchemaChanged` must reach
/// the caller.
///
/// A point lookup returns the whole stored row and runs no expression. A
/// computed SELECT item over it becomes [`Projection::CpComputed`]: the
/// Control Plane evaluates it once on the returned row. `SELECT to_jsonb(*)
/// ... WHERE <key> = $1` stays a point lookup that way.
pub fn optimize(plan: SqlPlan, catalog: &dyn SqlCatalog) -> crate::Result<SqlPlan> {
    match plan {
        SqlPlan::Scan {
            ref collection,
            ref alias,
            ref engine,
            ref filters,
            ref projection,
            ref sort_keys,
            ref limit,
            offset,
            distinct,
            ref window_functions,
            ref temporal,
            ..
        } if !filters.is_empty()
            && !temporal.is_temporal()
            && offset == 0
            && *limit != Some(0)
            && window_functions.is_empty()
            && has_point_lookup(engine) =>
        {
            let info = catalog.get_collection(DatabaseId::DEFAULT, collection)?;
            // A composite-key collection carries multiple `is_primary_key`
            // columns; a single-column equality never identifies one row.
            if info
                .as_ref()
                .is_some_and(|i| i.columns.iter().filter(|c| c.is_primary_key).count() > 1)
            {
                return Ok(plan);
            }
            let pk = info.and_then(|info| info.primary_key);
            if filters.len() == 1
                && let Some((key_col, key_val)) = extract_pk_equality(&filters[0], pk.as_deref())
            {
                return Ok(SqlPlan::PointGet {
                    collection: collection.clone(),
                    alias: alias.clone(),
                    engine: *engine,
                    key_column: key_col,
                    key_value: key_val,
                    projection: projection.iter().cloned().map(to_cp_computed).collect(),
                });
            }
            if sort_keys.is_empty()
                && !distinct
                && let Some((key_col, key_val, residual)) =
                    extract_pk_equality_with_residual(filters, pk.as_deref())
            {
                let point = SqlPlan::PointGet {
                    collection: collection.clone(),
                    alias: alias.clone(),
                    engine: *engine,
                    key_column: key_col,
                    key_value: key_val,
                    projection: Vec::new(),
                };
                return Ok(SqlPlan::Subquery {
                    input: Box::new(point),
                    filters: residual,
                    projection: projection.clone(),
                    window_functions: Vec::new(),
                    sort_keys: Vec::new(),
                    offset: 0,
                    distinct: false,
                    limit: *limit,
                });
            }
            if sort_keys.is_empty()
                && !distinct
                && let Some((key_col, values, residual)) =
                    extract_multi_key_pk_with_residual(filters, pk.as_deref())
            {
                const MAX_MULTI_POINT_GET_KEYS: usize = 256;
                if values.is_empty() {
                    return Ok(SqlPlan::Subquery {
                        input: Box::new(SqlPlan::Union {
                            inputs: Vec::new(),
                            distinct: false,
                        }),
                        filters: Vec::new(),
                        projection: projection.clone(),
                        window_functions: Vec::new(),
                        sort_keys: Vec::new(),
                        offset: 0,
                        distinct: false,
                        limit: Some(0),
                    });
                }
                if values.len() == 1 {
                    let point = SqlPlan::PointGet {
                        collection: collection.clone(),
                        alias: alias.clone(),
                        engine: *engine,
                        key_column: key_col,
                        key_value: values[0].clone(),
                        projection: if residual.is_empty() {
                            projection.iter().cloned().map(to_cp_computed).collect()
                        } else {
                            Vec::new()
                        },
                    };
                    if residual.is_empty() {
                        return Ok(point);
                    }
                    return Ok(SqlPlan::Subquery {
                        input: Box::new(point),
                        filters: residual,
                        projection: projection.clone(),
                        window_functions: Vec::new(),
                        sort_keys: Vec::new(),
                        offset: 0,
                        distinct: false,
                        limit: *limit,
                    });
                }
                if values.len() <= MAX_MULTI_POINT_GET_KEYS {
                    let inputs = values
                        .into_iter()
                        .map(|key_value| SqlPlan::PointGet {
                            collection: collection.clone(),
                            alias: alias.clone(),
                            engine: *engine,
                            key_column: key_col.clone(),
                            key_value,
                            projection: Vec::new(),
                        })
                        .collect();
                    return Ok(SqlPlan::Subquery {
                        input: Box::new(SqlPlan::Union {
                            inputs,
                            distinct: false,
                        }),
                        filters: residual,
                        projection: projection.clone(),
                        window_functions: Vec::new(),
                        sort_keys: Vec::new(),
                        offset: 0,
                        distinct: false,
                        limit: *limit,
                    });
                }
            }
            Ok(plan)
        }
        _ => Ok(plan),
    }
}

/// Whether the engine answers a key equality with a point lookup.
///
/// Timeseries and array refuse point lookups in their engine rules. A key
/// equality on them stays a scan.
fn has_point_lookup(engine: &EngineType) -> bool {
    match engine {
        EngineType::DocumentSchemaless
        | EngineType::DocumentStrict
        | EngineType::KeyValue
        | EngineType::Columnar
        | EngineType::Spatial => true,
        EngineType::Timeseries
        | EngineType::Array
        | EngineType::ContinuousAggregate
        | EngineType::StreamingMaterializedView => false,
    }
}

/// Extract a simple equality filter eligible for the point-get rewrite.
///
/// When the catalog resolves the primary key, the candidate column is that
/// key, whatever its name. A regular `id` column on a collection keyed by
/// another column stays a scan: a point lookup would resolve a surrogate for
/// the wrong key and return zero rows. When the catalog resolves no key, the
/// conventional document-key names (`id` / `document_id` / `key`) are the
/// candidates.
fn extract_pk_equality(filter: &Filter, pk: Option<&str>) -> Option<(String, SqlValue)> {
    let (column, value) = match &filter.expr {
        FilterExpr::Comparison {
            field,
            op: CompareOp::Eq,
            value,
        } => (field.as_str(), value),
        FilterExpr::Expr(SqlExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
        }) => match (left.as_ref(), right.as_ref()) {
            (SqlExpr::Column { name, .. }, SqlExpr::Literal(value)) => (name.as_str(), value),
            _ => return None,
        },
        _ => return None,
    };
    if matches!(value, SqlValue::Null) {
        return None;
    }
    key_column_named(column, pk).map(|key| (key, value.clone()))
}

/// Extract a primary-key equality from a conjunction (`id = $1 AND (x = $2)`)
/// and return the remaining filters as residuals so `PointGet` runs beneath a
/// residual filter instead of falling back to a full scan (`#797`).
fn extract_pk_equality_with_residual(
    filters: &[Filter],
    pk: Option<&str>,
) -> Option<(String, SqlValue, Vec<Filter>)> {
    for (idx, filter) in filters.iter().enumerate() {
        if let Some((col, val)) = extract_pk_equality(filter, pk) {
            let mut residual = filters.to_vec();
            residual.remove(idx);
            if !residual.is_empty() {
                return Some((col, val, residual));
            }
            return None;
        }
        if let FilterExpr::Expr(expr) = &filter.expr {
            let mut conjuncts = Vec::new();
            flatten_and_expr(expr, &mut conjuncts);
            if conjuncts.len() < 2 {
                continue;
            }
            for (c_idx, conjunct) in conjuncts.iter().enumerate() {
                let candidate = Filter {
                    expr: FilterExpr::Expr(conjunct.clone()),
                };
                if let Some((col, val)) = extract_pk_equality(&candidate, pk) {
                    let mut residual = filters.to_vec();
                    let rest: Vec<SqlExpr> = conjuncts
                        .iter()
                        .enumerate()
                        .filter(|&(j, _)| j != c_idx)
                        .map(|(_, e)| e.clone())
                        .collect();
                    if let Some(rebuilt) = rebuild_and_expr(rest) {
                        residual[idx] = Filter {
                            expr: FilterExpr::Expr(rebuilt),
                        };
                    } else {
                        residual.remove(idx);
                    }
                    return Some((col, val, residual));
                }
            }
        }
    }
    None
}

fn flatten_and_expr(expr: &SqlExpr, out: &mut Vec<SqlExpr>) {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
        } => {
            flatten_and_expr(left, out);
            flatten_and_expr(right, out);
        }
        other => out.push(other.clone()),
    }
}

fn rebuild_and_expr(mut conjuncts: Vec<SqlExpr>) -> Option<SqlExpr> {
    let last = conjuncts.pop()?;
    Some(
        conjuncts
            .into_iter()
            .rfold(last, |acc, next| SqlExpr::BinaryOp {
                left: Box::new(next),
                op: BinaryOp::And,
                right: Box::new(acc),
            }),
    )
}

/// Extract a multi-key PK equality (`id IN (...)`, `id = ANY(...)`,
/// `id = v1 OR id = v2`) with any sibling conjuncts preserved as residuals.
fn extract_multi_key_pk_with_residual(
    filters: &[Filter],
    pk: Option<&str>,
) -> Option<(String, Vec<SqlValue>, Vec<Filter>)> {
    for (idx, filter) in filters.iter().enumerate() {
        if let Some(mk) = crate::engine_rules::extract_multi_key_equality(&filter.expr)
            && let Some(key_col) = key_column_named(&mk.field, pk)
        {
            let mut residual = filters.to_vec();
            residual.remove(idx);
            return Some((key_col, mk.values, residual));
        }
        if let FilterExpr::Expr(expr) = &filter.expr {
            let mut conjuncts = Vec::new();
            flatten_and_expr(expr, &mut conjuncts);
            if conjuncts.len() < 2 {
                continue;
            }
            for (c_idx, conjunct) in conjuncts.iter().enumerate() {
                if let Some(mk) = crate::engine_rules::extract_from_expr(conjunct)
                    && let Some(key_col) = key_column_named(&mk.field, pk)
                {
                    let mut residual = filters.to_vec();
                    let rest: Vec<SqlExpr> = conjuncts
                        .iter()
                        .enumerate()
                        .filter(|&(j, _)| j != c_idx)
                        .map(|(_, e)| e.clone())
                        .collect();
                    if let Some(rebuilt) = rebuild_and_expr(rest) {
                        residual[idx] = Filter {
                            expr: FilterExpr::Expr(rebuilt),
                        };
                    } else {
                        residual.remove(idx);
                    }
                    return Some((key_col, mk.values, residual));
                }
            }
        }
    }
    None
}

/// The key column `column` names, spelled as the catalog declares it, or
/// `None` when `column` is not the key.
fn key_column_named(column: &str, pk: Option<&str>) -> Option<String> {
    match pk {
        Some(pk) => column.eq_ignore_ascii_case(pk).then(|| pk.to_string()),
        None => {
            let column = column.to_lowercase();
            matches!(column.as_str(), "id" | "document_id" | "key").then_some(column)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::SqlCatalogError;
    use crate::temporal::TemporalScope;

    struct ChangingCatalog;

    impl SqlCatalog for ChangingCatalog {
        fn get_collection(
            &self,
            _: DatabaseId,
            _: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Err(SqlCatalogError::RetryableSchemaChanged {
                descriptor: "collection users".into(),
            })
        }
    }

    fn id_scan() -> SqlPlan {
        SqlPlan::Scan {
            collection: "users".into(),
            alias: None,
            engine: EngineType::DocumentSchemaless,
            filters: vec![Filter {
                expr: FilterExpr::Comparison {
                    field: "id".into(),
                    op: CompareOp::Eq,
                    value: SqlValue::String("u1".into()),
                },
            }],
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: TemporalScope::default(),
        }
    }

    /// A schemaless `users` collection keyed by `id`.
    struct UsersCatalog;

    impl SqlCatalog for UsersCatalog {
        fn get_collection(
            &self,
            _: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Ok((name == "users").then(|| CollectionInfo {
                name: "users".to_string(),
                engine: EngineType::DocumentSchemaless,
                columns: Vec::new(),
                primary_key: Some("id".to_string()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: CollectionInfo::open_schema_for(EngineType::DocumentSchemaless),
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    #[test]
    fn a_computed_item_over_a_key_lookup_is_control_plane_computed() {
        let SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            temporal,
            ..
        } = id_scan()
        else {
            panic!("id_scan is a scan");
        };
        let scan = SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection: vec![Projection::Computed {
                expr: SqlExpr::Function {
                    name: "to_jsonb".into(),
                    args: vec![SqlExpr::Wildcard],
                    distinct: false,
                },
                alias: "document".into(),
            }],
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            temporal,
        };
        match optimize(scan, &UsersCatalog).unwrap() {
            SqlPlan::PointGet { projection, .. } => assert!(matches!(
                projection.as_slice(),
                [Projection::CpComputed {
                    expr: SqlExpr::Function { name, args, .. },
                    alias,
                }] if name == "to_jsonb"
                    && matches!(args.as_slice(), [SqlExpr::Wildcard])
                    && alias == "document"
            )),
            other => panic!("expected a point lookup, got {other:?}"),
        }
    }

    #[test]
    fn a_catalog_error_fails_the_point_get_rewrite() {
        let error = optimize(id_scan(), &ChangingCatalog).unwrap_err();
        assert_eq!(
            error,
            crate::SqlError::from(SqlCatalogError::RetryableSchemaChanged {
                descriptor: "collection users".into(),
            })
        );
    }

    /// A collection keyed by the declared column `Sku`.
    struct SkuCatalog;

    impl SqlCatalog for SkuCatalog {
        fn get_collection(
            &self,
            _: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Ok(Some(CollectionInfo {
                name: name.to_string(),
                engine: EngineType::DocumentSchemaless,
                columns: Vec::new(),
                primary_key: Some("Sku".to_string()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: CollectionInfo::open_schema_for(EngineType::DocumentSchemaless),
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    fn equality_scan(field: &str, engine: EngineType) -> SqlPlan {
        let SqlPlan::Scan {
            collection,
            alias,
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            temporal,
            ..
        } = id_scan()
        else {
            panic!("id_scan is a scan");
        };
        SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters: vec![Filter {
                expr: FilterExpr::Comparison {
                    field: field.into(),
                    op: CompareOp::Eq,
                    value: SqlValue::String("p1".into()),
                },
            }],
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            temporal,
        }
    }

    #[test]
    fn a_declared_key_equality_is_a_point_lookup_on_that_key() {
        match optimize(
            equality_scan("sku", EngineType::DocumentSchemaless),
            &SkuCatalog,
        )
        .unwrap()
        {
            SqlPlan::PointGet {
                key_column,
                key_value,
                ..
            } => {
                assert_eq!(key_column, "Sku", "the catalog spelling names the key");
                assert_eq!(key_value, SqlValue::String("p1".into()));
            }
            other => panic!("expected a point lookup, got {other:?}"),
        }
    }

    #[test]
    fn an_id_column_beside_a_declared_key_stays_a_scan() {
        let plan = optimize(
            equality_scan("id", EngineType::DocumentSchemaless),
            &SkuCatalog,
        )
        .unwrap();
        assert!(matches!(plan, SqlPlan::Scan { .. }), "{plan:?}");
    }

    struct CompositeKeyCatalog;

    impl SqlCatalog for CompositeKeyCatalog {
        fn get_collection(
            &self,
            _: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            let key_col = |col_name: &str| ColumnInfo {
                name: col_name.to_string(),
                data_type: SqlDataType::String,
                nullable: false,
                is_primary_key: true,
                default: None,
                raw_type: None,
                int_width: None,
                float_width: None,
            };
            Ok(Some(CollectionInfo {
                name: name.to_string(),
                engine: EngineType::Columnar,
                columns: vec![key_col("region"), key_col("id")],
                primary_key: None,
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Columnar,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: CollectionInfo::open_schema_for(EngineType::Columnar),
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    #[test]
    fn a_composite_key_part_equality_stays_a_scan() {
        let plan = optimize(
            equality_scan("id", EngineType::Columnar),
            &CompositeKeyCatalog,
        )
        .unwrap();
        assert!(matches!(plan, SqlPlan::Scan { .. }), "{plan:?}");
    }

    #[test]
    fn a_key_equality_on_an_engine_without_point_lookups_stays_a_scan() {
        for engine in [EngineType::Timeseries, EngineType::Array] {
            let plan = optimize(equality_scan("sku", engine), &SkuCatalog).unwrap();
            assert!(matches!(plan, SqlPlan::Scan { .. }), "{plan:?}");
        }
    }

    #[test]
    fn pk_equality_with_null_literal_stays_a_scan() {
        let SqlPlan::Scan {
            collection,
            alias,
            engine,
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            temporal,
            ..
        } = id_scan()
        else {
            panic!("id_scan is a scan");
        };
        let scan = SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters: vec![Filter {
                expr: FilterExpr::Comparison {
                    field: "id".into(),
                    op: CompareOp::Eq,
                    value: SqlValue::Null,
                },
            }],
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            temporal,
        };
        let plan = optimize(scan, &UsersCatalog).unwrap();
        assert!(matches!(plan, SqlPlan::Scan { .. }), "{plan:?}");
    }

    #[test]
    fn positive_offset_stays_a_scan() {
        let SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            sort_keys,
            limit,
            distinct,
            window_functions,
            temporal,
            ..
        } = id_scan()
        else {
            panic!("id_scan is a scan");
        };
        let scan = SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            sort_keys,
            limit,
            offset: 1,
            distinct,
            window_functions,
            temporal,
        };
        let plan = optimize(scan, &UsersCatalog).unwrap();
        assert!(matches!(plan, SqlPlan::Scan { offset: 1, .. }), "{plan:?}");
    }

    #[test]
    fn limit_zero_stays_a_scan() {
        let SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            sort_keys,
            offset,
            distinct,
            window_functions,
            temporal,
            ..
        } = id_scan()
        else {
            panic!("id_scan is a scan");
        };
        let scan = SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            sort_keys,
            limit: Some(0),
            offset,
            distinct,
            window_functions,
            temporal,
        };
        let plan = optimize(scan, &UsersCatalog).unwrap();
        assert!(
            matches!(plan, SqlPlan::Scan { limit: Some(0), .. }),
            "{plan:?}"
        );
    }

    #[test]
    fn window_functions_stay_a_scan() {
        let SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            temporal,
            ..
        } = id_scan()
        else {
            panic!("id_scan is a scan");
        };
        let scan = SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions: vec![WindowSpec {
                function: "row_number".into(),
                args: Vec::new(),
                partition_by: Vec::new(),
                order_by: Vec::new(),
                alias: "rn".into(),
                frame: Default::default(),
            }],
            temporal,
        };
        let plan = optimize(scan, &UsersCatalog).unwrap();
        assert!(
            matches!(plan, SqlPlan::Scan { ref window_functions, .. } if window_functions.len() == 1),
            "{plan:?}"
        );
    }

    #[test]
    fn limit_one_with_zero_offset_and_no_windows_uses_point_get() {
        let SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            sort_keys,
            distinct,
            window_functions,
            temporal,
            ..
        } = id_scan()
        else {
            panic!("id_scan is a scan");
        };
        let scan = SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            sort_keys,
            limit: Some(1),
            offset: 0,
            distinct,
            window_functions,
            temporal,
        };
        let plan = optimize(scan, &UsersCatalog).unwrap();
        assert!(matches!(plan, SqlPlan::PointGet { .. }), "{plan:?}");
    }
}
