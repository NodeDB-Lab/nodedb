// SPDX-License-Identifier: Apache-2.0

//! INSERT planning.

use sqlparser::ast;

use super::super::dml_helpers::{
    KvInsertParams, VectorPrimaryInsertParams, append_omitted_defaults_to_column_map,
    append_omitted_defaults_to_query, bind_insert_select_columns, build_kv_insert_plan,
    build_vector_primary_insert_plan, expand_insert_select_stars, expand_single_table_select_star,
    insert_select_targets, is_vector_primary, name_insert_select_outputs,
    refuse_row_arity_mismatch, refuse_vector_primary_shape, resolve_insert_columns,
};
use super::target::{
    OnConflict, classify_on_conflict, column_schema, insert_columns, resolve_target, target_scope,
    typed_rows, values_rows,
};
use super::upsert::plan_upsert_with_on_conflict;
use crate::engine_rules::{self, InsertParams, InsertSelectParams};
use crate::error::{Result, SqlError};
use crate::types::*;

/// Plan an INSERT statement.
pub fn plan_insert(
    ins: &ast::Insert,
    catalog: &dyn SqlCatalog,
    functions: &crate::functions::registry::FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Vec<SqlPlan>> {
    let plans = plan_insert_rows(ins, catalog, functions, temporal)?;
    let alias = ins
        .table_alias
        .as_ref()
        .map(|alias| crate::reserved::check_ast_identifier(&alias.alias))
        .transpose()?;
    crate::planner::returning::attach_returning(
        plans,
        ins.returning.as_deref(),
        alias.as_deref(),
        catalog,
    )
}

fn plan_insert_rows(
    ins: &ast::Insert,
    catalog: &dyn SqlCatalog,
    functions: &crate::functions::registry::FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Vec<SqlPlan>> {
    let (table_name, info) = resolve_target(ins, "INSERT", catalog)?;
    let target_scope = target_scope(&table_name, &info)?;

    // A temporal clause on `INSERT ... SELECT` scopes the source read. Any
    // other INSERT has no read for it to scope.
    let select_source = ins
        .source
        .as_ref()
        .is_some_and(|source| matches!(&*source.body, ast::SetExpr::Select(_)));
    if !select_source {
        crate::valid_time::refuse_temporal_clause("INSERT", &table_name, temporal)?;
    }

    // `INSERT ... ON CONFLICT DO UPDATE SET` reroutes to the upsert path
    // with the assignments carried through. `DO NOTHING` stays on the
    // INSERT path with `if_absent=true`.
    let if_absent = match classify_on_conflict(
        ins,
        &target_scope,
        &info.columns,
        info.primary_key.as_deref(),
        catalog,
    )? {
        OnConflict::None => false,
        OnConflict::DoNothing => true,
        OnConflict::DoUpdate { updates, volatile } => {
            return plan_upsert_with_on_conflict(ins, catalog, updates, volatile);
        }
    };

    // The Data Plane decides a skip by the primary key of the stored row. A
    // columnar-family collection with no key has none to compare.
    if if_absent
        && matches!(info.engine, EngineType::Columnar | EngineType::Spatial)
        && info.primary_key.is_none()
        && !info.columns.iter().any(|c| c.is_primary_key)
    {
        return Err(SqlError::FeatureNotSupported {
            detail: format!(
                "INSERT ... ON CONFLICT DO NOTHING is not supported on collection \
                 '{table_name}' without a primary key"
            ),
        });
    }

    let columns = insert_columns(&ins.columns, &target_scope)?;

    // Check for INSERT...SELECT.
    if let Some(source) = &ins.source
        && let ast::SetExpr::Select(select) = &*source.body
    {
        // The copy plan carries no conflict rule.
        if if_absent {
            return Err(SqlError::FeatureNotSupported {
                detail: "INSERT ... SELECT ... ON CONFLICT DO NOTHING is not supported".into(),
            });
        }
        return plan_insert_select(
            InsertSelectTarget {
                table_name,
                info: &info,
                columns: &columns,
            },
            source,
            select,
            catalog,
            functions,
            temporal,
        );
    }

    let rows_ast = values_rows(ins, "INSERT")?;
    refuse_row_arity_mismatch(&table_name, &columns, &rows_ast)?;

    // KV engine: key and value are fundamentally separate — handle directly.
    // Positional column binding (below) does not apply here: the KV path
    // matches columns by name against `pk_col`/`"key"`/`"ttl"`, which is
    // orthogonal to declared column order.
    if info.engine == EngineType::KeyValue {
        for column in &columns {
            crate::valid_time::refuse_valid_column(
                &table_name,
                crate::valid_time::KV_WRITE,
                column,
            )?;
        }
        let intent = if if_absent {
            KvInsertIntent::InsertIfAbsent
        } else {
            KvInsertIntent::Insert
        };
        return build_kv_insert_plan(KvInsertParams {
            collection: table_name,
            columns: &columns,
            rows_ast: &rows_ast,
            intent,
            on_conflict_updates: Vec::new(),
            on_conflict_volatile: false,
            pk_col: info.primary_key.as_deref(),
            declared_columns: &info.columns,
            catalog,
        });
    }

    // Positional INSERT (no column list): bind values to the collection's
    // declared column order so named projections/predicates can find them.
    // No-op for named inserts and schemaless collections.
    let columns = resolve_insert_columns(columns, &info, &rows_ast)?;

    // One typing pass for every remaining engine: defaults materialized,
    // then every cell coerced and range-checked against its declared type.
    let typed = typed_rows(&info, &columns, &rows_ast, catalog)?;

    // Vector-primary collection: bypass document encoding. The row's
    // existence intent travels with the plan, as it does for KV.
    if is_vector_primary(&info)
        && let Some(ref vpc) = info.vector_primary
    {
        crate::valid_time::refuse_row_intervals(
            &table_name,
            crate::valid_time::VECTOR_PRIMARY_WRITE,
            &typed.valid_time,
        )?;
        let intent = if if_absent {
            VectorPrimaryInsertIntent::InsertIfAbsent
        } else {
            VectorPrimaryInsertIntent::Insert
        };
        return build_vector_primary_insert_plan(VectorPrimaryInsertParams {
            collection: &table_name,
            vpc,
            rows: typed.rows,
            volatile_defaults: typed.volatile_defaults,
            intent,
            on_conflict_updates: Vec::new(),
            primary_key: info.primary_key.clone(),
            describing: catalog.is_describing(),
        });
    }

    // All other engines: delegate to engine rules.
    let column_schema = column_schema(&info);
    let rules = engine_rules::resolve_engine_rules(info.engine);
    rules.plan_insert(InsertParams {
        collection: table_name,
        columns,
        rows: typed.rows,
        valid_time: typed.valid_time,
        volatile_defaults: typed.volatile_defaults,
        if_absent,
        column_schema,
        primary_key: info.primary_key.clone(),
    })
}

/// The target side of an `INSERT ... SELECT`.
struct InsertSelectTarget<'a> {
    table_name: String,
    info: &'a CollectionInfo,
    /// The explicit target column list, empty when the statement gives none.
    columns: &'a [String],
}

/// Plan an `INSERT ... SELECT`.
///
/// The source SELECT plans as an ordinary query, with every output column
/// named so the copy can pair it with its target column. The target engine
/// decides through `EngineRules::plan_insert_select` whether it accepts the
/// copy. A vector-primary target is refused: the copy writes document
/// bodies, which its vector index never reads.
fn plan_insert_select(
    target: InsertSelectTarget<'_>,
    source: &ast::Query,
    select: &ast::Select,
    catalog: &dyn SqlCatalog,
    functions: &crate::functions::registry::FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Vec<SqlPlan>> {
    refuse_vector_primary_shape(target.info, "INSERT ... SELECT")?;
    let expanded = expand_insert_select_stars(source, select, catalog, functions, temporal)?;
    let (source, select) = match &expanded {
        Some((q, s)) => (q, s),
        None => (source, select),
    };
    let expanded_single = if expanded.is_none() {
        expand_single_table_select_star(source, select, target.info, catalog, functions, temporal)?
    } else {
        None
    };
    let (source, select) = match &expanded_single {
        Some((q, s)) => (q, s),
        None => (source, select),
    };
    let names = insert_select_targets(target.columns, select, target.info)?;
    // Each copied row takes its interval from data read at run time, which
    // the plan cannot carry as a typed interval.
    for column in &names {
        crate::valid_time::check_write_column(&target.table_name, target.info.bitemporal, column)?;
        crate::valid_time::refuse_valid_column(&target.table_name, "INSERT ... SELECT", column)?;
    }
    let (mut named_source, mut source_columns) = name_insert_select_outputs(source, &names)?;
    append_omitted_defaults_to_query(&mut named_source, &names, &mut source_columns, target.info)?;
    let source_plan =
        super::super::select::plan_query(&named_source, catalog, functions, temporal)?;
    // A plain document scan is read as stored rows, so each target column
    // is bound as an expression over the stored row as well.
    let mut column_map = match &source_plan {
        SqlPlan::Scan {
            engine: EngineType::DocumentSchemaless | EngineType::DocumentStrict,
            ..
        } => bind_insert_select_columns(catalog, functions, temporal, &names, select)?,
        _ => Vec::new(),
    };
    append_omitted_defaults_to_column_map(&names, &mut column_map, target.info, catalog)?;
    engine_rules::resolve_engine_rules(target.info.engine).plan_insert_select(InsertSelectParams {
        collection: target.table_name,
        source: Box::new(source_plan),
        column_map,
        source_columns,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{SqlCatalog, SqlCatalogError};
    use crate::parser::statement::parse_sql;
    use nodedb_types::columnar::IntWidth;
    use nodedb_types::datetime::NdbDateTime;

    fn column(name: &str, data_type: SqlDataType, default: Option<&str>) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: true,
            is_primary_key: false,
            default: default.map(str::to_string),
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn collection(engine: EngineType, columns: Vec<ColumnInfo>) -> CollectionInfo {
        let primary_key = columns
            .iter()
            .find(|c| c.is_primary_key)
            .map(|c| c.name.clone());
        CollectionInfo {
            name: "t".into(),
            engine,
            columns,
            primary_key,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(engine),
            text_indexes: None,
            vector_indexes: None,
        }
    }

    /// A catalog with one collection named `t`.
    struct OneCollection(CollectionInfo);

    impl SqlCatalog for OneCollection {
        fn get_collection(
            &self,
            _: nodedb_types::DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Ok((name == "t").then(|| self.0.clone()))
        }
    }

    fn plan(sql: &str, catalog: &dyn SqlCatalog) -> Result<SqlPlan> {
        let statements = parse_sql(sql)?;
        let sqlparser::ast::Statement::Insert(ins) = &statements[0] else {
            panic!("expected an INSERT statement");
        };
        let mut plans = plan_insert(
            ins,
            catalog,
            &crate::functions::registry::FunctionRegistry::new(),
            crate::TemporalScope::default(),
        )?;
        Ok(plans.remove(0))
    }

    /// `2020-03-05T10:00:00Z` as microseconds since the Unix epoch.
    const EARLY_MICROS: i64 = 1_583_402_400_000_000;

    fn cell<'a>(row: &'a [(String, SqlValue)], name: &str) -> &'a SqlValue {
        &row.iter()
            .find(|(n, _)| n == name)
            .unwrap_or_else(|| panic!("row carries {name}"))
            .1
    }

    /// A numeric DEFAULT on a TIMESTAMP column is materialized, then coerced
    /// like a supplied literal: the plan carries the typed instant.
    #[test]
    fn a_numeric_timestamp_default_is_materialized_then_coerced() {
        let mut id = column("id", SqlDataType::String, None);
        id.is_primary_key = true;
        let catalog = OneCollection(collection(
            EngineType::DocumentSchemaless,
            vec![
                id,
                column("at", SqlDataType::Timestamp, Some("1583402400000")),
            ],
        ));
        let plan = plan("INSERT INTO t (id) VALUES ('r1')", &catalog).expect("plans");
        let SqlPlan::Insert(InsertPlan {
            rows,
            volatile_defaults,
            ..
        }) = plan
        else {
            panic!("expected SqlPlan::Insert, got {plan:?}");
        };
        assert!(!volatile_defaults, "a literal DEFAULT is not volatile");
        assert_eq!(
            cell(&rows[0], "at"),
            &SqlValue::Timestamp(NdbDateTime::from_micros(EARLY_MICROS))
        );
    }

    /// A DEFAULT the column cannot hold is refused at the insert, naming the
    /// column, exactly as the same literal in VALUES is.
    #[test]
    fn a_default_out_of_declared_range_is_refused() {
        let mut id = column("id", SqlDataType::String, None);
        id.is_primary_key = true;
        let mut small = column("s", SqlDataType::Int64, Some("999999"));
        small.int_width = Some(IntWidth::I16);
        let catalog = OneCollection(collection(EngineType::DocumentStrict, vec![id, small]));
        let err = plan("INSERT INTO t (id) VALUES ('r1')", &catalog)
            .expect_err("DEFAULT 999999 does not fit SMALLINT");
        assert!(
            matches!(err, crate::SqlError::IntegerOutOfRange { ref column, .. } if column == "s"),
            "{err}"
        );
    }

    /// A timeseries plan carries the declared default of an omitted column
    /// in its rows, the TIME_KEY column included.
    #[test]
    fn a_timeseries_plan_carries_defaults_in_its_rows() {
        let catalog = OneCollection(collection(
            EngineType::Timeseries,
            vec![
                column("at", SqlDataType::Timestamp, Some("1583402400000")),
                column("host", SqlDataType::String, Some("'h0'")),
                column("v", SqlDataType::Float64, None),
            ],
        ));
        let plan = plan("INSERT INTO t (v) VALUES (1.0)", &catalog).expect("plans");
        let SqlPlan::TimeseriesIngest(TimeseriesIngestPlan {
            rows,
            volatile_defaults,
            ..
        }) = plan
        else {
            panic!("expected SqlPlan::TimeseriesIngest, got {plan:?}");
        };
        assert!(!volatile_defaults);
        assert_eq!(
            cell(&rows[0], "at"),
            &SqlValue::Timestamp(NdbDateTime::from_micros(EARLY_MICROS))
        );
        assert_eq!(cell(&rows[0], "host"), &SqlValue::String("h0".into()));
        assert_eq!(cell(&rows[0], "v"), &SqlValue::Float(1.0));
    }

    /// A catalog with a target `t` and a source `s`.
    struct TwoCollections {
        target: CollectionInfo,
        source: CollectionInfo,
    }

    impl SqlCatalog for TwoCollections {
        fn get_collection(
            &self,
            _: nodedb_types::DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Ok(match name {
                "t" => Some(self.target.clone()),
                "s" => Some(self.source.clone()),
                _ => None,
            })
        }
    }

    fn copy_catalog(target: EngineType, source: EngineType) -> TwoCollections {
        let mut id = column("id", SqlDataType::String, None);
        id.is_primary_key = true;
        let columns = vec![id, column("v", SqlDataType::String, None)];
        let mut source = collection(source, columns.clone());
        source.name = "s".into();
        TwoCollections {
            target: collection(target, columns),
            source,
        }
    }

    fn source_columns(plan: &SqlPlan) -> &[(String, String)] {
        let SqlPlan::InsertSelect { source_columns, .. } = plan else {
            panic!("expected SqlPlan::InsertSelect, got {plan:?}");
        };
        source_columns
    }

    /// Every unaliased SELECT-list item gets an output name the copy reads
    /// back, paired with its target column. A document scan source also
    /// binds each target column over the stored row.
    #[test]
    fn insert_select_names_every_output_column() {
        let catalog = copy_catalog(
            EngineType::DocumentSchemaless,
            EngineType::DocumentSchemaless,
        );
        let plan = plan("INSERT INTO t (id, v) SELECT id, v FROM s", &catalog).expect("plans");
        assert_eq!(
            source_columns(&plan),
            [
                ("id".to_string(), "__nodedb_insert_select_0".to_string()),
                ("v".to_string(), "__nodedb_insert_select_1".to_string()),
            ]
        );
        let SqlPlan::InsertSelect { column_map, .. } = &plan else {
            unreachable!()
        };
        assert_eq!(column_map.len(), 2);
    }

    /// An aliased item keeps its alias, so an ORDER BY over the alias keeps
    /// its meaning.
    #[test]
    fn insert_select_keeps_a_user_alias() {
        let catalog = copy_catalog(
            EngineType::DocumentSchemaless,
            EngineType::DocumentSchemaless,
        );
        let plan = plan(
            "INSERT INTO t (id, v) SELECT id, v AS score FROM s ORDER BY score",
            &catalog,
        )
        .expect("plans");
        assert_eq!(
            source_columns(&plan)[1],
            ("v".to_string(), "score".to_string())
        );
    }

    #[test]
    fn insert_select_with_a_repeated_alias_is_refused() {
        let catalog = copy_catalog(
            EngineType::DocumentSchemaless,
            EngineType::DocumentSchemaless,
        );
        let err = plan(
            "INSERT INTO t (id, v) SELECT id AS x, v AS x FROM s",
            &catalog,
        )
        .expect_err("two outputs named x");
        assert!(matches!(err, crate::SqlError::Unsupported { .. }), "{err}");
    }

    /// A key-value source plans as a query: no stored-row binding, only the
    /// output pairing.
    #[test]
    fn insert_select_from_a_kv_source_pairs_outputs_only() {
        let catalog = copy_catalog(EngineType::DocumentSchemaless, EngineType::KeyValue);
        let plan = plan("INSERT INTO t (id, v) SELECT id, v FROM s", &catalog).expect("plans");
        let SqlPlan::InsertSelect {
            column_map,
            source_columns,
            ..
        } = &plan
        else {
            panic!("expected SqlPlan::InsertSelect, got {plan:?}");
        };
        assert!(column_map.is_empty());
        assert_eq!(source_columns.len(), 2);
    }

    /// The target engine refuses at plan time, before any row is read.
    #[test]
    fn insert_select_into_a_non_document_target_is_refused() {
        for engine in [
            EngineType::KeyValue,
            EngineType::Columnar,
            EngineType::Spatial,
            EngineType::Timeseries,
        ] {
            let catalog = copy_catalog(engine, EngineType::DocumentSchemaless);
            let err = plan("INSERT INTO t (id, v) SELECT id, v FROM s", &catalog)
                .expect_err("a non-document target refuses the copy");
            assert!(
                matches!(err, crate::SqlError::Unsupported { .. }),
                "{engine:?}: {err}"
            );
        }
    }

    /// A vector-primary target is refused: the copy writes document bodies
    /// its vector index never reads.
    #[test]
    fn insert_select_into_a_vector_primary_target_is_refused() {
        let mut catalog = copy_catalog(
            EngineType::DocumentSchemaless,
            EngineType::DocumentSchemaless,
        );
        catalog.target.primary = nodedb_types::PrimaryEngine::Vector;
        catalog.target.vector_primary = Some(nodedb_types::VectorPrimaryConfig::default());
        let err = plan("INSERT INTO t (id, v) SELECT id, v FROM s", &catalog)
            .expect_err("a vector-primary target refuses the copy");
        assert!(
            matches!(err, crate::SqlError::Unsupported { ref detail } if detail.contains("vector-primary")),
            "{err}"
        );
    }

    /// A volatile DEFAULT marks the plan so the plan cache never replays it.
    #[test]
    fn a_volatile_default_marks_the_plan() {
        let mut id = column("id", SqlDataType::String, Some("UUID_V7"));
        id.is_primary_key = true;
        let catalog = OneCollection(collection(
            EngineType::DocumentStrict,
            vec![id, column("n", SqlDataType::Int64, None)],
        ));
        let plan = plan("INSERT INTO t (n) VALUES (1)", &catalog).expect("plans");
        assert!(
            !plan.cache_eligibility().is_cacheable(),
            "a plan carrying a volatile DEFAULT is never cached"
        );
    }

    fn refusal_detail(sql: &str, catalog: &dyn SqlCatalog) -> String {
        match plan(sql, catalog) {
            Err(SqlError::FeatureNotSupported { detail }) => detail,
            other => panic!("expected FeatureNotSupported for {sql}, got {other:?}"),
        }
    }

    #[test]
    fn do_nothing_on_a_timeseries_collection_is_refused() {
        let catalog = OneCollection(collection(
            EngineType::Timeseries,
            vec![
                column("ts", SqlDataType::Timestamp, None),
                column("v", SqlDataType::Int64, None),
            ],
        ));
        assert_eq!(
            refusal_detail(
                "INSERT INTO t (ts, v) VALUES (1, 2) ON CONFLICT DO NOTHING",
                &catalog
            ),
            "INSERT ... ON CONFLICT DO NOTHING is not supported on timeseries collections \
             (append-only)"
        );
    }

    #[test]
    fn do_nothing_on_an_insert_select_is_refused() {
        let mut id = column("id", SqlDataType::String, None);
        id.is_primary_key = true;
        let catalog = OneCollection(collection(
            EngineType::DocumentSchemaless,
            vec![id, column("v", SqlDataType::Int64, None)],
        ));
        assert_eq!(
            refusal_detail(
                "INSERT INTO t (id, v) SELECT id, v FROM t ON CONFLICT DO NOTHING",
                &catalog
            ),
            "INSERT ... SELECT ... ON CONFLICT DO NOTHING is not supported"
        );
    }

    #[test]
    fn do_nothing_on_a_keyless_columnar_family_collection_is_refused() {
        for engine in [EngineType::Columnar, EngineType::Spatial] {
            let catalog = OneCollection(collection(
                engine,
                vec![column("a", SqlDataType::Int64, None)],
            ));
            assert_eq!(
                refusal_detail(
                    "INSERT INTO t (a) VALUES (1) ON CONFLICT DO NOTHING",
                    &catalog
                ),
                "INSERT ... ON CONFLICT DO NOTHING is not supported on collection 't' \
                 without a primary key",
                "{engine:?}"
            );
        }
    }

    #[test]
    fn do_nothing_on_a_keyed_columnar_collection_skips_by_key() {
        let mut id = column("id", SqlDataType::Int64, None);
        id.is_primary_key = true;
        let catalog = OneCollection(collection(EngineType::Columnar, vec![id]));
        let plan = plan(
            "INSERT INTO t (id) VALUES (1) ON CONFLICT DO NOTHING",
            &catalog,
        )
        .expect("a keyed columnar collection plans");
        let SqlPlan::Insert(insert) = plan else {
            panic!("expected Insert, got {plan:?}");
        };
        assert!(insert.if_absent);
    }
}

#[cfg(test)]
mod valid_time_tests {
    use crate::types::*;
    use crate::valid_time::ValidTimeWriteError as Fault;
    use crate::valid_time::test_catalog::{Catalog, collection, one, plan, refusal};

    /// `2024-01-15T00:00:00Z` in milliseconds since the Unix epoch.
    const JAN_15_MS: i64 = 1_705_276_800_000;

    type Rows = Vec<Vec<(String, SqlValue)>>;

    fn insert_parts(plan: SqlPlan) -> (Rows, Vec<Option<ValidInterval>>) {
        match plan {
            SqlPlan::Insert(InsertPlan {
                rows, valid_time, ..
            }) => (rows, valid_time),
            other => panic!("expected SqlPlan::Insert, got {other:?}"),
        }
    }

    fn holds_valid_column(row: &[(String, SqlValue)]) -> bool {
        row.iter().any(|(name, _)| name.starts_with("_ts_valid"))
    }

    #[test]
    fn a_single_row_insert_moves_the_pair_onto_the_plan() {
        let catalog = one(EngineType::Columnar, true);
        let (rows, valid_time) = insert_parts(
            plan(
                "INSERT INTO t (id, v, _ts_valid_from, _ts_valid_until) VALUES (1, 2, 10, 20)",
                &catalog,
            )
            .expect("plans"),
        );
        assert_eq!(
            valid_time,
            [Some(ValidInterval {
                from_ms: 10,
                until_ms: Some(20)
            })]
        );
        assert!(!holds_valid_column(&rows[0]), "{rows:?}");
        assert_eq!(rows[0].len(), 2);
    }

    /// Each row coerces its own bounds: a BIGINT, a TIMESTAMP literal, an
    /// ISO-8601 string, or none at all.
    #[test]
    fn a_multi_row_insert_carries_one_interval_per_row() {
        let catalog = one(EngineType::Columnar, true);
        let (rows, valid_time) = insert_parts(
            plan(
                "INSERT INTO t (id, v, _ts_valid_from) VALUES \
                 (1, 1, 5), \
                 (2, 2, TIMESTAMP '2024-01-15 00:00:00'), \
                 (3, 3, '2024-01-15T00:00:00Z')",
                &catalog,
            )
            .expect("plans"),
        );
        let open = |from_ms| {
            Some(ValidInterval {
                from_ms,
                until_ms: None,
            })
        };
        assert_eq!(valid_time, [open(5), open(JAN_15_MS), open(JAN_15_MS)]);
        assert!(rows.iter().all(|row| !holds_valid_column(row)), "{rows:?}");

        let (_, valid_time) = insert_parts(
            plan("INSERT INTO t (id, v) VALUES (1, 1), (2, 2)", &catalog).expect("plans"),
        );
        assert_eq!(valid_time, [None, None], "no interval given is `None`");
    }

    #[test]
    fn a_timeseries_insert_carries_the_interval() {
        let catalog = one(EngineType::Timeseries, true);
        let plan = plan(
            "INSERT INTO t (ts, v, _ts_valid_from, _ts_valid_until) \
             VALUES ('2024-01-15T00:00:00Z', 1, 10, 20)",
            &catalog,
        )
        .expect("plans");
        let SqlPlan::TimeseriesIngest(TimeseriesIngestPlan {
            rows, valid_time, ..
        }) = plan
        else {
            panic!("expected SqlPlan::TimeseriesIngest, got {plan:?}");
        };
        assert_eq!(
            valid_time,
            [Some(ValidInterval {
                from_ms: 10,
                until_ms: Some(20)
            })]
        );
        assert!(!holds_valid_column(&rows[0]), "{rows:?}");
    }

    #[test]
    fn a_write_naming_the_system_column_is_refused() {
        for bitemporal in [false, true] {
            let catalog = one(EngineType::DocumentSchemaless, bitemporal);
            let fault = refusal("INSERT INTO t (id, _ts_system) VALUES (1, 5)", &catalog);
            assert!(
                matches!(fault, Fault::SystemColumn { ref collection } if collection == "t"),
                "{fault}"
            );
        }
    }

    #[test]
    fn a_valid_column_on_a_collection_without_valid_time_is_refused() {
        let catalog = one(EngineType::Columnar, false);
        let fault = refusal(
            "INSERT INTO t (id, v, _ts_valid_from) VALUES (1, 1, 5)",
            &catalog,
        );
        assert!(
            matches!(fault, Fault::NotBitemporal { ref column, .. } if column == "_ts_valid_from"),
            "{fault}"
        );
    }

    #[test]
    fn until_without_from_on_insert_is_refused() {
        let catalog = one(EngineType::Columnar, true);
        let fault = refusal(
            "INSERT INTO t (id, v, _ts_valid_until) VALUES (1, 1, 5)",
            &catalog,
        );
        assert!(matches!(fault, Fault::UntilWithoutFrom { .. }), "{fault}");
    }

    #[test]
    fn an_empty_interval_is_refused() {
        let catalog = one(EngineType::Columnar, true);
        for (from, until) in [(5, 5), (6, 5)] {
            let fault = refusal(
                &format!(
                    "INSERT INTO t (id, v, _ts_valid_from, _ts_valid_until) \
                     VALUES (1, 1, {from}, {until})"
                ),
                &catalog,
            );
            assert!(matches!(fault, Fault::EmptyInterval { .. }), "{fault}");
        }
    }

    #[test]
    fn a_value_that_is_not_a_time_is_refused() {
        let catalog = one(EngineType::Columnar, true);
        for value in ["NULL", "1.5", "true"] {
            let fault = refusal(
                &format!("INSERT INTO t (id, v, _ts_valid_from) VALUES (1, 1, {value})"),
                &catalog,
            );
            assert!(
                matches!(fault, Fault::NotATime { ref column, .. } if column == "_ts_valid_from"),
                "{value}: {fault}"
            );
        }
        let fault = refusal(
            "INSERT INTO t (id, v, _ts_valid_from) VALUES (1, 1, 'tomorrow')",
            &catalog,
        );
        assert!(matches!(fault, Fault::BadTimeString { .. }), "{fault}");
    }

    /// A bitemporal document insert carries each row's interval on its plan,
    /// and the row body holds no valid-time column.
    #[test]
    fn a_bitemporal_document_insert_carries_the_interval() {
        for engine in [EngineType::DocumentSchemaless, EngineType::DocumentStrict] {
            let catalog = one(engine, true);
            let (rows, valid_time) = insert_parts(
                plan(
                    "INSERT INTO t (id, v, _ts_valid_from, _ts_valid_until) \
                     VALUES (1, 1, 5, 9)",
                    &catalog,
                )
                .expect("plans"),
            );
            assert_eq!(
                valid_time,
                [Some(ValidInterval {
                    from_ms: 5,
                    until_ms: Some(9)
                })],
                "{engine:?}"
            );
            assert!(!holds_valid_column(&rows[0]), "{engine:?}: {rows:?}");
        }
    }

    /// A document collection that is not bitemporal refuses the columns.
    #[test]
    fn a_document_write_without_valid_time_refuses_the_columns() {
        for engine in [EngineType::DocumentSchemaless, EngineType::DocumentStrict] {
            let catalog = one(engine, false);
            let fault = refusal(
                "INSERT INTO t (id, v, _ts_valid_from) VALUES (1, 1, 5)",
                &catalog,
            );
            assert!(
                matches!(fault, Fault::NotBitemporal { ref column, .. } if column == "_ts_valid_from"),
                "{engine:?}: {fault}"
            );
        }
    }

    #[test]
    fn a_temporal_clause_on_insert_values_is_refused() {
        let catalog = one(EngineType::Columnar, true);
        for clause in ["FOR SYSTEM_TIME AS OF 5", "AS OF VALID TIME 5"] {
            let fault = refusal(
                &format!("INSERT INTO t (id, v) VALUES (1, 1) {clause}"),
                &catalog,
            );
            assert!(
                matches!(
                    fault,
                    Fault::TemporalClause {
                        statement: "INSERT",
                        ..
                    }
                ),
                "{clause}: {fault}"
            );
        }
    }

    /// The clause on `INSERT ... SELECT` scopes the source read.
    #[test]
    fn insert_select_keeps_its_source_scope() {
        let catalog = Catalog(vec![
            collection("t", EngineType::DocumentSchemaless, false),
            collection("s", EngineType::DocumentSchemaless, true),
        ]);
        let plan = plan(
            "INSERT INTO t (id, v) SELECT id, v FROM s FOR SYSTEM_TIME AS OF 1700000000000",
            &catalog,
        )
        .expect("plans");
        let SqlPlan::InsertSelect { source, .. } = plan else {
            panic!("expected SqlPlan::InsertSelect, got {plan:?}");
        };
        let SqlPlan::Scan { temporal, .. } = *source else {
            panic!("expected a source scan, got {source:?}");
        };
        assert_eq!(
            temporal.system_time,
            nodedb_types::SystemTimeScope::AsOf(1_700_000_000_000)
        );
    }
}
