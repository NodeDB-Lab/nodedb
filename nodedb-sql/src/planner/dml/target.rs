// SPDX-License-Identifier: Apache-2.0

//! The parts of an INSERT-shaped statement every row-writing planner shares:
//! target resolution, the column namespace, `ON CONFLICT` classification,
//! and the one row-typing pass.

use nodedb_types::DatabaseId;
use sqlparser::ast;

use super::super::dml_helpers::{
    coerce_and_check_rows, convert_assignment_value_expr_with_catalog,
    convert_value_cells_with_session, is_default_keyword, materialize_defaults_in_rows,
    resolve_assignment_default,
};
use crate::error::{Result, SqlError};
use crate::parser::normalize::{
    normalize_ident, normalize_insert_column, normalize_object_name_checked,
};
use crate::resolver::ColumnScope;
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::types::*;

/// The pseudo-relation `ON CONFLICT DO UPDATE` uses for the proposed row.
const EXCLUDED_RELATION: &str = "excluded";

/// The statement's target collection, resolved through the catalog.
///
/// `verb` names the statement in the refusal a non-collection target gets.
pub(super) fn resolve_target(
    ins: &ast::Insert,
    verb: &str,
    catalog: &dyn SqlCatalog,
) -> Result<(String, CollectionInfo)> {
    let table_name = match &ins.table {
        ast::TableObject::TableName(name) => normalize_object_name_checked(name)?,
        ast::TableObject::TableFunction(_) => {
            return Err(SqlError::Unsupported {
                detail: format!("{verb} INTO a table function is not supported"),
            });
        }
        // Oracle's `INSERT INTO (SELECT ...)`: the target is a subquery, so
        // there is no collection to resolve or route to an engine.
        ast::TableObject::TableQuery(_) => {
            return Err(SqlError::Unsupported {
                detail: format!("{verb} INTO a subquery target is not supported"),
            });
        }
    };
    let info = catalog
        .get_collection(DatabaseId::DEFAULT, &table_name)?
        .ok_or_else(|| SqlError::UnknownTable {
            name: table_name.clone(),
        })?;
    Ok((table_name, info))
}

/// The statement's `VALUES` rows, or a single empty row for `DEFAULT VALUES`.
///
/// `verb` names the statement in the refusal a non-`VALUES` source gets.
pub(super) fn values_rows<'a>(
    ins: &'a ast::Insert,
    verb: &str,
) -> Result<std::borrow::Cow<'a, [ast::Parens<Vec<ast::Expr>>]>> {
    let Some(source) = ins.source.as_ref() else {
        if ins.columns.is_empty() && ins.assignments.is_empty() {
            return Ok(std::borrow::Cow::Owned(vec![ast::Parens::with_empty_span(
                Vec::new(),
            )]));
        }
        return Err(SqlError::Parse {
            detail: format!("{verb} requires VALUES"),
        });
    };
    match &*source.body {
        ast::SetExpr::Values(values) => Ok(std::borrow::Cow::Borrowed(&values.rows)),
        _ => Err(SqlError::Unsupported {
            detail: format!("{verb} source must be VALUES"),
        }),
    }
}

/// The column namespace of an INSERT target.
pub(super) fn target_scope(table_name: &str, info: &CollectionInfo) -> Result<TableScope> {
    let mut scope = TableScope::single(ResolvedTable {
        name: table_name.to_string(),
        alias: None,
        info: info.clone(),
    })?;
    // `ON CONFLICT DO UPDATE` addresses the proposed row as `excluded`. It
    // carries the target's columns and is qualified-only, so a bare name in
    // the SET clause names the stored row.
    scope.add_qualified_only(ResolvedTable {
        name: EXCLUDED_RELATION.to_string(),
        alias: None,
        info: info.clone(),
    })?;
    Ok(scope)
}

/// Normalize an INSERT column list and reject unknown or duplicate names.
pub(super) fn insert_columns(
    columns: &[ast::ObjectName],
    scope: &TableScope,
) -> Result<Vec<String>> {
    let mut seen = std::collections::HashSet::with_capacity(columns.len());
    let mut out = Vec::with_capacity(columns.len());
    for c in columns {
        let col = normalize_insert_column(c)?;
        scope.check_write_name(&col)?;
        if !seen.insert(col.clone()) {
            return Err(SqlError::DuplicateColumn {
                detail: format!("column \"{col}\" specified more than once"),
            });
        }
        out.push(col);
    }
    Ok(out)
}

/// Classification of an `ON CONFLICT` clause attached to an INSERT.
pub(super) enum OnConflict {
    /// No `ON CONFLICT` clause — plain INSERT (error on duplicate PK).
    None,
    /// `ON CONFLICT DO NOTHING` — skip rows that would conflict, no error.
    DoNothing,
    /// `ON CONFLICT (...) DO UPDATE SET ...` — apply the assignments against
    /// the existing row on conflict.
    DoUpdate {
        updates: Vec<(String, SqlExpr)>,
        volatile: bool,
    },
}

/// `columns` and `primary_key` name the collection's declared columns and its
/// resolved primary key — the key set an `ON CONFLICT` target must name. The
/// engine decides every conflict by the primary key and evaluates no
/// `DO UPDATE ... WHERE`, so a clause that says otherwise is refused instead
/// of ignored. Checked for `DO NOTHING` as well as `DO UPDATE`: a target
/// naming the wrong column is refused either way.
pub(super) fn classify_on_conflict(
    ins: &ast::Insert,
    scope: &TableScope,
    columns: &[ColumnInfo],
    primary_key: Option<&str>,
    catalog: &dyn SqlCatalog,
) -> Result<OnConflict> {
    let Some(on) = ins.on.as_ref() else {
        return Ok(OnConflict::None);
    };
    let ast::OnInsert::OnConflict(oc) = on else {
        return Ok(OnConflict::None);
    };
    match &oc.action {
        ast::OnConflictAction::DoNothing => {
            check_conflict_target(oc.conflict_target.as_ref(), columns, primary_key)?;
            Ok(OnConflict::DoNothing)
        }
        ast::OnConflictAction::DoUpdate(do_update) => {
            if do_update.selection.is_some() {
                return Err(SqlError::FeatureNotSupported {
                    detail: "ON CONFLICT DO UPDATE ... WHERE is not supported: the engine \
                             cannot leave a conflicting row unchanged on a condition"
                        .into(),
                });
            }
            check_conflict_target(oc.conflict_target.as_ref(), columns, primary_key)?;
            let mut seen = std::collections::HashSet::with_capacity(do_update.assignments.len());
            let mut pairs = Vec::with_capacity(do_update.assignments.len());
            let mut volatile = false;
            for a in &do_update.assignments {
                let name = match &a.target {
                    ast::AssignmentTarget::ColumnName(obj) => normalize_object_name_checked(obj)?,
                    ast::AssignmentTarget::Tuple(_) => {
                        return Err(SqlError::Unsupported {
                            detail: "ON CONFLICT DO UPDATE SET target must be a column name".into(),
                        });
                    }
                };
                scope.check_write_name(&name)?;
                if !seen.insert(name.clone()) {
                    return Err(SqlError::Parse {
                        detail: format!("multiple assignments to same column \"{name}\""),
                    });
                }
                let (expr, col_volatile) = if is_default_keyword(&a.value) {
                    resolve_assignment_default(&name, columns, catalog)?
                } else {
                    convert_assignment_value_expr_with_catalog(
                        &a.value,
                        &ColumnScope::Relations(scope),
                        catalog,
                    )?
                };
                volatile |= col_volatile;
                pairs.push((name, expr));
            }
            Ok(OnConflict::DoUpdate {
                updates: pairs,
                volatile,
            })
        }
    }
}

/// Refuse a conflict target that is not the collection's exact primary key.
///
/// Reads each column's `is_primary_key` flag first so both a single natural
/// key and a composite key match their declared columns rather than a synthetic
/// surrogate `id`. Falls back to `primary_key` when `columns` is empty (open
/// schemaless fixtures).
fn check_conflict_target(
    target: Option<&ast::ConflictTarget>,
    columns: &[ColumnInfo],
    primary_key: Option<&str>,
) -> Result<()> {
    let Some(target) = target else {
        return Ok(());
    };
    let mut expected: Vec<&str> = columns
        .iter()
        .filter(|c| c.is_primary_key)
        .map(|c| c.name.as_str())
        .collect();
    if expected.is_empty()
        && let Some(pk) = primary_key
    {
        expected.push(pk);
    }
    let names_primary_key = match target {
        // A collection with no primary key has no column a conflict can be
        // decided by, so every column list is refused.
        ast::ConflictTarget::Columns(_) if expected.is_empty() => false,
        ast::ConflictTarget::Columns(cols) => {
            let named: Vec<String> = cols.iter().map(normalize_ident).collect();
            named.len() == expected.len()
                && expected
                    .iter()
                    .all(|pk| named.iter().any(|col| col.eq_ignore_ascii_case(pk)))
                && named
                    .iter()
                    .all(|col| expected.iter().any(|pk| pk.eq_ignore_ascii_case(col)))
        }
        ast::ConflictTarget::OnConstraint(_) => false,
    };
    if names_primary_key {
        Ok(())
    } else {
        Err(SqlError::FeatureNotSupported {
            detail: "ON CONFLICT target must be the primary key: the engine decides \
                     every conflict by the primary key"
                .into(),
        })
    }
}

/// A `VALUES` row set with every declared DEFAULT materialized and every
/// value coerced to its declared column type.
pub(super) struct TypedRows {
    pub rows: Vec<Vec<(String, SqlValue)>>,
    /// Whether a materialized DEFAULT was volatile. A plan carrying one is
    /// never admitted to the plan cache.
    pub volatile_defaults: bool,
    /// The valid-time interval of each row, in row order. The rows no
    /// longer hold `_ts_valid_from` / `_ts_valid_until`.
    pub valid_time: Vec<Option<ValidInterval>>,
}

/// Resolve `VALUES` literals, remove the valid-time pair, fill in declared
/// DEFAULTs, then coerce and range-check every cell against its declared
/// column type.
///
/// The valid-time pair leaves the row before defaults and coercion, so a
/// declared valid-time column never takes a DEFAULT or a column coercion.
/// A positional row binds its columns here, so each bound name passes the
/// same write-column check a named column list does.
///
/// This is the one row-typing pass for every engine. Defaults are
/// materialized BEFORE coercion so a defaulted value is checked exactly like
/// a supplied literal: `DEFAULT 999999` on a `SMALLINT` column is refused
/// where `VALUES (999999)` is, and `DEFAULT 1583402400000` on a `TIMESTAMP`
/// column becomes the same instant `VALUES (1583402400000)` does. Nothing
/// downstream reads the catalog's DEFAULT text again.
pub(super) fn typed_rows(
    info: &CollectionInfo,
    columns: &[String],
    rows_ast: &[ast::Parens<Vec<ast::Expr>>],
    catalog: &dyn SqlCatalog,
) -> Result<TypedRows> {
    let describing = catalog.is_describing();
    let (mut rows, values_volatile) = convert_value_cells_with_session(
        columns,
        rows_ast,
        &catalog.crs_context(),
        &catalog.session_context(),
        describing,
    )?;
    if values_volatile {
        catalog.mark_session_dependent();
    }
    for (column, _) in rows.iter().flatten() {
        crate::valid_time::check_write_column(&info.name, info.bitemporal, column)?;
    }
    let valid_time = crate::valid_time::extract_valid_cell_rows(&info.name, &mut rows, describing)?;
    let (mut rows, volatile_defaults) = materialize_defaults_in_rows(&info.columns, rows, catalog)?;
    coerce_and_check_rows(info, &mut rows, describing)?;
    Ok(TypedRows {
        rows,
        volatile_defaults: volatile_defaults || values_volatile,
        valid_time,
    })
}

/// Raw column type strings from the catalog: `(column_name, type_str)`.
///
/// Columnar converters read these to reconstruct the exact `ColumnType` for
/// columns whose `SqlDataType` is ambiguous.
pub(super) fn column_schema(info: &CollectionInfo) -> Vec<(String, String)> {
    info.columns
        .iter()
        .filter_map(|c| c.raw_type.as_ref().map(|t| (c.name.clone(), t.clone())))
        .collect()
}

#[cfg(test)]
mod tests {
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;

    use super::*;

    fn col(name: &str, is_primary_key: bool) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: SqlDataType::String,
            nullable: !is_primary_key,
            is_primary_key,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn conflict_target(sql: &str) -> Option<ast::ConflictTarget> {
        let mut stmts = Parser::parse_sql(&PostgreSqlDialect {}, sql).expect("sql parses");
        let ast::Statement::Insert(ins) = stmts.remove(0) else {
            panic!("expected insert");
        };
        let Some(ast::OnInsert::OnConflict(oc)) = ins.on else {
            panic!("expected on conflict");
        };
        oc.conflict_target
    }

    #[test]
    fn natural_key_column_is_accepted_while_surrogate_name_is_refused() {
        let cols = [col("sku", true), col("v", false)];
        assert!(
            check_conflict_target(
                conflict_target("INSERT INTO t (sku) VALUES ('a') ON CONFLICT (sku) DO NOTHING")
                    .as_ref(),
                &cols,
                Some("id"),
            )
            .is_ok()
        );
        assert!(matches!(
            check_conflict_target(
                conflict_target("INSERT INTO t (sku) VALUES ('a') ON CONFLICT (id) DO NOTHING")
                    .as_ref(),
                &cols,
                Some("id"),
            ),
            Err(SqlError::FeatureNotSupported { .. })
        ));
    }

    #[test]
    fn composite_primary_key_requires_the_full_key_column_set() {
        let cols = [col("region", true), col("id", true), col("x", false)];
        for ok_sql in [
            "INSERT INTO t (region, id) VALUES ('eu', 1) ON CONFLICT (region, id) DO NOTHING",
            "INSERT INTO t (region, id) VALUES ('eu', 1) ON CONFLICT (id, region) DO NOTHING",
        ] {
            assert!(
                check_conflict_target(conflict_target(ok_sql).as_ref(), &cols, Some("id"),).is_ok(),
                "{ok_sql}"
            );
        }
        for bad_sql in [
            "INSERT INTO t (region, id) VALUES ('eu', 1) ON CONFLICT (region) DO NOTHING",
            "INSERT INTO t (region, id) VALUES ('eu', 1) ON CONFLICT (id) DO NOTHING",
            "INSERT INTO t (region, id) VALUES ('eu', 1) ON CONFLICT (region, region) DO NOTHING",
            "INSERT INTO t (region, id) VALUES ('eu', 1) ON CONFLICT (region, id, x) DO NOTHING",
            "INSERT INTO t (region, id) VALUES ('eu', 1) ON CONFLICT ON CONSTRAINT c DO NOTHING",
        ] {
            assert!(
                matches!(
                    check_conflict_target(conflict_target(bad_sql).as_ref(), &cols, Some("id")),
                    Err(SqlError::FeatureNotSupported { .. })
                ),
                "{bad_sql}"
            );
        }
    }

    #[test]
    fn open_schema_fallback_and_timeseries_empty_key_behave_cleanly() {
        assert!(
            check_conflict_target(
                conflict_target("INSERT INTO t (id) VALUES ('a') ON CONFLICT (id) DO NOTHING")
                    .as_ref(),
                &[],
                Some("id"),
            )
            .is_ok()
        );
        assert!(matches!(
            check_conflict_target(
                conflict_target("INSERT INTO t (id) VALUES ('a') ON CONFLICT (v) DO NOTHING")
                    .as_ref(),
                &[],
                Some("id"),
            ),
            Err(SqlError::FeatureNotSupported { .. })
        ));
        let ts_cols = [col("ts", false), col("v", false)];
        assert!(matches!(
            check_conflict_target(
                conflict_target("INSERT INTO t (ts) VALUES (1) ON CONFLICT (ts) DO NOTHING")
                    .as_ref(),
                &ts_cols,
                None,
            ),
            Err(SqlError::FeatureNotSupported { .. })
        ));
    }

    #[test]
    fn duplicate_columns_in_insert_update_on_conflict_and_merge_are_rejected() {
        use crate::types::{CollectionInfo, ColumnInfo, EngineType, SqlDataType};
        use crate::valid_time::test_catalog::{Catalog, plan};

        let make_col = |name: &str, pk: bool| ColumnInfo {
            name: name.to_string(),
            data_type: SqlDataType::Int64,
            nullable: !pk,
            is_primary_key: pk,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        };
        let tbl = |name: &str| CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: vec![make_col("id", true), make_col("a", false)],
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: false,
            text_indexes: None,
            vector_indexes: None,
        };
        let cat = Catalog(vec![tbl("t"), tbl("s")]);

        for (sql, is_dup_col, expected) in [
            (
                "INSERT INTO t (id, a, a) VALUES (1, 2, 3)",
                true,
                "specified more than once",
            ),
            (
                "UPDATE t SET a = 1, a = 2 WHERE id = 1",
                false,
                "multiple assignments to same column",
            ),
            (
                "INSERT INTO t (id, a) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = 1, a = 2",
                false,
                "multiple assignments to same column",
            ),
            (
                "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1, a = 2",
                false,
                "multiple assignments to same column",
            ),
            (
                "MERGE INTO t USING s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, a, a) VALUES (s.id, s.a, s.a)",
                true,
                "specified more than once",
            ),
        ] {
            let err = plan(sql, &cat).expect_err(sql);
            let ok = if is_dup_col {
                matches!(err, SqlError::DuplicateColumn { ref detail } if detail.contains(expected))
            } else {
                matches!(err, SqlError::Parse { ref detail } if detail.contains(expected))
            };
            assert!(ok, "{sql}: got {err:?}");
        }
    }
}
