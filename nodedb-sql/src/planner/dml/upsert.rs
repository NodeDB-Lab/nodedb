// SPDX-License-Identifier: Apache-2.0

//! UPSERT and `INSERT ... ON CONFLICT DO UPDATE` planning.

use sqlparser::ast;

use super::super::dml_helpers::{
    KvInsertParams, VectorPrimaryInsertParams, build_kv_insert_plan,
    build_vector_primary_insert_plan, check_declared_float_ranges_in_assignments,
    check_declared_int_ranges_in_assignments, is_vector_primary, refuse_row_arity_mismatch,
    resolve_insert_columns,
};
use super::target::{
    column_schema, insert_columns, resolve_target, target_scope, typed_rows, values_rows,
};
use crate::engine_rules::{self, UpsertParams};
use crate::error::Result;
use crate::planner::declared_type_coerce::coerce_assignments_to_declared_types;
use crate::types::*;

/// Plan an UPSERT statement (pre-processed from `UPSERT INTO` to `INSERT INTO`).
///
/// Same parsing as INSERT but routes through `engine_rules.plan_upsert()`.
pub fn plan_upsert(ins: &ast::Insert, catalog: &dyn SqlCatalog) -> Result<Vec<SqlPlan>> {
    let plans = plan_upsert_rows(ins, catalog, "UPSERT", Vec::new(), false)?;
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

/// Plan an `INSERT ... ON CONFLICT DO UPDATE SET` statement.
pub(super) fn plan_upsert_with_on_conflict(
    ins: &ast::Insert,
    catalog: &dyn SqlCatalog,
    on_conflict_updates: Vec<(String, SqlExpr)>,
    on_conflict_volatile: bool,
) -> Result<Vec<SqlPlan>> {
    plan_upsert_rows(
        ins,
        catalog,
        "INSERT ... ON CONFLICT",
        on_conflict_updates,
        on_conflict_volatile,
    )
}

/// The shared body of `UPSERT` and `INSERT ... ON CONFLICT DO UPDATE`.
///
/// The two differ only in `verb` (for error messages) and in whether
/// `on_conflict_updates` carries per-row assignments for the Data Plane to
/// apply against the existing row.
fn plan_upsert_rows(
    ins: &ast::Insert,
    catalog: &dyn SqlCatalog,
    verb: &str,
    mut on_conflict_updates: Vec<(String, SqlExpr)>,
    on_conflict_volatile: bool,
) -> Result<Vec<SqlPlan>> {
    let (table_name, info) = resolve_target(ins, verb, catalog)?;
    let columns = insert_columns(&ins.columns, &target_scope(&table_name, &info)?)?;
    let rows_ast = values_rows(ins, verb)?;
    refuse_row_arity_mismatch(&table_name, &columns, &rows_ast)?;

    // KV: upsert is a PUT (natural overwrite), and `INSERT ... ON CONFLICT
    // (key) DO UPDATE SET ...` is the same physical write with the optional
    // per-row assignments carried through. Positional column binding
    // (below) does not apply here — see `plan_insert`.
    if info.engine == EngineType::KeyValue {
        for column in columns
            .iter()
            .chain(on_conflict_updates.iter().map(|(name, _)| name))
        {
            crate::valid_time::refuse_valid_column(
                &table_name,
                crate::valid_time::KV_WRITE,
                column,
            )?;
        }
        return build_kv_insert_plan(KvInsertParams {
            collection: table_name,
            columns: &columns,
            rows_ast: &rows_ast,
            intent: KvInsertIntent::Put,
            on_conflict_updates,
            on_conflict_volatile,
            pk_col: info.primary_key.as_deref(),
            declared_columns: &info.columns,
            catalog,
        });
    }

    // Positional UPSERT (no column list): bind to the collection's declared
    // column order — see `plan_insert` for the full rationale.
    let columns = resolve_insert_columns(columns, &info, &rows_ast)?;

    let typed = typed_rows(&info, &columns, &rows_ast, catalog)?;
    let describing = catalog.is_describing();
    // `DO UPDATE SET` sets valid time the way `UPDATE ... SET` does.
    let on_conflict_valid_time = crate::valid_time::extract_valid_assign(
        &table_name,
        &mut on_conflict_updates,
        &catalog.crs_context(),
        describing,
    )?;
    // `DO UPDATE SET col = <constant>` writes through the same path as the
    // inserted row, so its constants carry the same declared-type contract.
    coerce_assignments_to_declared_types(
        &info.columns,
        &mut on_conflict_updates,
        info.primary_key.as_deref(),
        &catalog.crs_context(),
        describing,
    )?;
    check_declared_int_ranges_in_assignments(&info.columns, &on_conflict_updates)?;
    check_declared_float_ranges_in_assignments(&info.columns, &on_conflict_updates)?;

    // Vector-primary collection: an existing key is replaced, or patched by
    // the carried assignments. The document upsert path never reaches the
    // HNSW index, so it cannot serve this collection.
    if is_vector_primary(&info)
        && let Some(ref vpc) = info.vector_primary
    {
        let write = crate::valid_time::VECTOR_PRIMARY_WRITE;
        crate::valid_time::refuse_row_intervals(&table_name, write, &typed.valid_time)?;
        crate::valid_time::refuse_assign(&table_name, write, &on_conflict_valid_time)?;
        return build_vector_primary_insert_plan(VectorPrimaryInsertParams {
            collection: &table_name,
            vpc,
            rows: typed.rows,
            volatile_defaults: typed.volatile_defaults || on_conflict_volatile,
            intent: VectorPrimaryInsertIntent::Upsert,
            on_conflict_updates,
            primary_key: info.primary_key.clone(),
            describing,
        });
    }

    let column_schema = column_schema(&info);
    let rules = engine_rules::resolve_engine_rules(info.engine);
    rules.plan_upsert(UpsertParams {
        collection: table_name,
        columns,
        rows: typed.rows,
        valid_time: typed.valid_time,
        volatile_defaults: typed.volatile_defaults || on_conflict_volatile,
        on_conflict_updates,
        on_conflict_valid_time,
        column_schema,
        primary_key: info.primary_key.clone(),
    })
}

#[cfg(test)]
mod tests {
    use crate::types::*;
    use crate::valid_time::ValidTimeWriteError as Fault;
    use crate::valid_time::test_catalog::{one, plan, refusal};

    fn upsert_parts(plan: SqlPlan) -> (Vec<Option<ValidInterval>>, ValidIntervalAssign) {
        match plan {
            SqlPlan::Upsert(UpsertPlan {
                valid_time,
                on_conflict_valid_time,
                ..
            }) => (valid_time, on_conflict_valid_time),
            other => panic!("expected SqlPlan::Upsert, got {other:?}"),
        }
    }

    #[test]
    fn an_upsert_carries_each_row_interval() {
        let catalog = one(EngineType::Columnar, true);
        let (valid_time, on_conflict) = upsert_parts(
            plan(
                "UPSERT INTO t (id, v, _ts_valid_from, _ts_valid_until) VALUES (1, 1, 10, 20)",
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
        assert!(on_conflict.is_unchanged());
    }

    /// `DO UPDATE SET` sets one bound alone, as `UPDATE ... SET` does, and
    /// its assignments keep only the ordinary columns.
    #[test]
    fn on_conflict_do_update_carries_a_partial_change() {
        let catalog = one(EngineType::Columnar, true);
        let plan = plan(
            "INSERT INTO t (id, v) VALUES (1, 1) \
             ON CONFLICT (id) DO UPDATE SET v = 2, _ts_valid_until = 50",
            &catalog,
        )
        .expect("plans");
        let SqlPlan::Upsert(UpsertPlan {
            valid_time,
            on_conflict_updates,
            on_conflict_valid_time,
            ..
        }) = plan
        else {
            panic!("expected SqlPlan::Upsert, got {plan:?}");
        };
        assert_eq!(valid_time, [None]);
        assert_eq!(
            on_conflict_valid_time,
            ValidIntervalAssign {
                from_ms: None,
                until_ms: Some(50)
            }
        );
        let names: Vec<&str> = on_conflict_updates
            .iter()
            .map(|(name, _)| name.as_str())
            .collect();
        assert_eq!(names, ["v"]);
    }

    #[test]
    fn on_conflict_do_update_refuses_an_empty_interval() {
        let catalog = one(EngineType::Columnar, true);
        let fault = refusal(
            "INSERT INTO t (id, v) VALUES (1, 1) \
             ON CONFLICT (id) DO UPDATE SET _ts_valid_from = 9, _ts_valid_until = 3",
            &catalog,
        );
        assert!(matches!(fault, Fault::EmptyInterval { .. }), "{fault}");
    }

    #[test]
    fn a_temporal_clause_on_upsert_is_refused() {
        let catalog = one(EngineType::Columnar, true);
        let fault = refusal(
            "UPSERT INTO t (id, v) VALUES (1, 1) FOR SYSTEM_TIME AS OF 5",
            &catalog,
        );
        assert!(
            matches!(
                fault,
                Fault::TemporalClause {
                    statement: "UPSERT",
                    ..
                }
            ),
            "{fault}"
        );
        let fault = refusal(
            "INSERT INTO t (id, v) VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET v = 2 \
             AS OF VALID TIME 5",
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
            "{fault}"
        );
    }
}
