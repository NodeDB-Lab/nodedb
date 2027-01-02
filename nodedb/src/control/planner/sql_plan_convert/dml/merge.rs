// SPDX-License-Identifier: BUSL-1.1

//! Lower `SqlPlan::Merge` to `DocumentOp::Merge` physical task.

use nodedb_sql::types::{MergeClauseKind, MergePlanAction, MergePlanClause, SqlExpr, SqlPlan};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_physical::physical_plan::UpdateValue;
use nodedb_physical::physical_plan::document::merge_types::{
    MergeActionOp, MergeClauseKind as MergeClauseKindOp, MergeClauseOp,
};

use super::super::expr::sql_expr_to_bridge_expr_qualified;
use super::super::filter::serialize_join_post_filters;
use super::super::value::{assignments_to_update_values_qualified, sql_value_to_msgpack};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

/// Bundled arguments for [`convert_merge`].
pub(in super::super) struct ConvertMergeArgs<'a> {
    pub target: &'a str,
    pub source: &'a SqlPlan,
    pub target_join_col: &'a str,
    pub source_join_col: &'a str,
    pub source_alias: &'a str,
    pub clauses: &'a [MergePlanClause],
    pub returning: bool,
    pub tenant_id: TenantId,
    pub ctx: &'a super::super::convert::ConvertContext,
}

/// Lower a `SqlPlan::Merge` to a single `DocumentOp::Merge` physical task.
pub(in super::super) fn convert_merge(
    args: ConvertMergeArgs<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    let ConvertMergeArgs {
        target,
        source,
        target_join_col,
        source_join_col,
        source_alias,
        clauses,
        returning: _returning,
        tenant_id,
        ctx,
    } = args;
    let target_key = ctx.collection_key(target);
    let qualified_target = nodedb_types::QualifiedCollection::new(ctx.database_id, target);
    for clause in clauses {
        match &clause.action {
            MergePlanAction::Update { assignments } => {
                super::write_checks::check_not_null_assignments(ctx, target, assignments)?;
            }
            MergePlanAction::Insert { columns, values } => {
                super::write_checks::check_not_null_merge_insert(ctx, target, columns, values)?;
            }
            MergePlanAction::Delete | MergePlanAction::DoNothing => {}
        }
    }
    // The source is any SELECT: its WHERE, LIMIT and the rest of the
    // subquery hold, and its read policy applies. The whole source is read
    // before the first write, so no collection is written while it is read.
    let source = super::super::row_source::lower_row_source(
        source,
        super::super::row_source::ColumnMaps::PASSTHROUGH,
        None,
        tenant_id,
        ctx,
    )?;

    let clause_ops = clauses
        .iter()
        .map(convert_clause)
        .collect::<crate::Result<Vec<_>>>()?;

    let vshard = target_key.vshard();
    // A declared PRIMARY KEY implies NOT NULL; the Data Plane checks a MATCHED
    // or NOT-MATCHED-BY-SOURCE UPDATE arm's post-image against this name.
    let declared_primary_key = super::declared_primary_key_name(ctx, target_key)?;

    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: vshard,
        database_id: ctx.database_id,
        plan: PhysicalPlan::Document(DocumentOp::Merge {
            target_collection: qualified_target,
            source,
            source_alias: source_alias.into(),
            target_join_col: target_join_col.into(),
            source_join_col: source_join_col.into(),
            clauses: clause_ops,
            // Projected columns live only in raw SQL, attached as a
            // `ReturningSpec` by the RETURNING pre-processor after
            // conversion; same shape as sibling UPDATE/DELETE conversions.
            returning: None,
            // Autocommit MERGE is intercepted and driven by
            // `control::merge_orchestrator`, which re-issues this wrapped
            // in `ResolveWrite`. This neutral form never reaches the Data
            // Plane directly.
            resolved_inserts: None,
            resolved_insert_identities: Vec::new(),
            // The merge orchestrator reads `source` and ships its rows in;
            // the neutral plan carries none.
            source_rows: None,
            // Both filled in by the RLS injection pass, which runs after
            // conversion — the read filter gating `returning` and the write
            // predicate gating the persist are separate slots.
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            // Filled in by the merge orchestrator from its RESOLVE pass's arms;
            // the neutral plan has no classification to derive keys from.
            resolved_sum_targets: Vec::new(),
            declared_primary_key,
            // The statement cut pass pins it to the block's snapshot inside
            // a transaction block.
            target_system_time: nodedb_types::SystemTimeScope::Current,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

fn convert_clause(clause: &MergePlanClause) -> crate::Result<MergeClauseOp> {
    let kind = match clause.kind {
        MergeClauseKind::Matched => MergeClauseKindOp::Matched,
        MergeClauseKind::NotMatched => MergeClauseKindOp::NotMatched,
        MergeClauseKind::NotMatchedBySource => MergeClauseKindOp::NotMatchedBySource,
    };

    // Arm conditions evaluate against the merged row where target fields are
    // bare and source fields are keyed `<source_alias>.<col>`.
    let extra_predicate = serialize_join_post_filters(&clause.extra_predicate)?;

    let action = convert_action(&clause.action)?;

    Ok(MergeClauseOp {
        kind,
        extra_predicate,
        action,
    })
}

fn convert_action(action: &MergePlanAction) -> crate::Result<MergeActionOp> {
    match action {
        MergePlanAction::Update { assignments } => {
            let updates = assignments_to_update_values_qualified(assignments)?;
            Ok(MergeActionOp::Update { updates })
        }
        MergePlanAction::Delete => Ok(MergeActionOp::Delete),
        MergePlanAction::Insert { columns, values } => {
            // Value expressions reference the source row (`s.col`, `s.qty * 2`),
            // so they qualify column names exactly like the UPDATE SET arm and
            // are evaluated against the qualified source document at apply time.
            let encoded: Vec<UpdateValue> = values
                .iter()
                .map(|expr| {
                    Ok(match expr {
                        SqlExpr::Literal(v) => UpdateValue::Literal(sql_value_to_msgpack(v)?),
                        other => UpdateValue::Expr(sql_expr_to_bridge_expr_qualified(other)),
                    })
                })
                .collect::<crate::Result<_>>()?;
            Ok(MergeActionOp::Insert {
                columns: columns.clone(),
                values: encoded,
            })
        }
        MergePlanAction::DoNothing => Ok(MergeActionOp::DoNothing),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::scan_filter::decode_scan_filters;
    use nodedb_query::expr::{BinaryOp as BridgeBinaryOp, SqlExpr as BridgeSqlExpr};
    use nodedb_query::scan_filter::FilterOp;
    use nodedb_sql::types::{BinaryOp, Filter, FilterExpr, SqlValue};

    #[test]
    fn merge_clause_expr_predicate_keeps_source_qualifier() {
        let predicate = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Function {
                name: "coalesce".into(),
                args: vec![
                    SqlExpr::Column {
                        table: None,
                        name: "n".into(),
                    },
                    SqlExpr::Literal(SqlValue::Int(0)),
                ],
                distinct: false,
            }),
            op: BinaryOp::Lt,
            right: Box::new(SqlExpr::Function {
                name: "coalesce".into(),
                args: vec![
                    SqlExpr::Column {
                        table: Some("s".into()),
                        name: "n".into(),
                    },
                    SqlExpr::Literal(SqlValue::Int(0)),
                ],
                distinct: false,
            }),
        };
        let clause = MergePlanClause {
            kind: MergeClauseKind::Matched,
            extra_predicate: vec![Filter {
                expr: FilterExpr::Expr(predicate),
            }],
            action: MergePlanAction::Delete,
        };
        let op = convert_clause(&clause).expect("convert clause");
        let filters =
            decode_scan_filters(&op.extra_predicate, "test").expect("decode scan filters");
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].op, FilterOp::Expr);
        let Some(BridgeSqlExpr::BinaryOp {
            left,
            op: BridgeBinaryOp::Lt,
            right,
        }) = filters[0].expr.as_ref()
        else {
            panic!("expected binary comparison expr, got {:?}", filters[0].expr);
        };
        let BridgeSqlExpr::Function {
            args: left_args, ..
        } = left.as_ref()
        else {
            panic!("expected left coalesce, got {left:?}");
        };
        let BridgeSqlExpr::Function {
            args: right_args, ..
        } = right.as_ref()
        else {
            panic!("expected right coalesce, got {right:?}");
        };
        assert_eq!(left_args[0], BridgeSqlExpr::Column("n".into()));
        assert_eq!(right_args[0], BridgeSqlExpr::Column("s.n".into()));
    }

    #[test]
    fn merge_not_matched_is_not_null_keeps_source_qualifier() {
        let clause = MergePlanClause {
            kind: MergeClauseKind::NotMatched,
            extra_predicate: vec![Filter {
                expr: FilterExpr::IsNotNull {
                    field: "s.n".into(),
                },
            }],
            action: MergePlanAction::DoNothing,
        };
        let op = convert_clause(&clause).expect("convert clause");
        let filters =
            decode_scan_filters(&op.extra_predicate, "test").expect("decode scan filters");
        assert_eq!(filters.len(), 1);
        assert_eq!(filters[0].op, FilterOp::IsNotNull);
        assert_eq!(filters[0].field, "s.n");
    }
}
