// SPDX-License-Identifier: BUSL-1.1

//! The output schema of `UNION`, `INTERSECT` and `EXCEPT`.

use nodedb_sql::SqlError;
use nodedb_sql::catalog::SqlCatalog;
use nodedb_sql::types::SqlPlan;
use nodedb_sql::types_expr::SqlValue;

use super::super::cte_types::runnable_branch;
use super::super::set_op_columns::positions_known;
use crate::control::planner::sql_plan_convert::output_schema_types_widen::widen_ddl_type;
use crate::control::server::response_shape::schema::OutputSchema;

/// The columns of a set operation over `branches`.
///
/// Names and row keys come from the first branch, as in standard SQL. Each
/// type is the one every branch's column widens to, because the rows of all
/// branches share one announced column: an integer branch beside a decimal
/// one announces `NUMERIC`. A pair with no common type keeps the type found
/// so far. Branches pair by position, or by name when one of them has no
/// known positions, as the merge itself pairs them.
///
/// The set-operation resolver evaluates each branch's Control-Plane columns
/// over that branch's rows, so the shaper evaluates none.
pub(super) fn set_operation_schema<'p>(
    catalog: &dyn SqlCatalog,
    mut branches: impl Iterator<Item = &'p SqlPlan>,
    database_id: nodedb_types::DatabaseId,
) -> Result<OutputSchema, SqlError> {
    let Some(first) = branches.next() else {
        return Ok(OutputSchema::default());
    };
    let mut schema = runnable_branch(catalog, first, database_id)?.1;
    let mut by_position = positions_known(first, &schema, catalog, database_id)?;
    // A bare NULL takes the type of whatever stands beside it.
    let mut untyped: Vec<bool> = (0..schema.columns.len())
        .map(|index| is_null_constant(first, index))
        .collect();
    for branch in branches {
        let other = runnable_branch(catalog, branch, database_id)?.1;
        by_position &= positions_known(branch, &other, catalog, database_id)?;
        for (index, column) in schema.columns.iter_mut().enumerate() {
            let paired = if by_position {
                Some(index)
            } else {
                // Two sides of a join can share a name, and their keys differ.
                let columns = &other.columns;
                let keyed = columns
                    .iter()
                    .position(|c| c.lookup_key == column.lookup_key);
                keyed.or_else(|| {
                    columns
                        .iter()
                        .position(|c| c.display_name == column.display_name)
                })
            };
            let Some((position, beside)) =
                paired.and_then(|position| Some((position, other.columns.get(position)?)))
            else {
                continue;
            };
            if is_null_constant(branch, position) {
                continue;
            }
            if std::mem::take(&mut untyped[index]) {
                column.ty = beside.ty;
            } else if let Some(common) = widen_ddl_type(column.ty, beside.ty) {
                column.ty = common;
            }
        }
    }
    schema.cp_computed = Vec::new();
    Ok(schema)
}

/// Whether column `index` of `branch` is a constant NULL with no cast.
fn is_null_constant(branch: &SqlPlan, index: usize) -> bool {
    matches!(
        branch,
        SqlPlan::ConstantResult { values, cast_types, .. }
            if matches!(values.get(index), Some(SqlValue::Null))
                && cast_types.get(index).is_none_or(Option::is_none)
    )
}
