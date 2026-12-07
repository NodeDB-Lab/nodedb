// SPDX-License-Identifier: BUSL-1.1

//! Projection-name, computed-column, and window-function serialization helpers.

use nodedb_sql::types::plan::referenced_columns;
use nodedb_sql::types::{Projection, SqlExpr, WindowSpec};

use nodedb_physical::physical_plan::JoinProjection;

use super::super::expr::{sql_expr_to_bridge_expr, sql_expr_to_bridge_expr_qualified};

/// The row keys a projection keeps. An empty list keeps every key.
///
/// A star (`*` or `t.*`) keeps every stored column, so a projection with one
/// keeps every key. A Control-Plane-computed entry keeps the base columns its
/// expression reads: the Control Plane evaluates it after the rows return,
/// then drops those columns.
pub(in crate::control::planner::sql_plan_convert) fn extract_projection_names(
    proj: &[Projection],
    window_functions: &[WindowSpec],
) -> Vec<String> {
    if has_star(proj) {
        return Vec::new();
    }
    let mut names = Vec::with_capacity(proj.len());
    for p in proj {
        match p {
            Projection::Column(name) => names.push(name.clone()),
            Projection::Computed { alias, .. }
                if window_functions.iter().any(|spec| spec.alias == *alias) =>
            {
                names.push(alias.clone());
            }
            Projection::Computed {
                expr: SqlExpr::Column { name, .. },
                ..
            } => {
                if !names.contains(name) {
                    names.push(name.clone());
                }
            }
            Projection::CpComputed { expr, .. } => {
                for column in referenced_columns(expr) {
                    if !names.contains(&column) {
                        names.push(column);
                    }
                }
            }
            Projection::Computed { .. } | Projection::Star | Projection::QualifiedStar(_) => {}
        }
    }
    names
}

/// Whether `proj` holds a star (`*` or `t.*`).
fn has_star(proj: &[Projection]) -> bool {
    proj.iter()
        .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
}

/// A pass-through join projection for one row key.
fn pass_through(name: &str) -> JoinProjection {
    JoinProjection {
        source: name.to_string(),
        output: name.to_string(),
    }
}

/// The merged-row keys a join keeps. An empty list keeps every key.
///
/// A star (`*` or `t.*`) needs whole sides, so a projection with one keeps
/// every key. The response shaper then picks the star's columns and the named
/// entries from the full merged row.
pub(in crate::control::planner::sql_plan_convert) fn extract_join_projection_specs(
    proj: &[Projection],
) -> Vec<JoinProjection> {
    if has_star(proj) {
        return Vec::new();
    }
    let mut specs = Vec::with_capacity(proj.len());
    for p in proj {
        match p {
            Projection::Column(name) => specs.push(pass_through(name)),
            Projection::Computed {
                expr: SqlExpr::Column { table, name },
                ..
            } => {
                let source = table
                    .as_deref()
                    .map_or_else(|| name.clone(), |table| format!("{table}.{name}"));
                if !specs.iter().any(|spec| spec.source == source) {
                    specs.push(pass_through(&source));
                }
            }
            // The Control Plane evaluates the entry over the joined row, so
            // every base column it reads passes through under its own name.
            Projection::CpComputed { expr, .. } => {
                for column in referenced_columns(expr) {
                    if !specs.iter().any(|spec| spec.source == column) {
                        specs.push(pass_through(&column));
                    }
                }
            }
            Projection::Computed { .. } | Projection::Star | Projection::QualifiedStar(_) => {}
        }
    }
    specs
}

pub(in crate::control::planner::sql_plan_convert) fn serialize_join_computed_projection(
    proj: &[Projection],
) -> crate::Result<Vec<u8>> {
    let has_expression = proj.iter().any(|item| {
        matches!(
            item,
            Projection::Computed { expr, .. }
                if !matches!(expr, SqlExpr::Column { .. })
        )
    });
    if !has_expression {
        return Ok(Vec::new());
    }
    // The planner projects a star beside an evaluated entry in a tail over
    // the join's rows, so a join never holds both.
    if proj
        .iter()
        .any(|item| matches!(item, Projection::Star | Projection::QualifiedStar(_)))
    {
        return Err(crate::Error::Internal {
            detail: "a join holds a star beside an evaluated entry. The planner projects such \
                     a list in a tail over the join's rows"
                .into(),
        });
    }

    let mut computed = Vec::with_capacity(proj.len());
    for item in proj {
        match item {
            Projection::Column(name) => computed.push(crate::bridge::expr_eval::ComputedColumn {
                alias: name.clone(),
                expr: crate::bridge::expr_eval::SqlExpr::Column(name.clone()),
            }),
            Projection::Computed { expr, alias } => {
                computed.push(crate::bridge::expr_eval::ComputedColumn {
                    alias: alias.clone(),
                    expr: sql_expr_to_bridge_expr_qualified(expr),
                });
            }
            // Nothing is computed on the Data Plane for a Control-Plane
            // entry; its base columns pass through under their own names.
            Projection::CpComputed { expr, .. } => {
                for column in referenced_columns(expr) {
                    if computed.iter().any(|c| c.alias == column) {
                        continue;
                    }
                    computed.push(crate::bridge::expr_eval::ComputedColumn {
                        alias: column.clone(),
                        expr: crate::bridge::expr_eval::SqlExpr::Column(column),
                    });
                }
            }
            Projection::Star | Projection::QualifiedStar(_) => {
                return Err(crate::Error::BadRequest {
                    detail: "wildcard join projection reached computed-expression lowering".into(),
                });
            }
        }
    }
    encode_computed_columns(computed, "join computed projection")
}

/// Encode a `(target_column, source_expression)` binding as the same
/// `Vec<ComputedColumn>` payload [`serialize_join_computed_projection`]
/// produces. Every pair is kept: a bare column binding still names the target
/// column it writes. Column references stay unqualified — the rows this map
/// shapes come from one collection, so their fields carry bare names.
pub(in crate::control::planner::sql_plan_convert) fn serialize_column_map(
    column_map: &[(String, SqlExpr)],
) -> crate::Result<Vec<u8>> {
    if column_map.is_empty() {
        return Ok(Vec::new());
    }
    let computed: Vec<crate::bridge::expr_eval::ComputedColumn> = column_map
        .iter()
        .map(|(name, expr)| crate::bridge::expr_eval::ComputedColumn {
            alias: name.clone(),
            expr: sql_expr_to_bridge_expr(expr),
        })
        .collect();
    encode_computed_columns(computed, "insert-select column map")
}

/// Encode a computed-column list as its MessagePack payload. `context` names
/// the caller, so an encode error says which payload failed.
fn encode_computed_columns(
    computed: Vec<crate::bridge::expr_eval::ComputedColumn>,
    context: &str,
) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&computed).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("{context}: {e}"),
    })
}

/// Pick the bridge-expression converter for the row shape the expression runs
/// against. A join / lateral body emits merged documents keyed by `t.col`, so
/// its column references keep their table qualifier.
fn bridge_expr_converter(qualified: bool) -> fn(&SqlExpr) -> crate::bridge::expr_eval::SqlExpr {
    if qualified {
        sql_expr_to_bridge_expr_qualified
    } else {
        sql_expr_to_bridge_expr
    }
}

/// Serialize the computed (non-window) projection entries.
///
/// `qualified` selects the column-key convention of the rows the columns are
/// evaluated over: `true` for a join / lateral merged document, `false` for a
/// single-collection row.
///
/// Beside a star, a renamed column (`a AS x`) is not serialized. The star
/// keeps the stored row, and the response shaper reads the value under the
/// source column's own key. A Data Plane evaluation writes the alias into
/// the row, over any stored column of that name. A document or timeseries
/// scan that evaluates an entry also drops every stored column.
pub(in crate::control::planner::sql_plan_convert) fn extract_computed_columns(
    proj: &[Projection],
    window_functions: &[WindowSpec],
    qualified: bool,
) -> crate::Result<Vec<u8>> {
    let convert = bridge_expr_converter(qualified);
    let computed: Vec<crate::bridge::expr_eval::ComputedColumn> = proj
        .iter()
        .filter_map(|p| match p {
            Projection::Computed {
                expr: SqlExpr::Column { .. },
                ..
            } => None,
            Projection::Computed { expr, alias }
                if !window_functions.iter().any(|spec| spec.alias == *alias) =>
            {
                Some(crate::bridge::expr_eval::ComputedColumn {
                    alias: alias.clone(),
                    expr: convert(expr),
                })
            }
            // A Control-Plane-computed entry never reaches the Data Plane
            // evaluator; a window alias is served by its window spec.
            Projection::Computed { .. }
            | Projection::CpComputed { .. }
            | Projection::Column(_)
            | Projection::Star
            | Projection::QualifiedStar(_) => None,
        })
        .collect();
    if computed.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::to_msgpack_vec(&computed).map_err(|e| crate::Error::Internal {
        detail: format!("serialize computed columns: {e}"),
    })
}

/// Serialize window specs. `qualified` follows the same convention as
/// [`extract_computed_columns`].
pub(in crate::control::planner::sql_plan_convert) fn serialize_window_functions(
    specs: &[WindowSpec],
    qualified: bool,
) -> crate::Result<Vec<u8>> {
    if specs.is_empty() {
        return Ok(Vec::new());
    }
    let convert = bridge_expr_converter(qualified);
    let bridge_specs: Vec<crate::bridge::window_func::WindowFuncSpec> = specs
        .iter()
        .map(|s| crate::bridge::window_func::WindowFuncSpec {
            alias: s.alias.clone(),
            func_name: s.function.clone(),
            args: s.args.iter().map(convert).collect(),
            partition_by: s.partition_by.iter().map(convert).collect(),
            order_by: s
                .order_by
                .iter()
                .map(|k| crate::bridge::window_func::WindowOrderKey {
                    expr: convert(&k.expr),
                    ascending: k.ascending,
                    nulls_first: k.nulls_first,
                })
                .collect(),
            frame: s.frame.clone(),
        })
        .collect();
    zerompk::to_msgpack_vec(&bridge_specs).map_err(|e| crate::Error::Internal {
        detail: format!("serialize window functions: {e}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_sql::types::SqlValue;

    #[test]
    fn computed_join_projection_rejects_mixed_wildcards() {
        let projection = vec![
            Projection::Star,
            Projection::Computed {
                expr: SqlExpr::Literal(SqlValue::Int(1)),
                alias: "one".into(),
            },
        ];
        assert!(matches!(
            serialize_join_computed_projection(&projection),
            Err(crate::Error::Internal { .. })
        ));
    }

    fn renamed(column: &str, alias: &str) -> Projection {
        Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: column.into(),
            },
            alias: alias.into(),
        }
    }

    /// `SELECT *, a FROM t` keeps every stored column, not `a` alone.
    #[test]
    fn a_star_keeps_every_stored_column() {
        let projection = vec![Projection::Star, Projection::Column("a".into())];
        assert!(extract_projection_names(&projection, &[]).is_empty());
        let named = vec![Projection::Column("a".into())];
        assert_eq!(extract_projection_names(&named, &[]), ["a"]);
    }

    /// Beside a star, a renamed column is read from the stored row. An
    /// evaluated entry is still serialized.
    #[test]
    fn a_renamed_column_beside_a_star_is_not_evaluated() {
        let projection = vec![renamed("a", "x"), Projection::Star];
        let bytes = extract_computed_columns(&projection, &[], false).expect("serialize");
        assert!(bytes.is_empty());

        let projection = vec![
            renamed("a", "x"),
            Projection::Computed {
                expr: SqlExpr::Literal(SqlValue::Int(1)),
                alias: "one".into(),
            },
            Projection::Star,
        ];
        let bytes = extract_computed_columns(&projection, &[], false).expect("serialize");
        let computed: Vec<crate::bridge::expr_eval::ComputedColumn> =
            zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(computed.len(), 1);
        assert_eq!(computed[0].alias, "one");

        let named = vec![renamed("a", "x"), renamed("b", "x")];
        let bytes = extract_computed_columns(&named, &[], false).expect("serialize");
        assert!(bytes.is_empty());
        assert_eq!(extract_projection_names(&named, &[]), ["a", "b"]);
    }
}
