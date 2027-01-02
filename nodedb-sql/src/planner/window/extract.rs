// SPDX-License-Identifier: Apache-2.0

//! Window function extraction from a SELECT's projection — the module entry
//! point.
//!
//! Resolves `OVER w` / `OVER (w ORDER BY ...)` references against the query's
//! `WINDOW` clause, validates each `<func>() OVER (...)` against the function
//! registry (PostgreSQL allows aggregates as windows), and produces the
//! `WindowSpec`s the Data-Plane evaluator consumes. Names that are neither
//! registered window functions nor aggregates are rejected here so the
//! evaluator never receives an unrecognised verb.

use std::collections::HashMap;

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::functions::registry::{FunctionCategory, FunctionRegistry};
use crate::parser::normalize::{SCHEMA_QUALIFIED_MSG, normalize_ident};
use crate::planner::select::helpers::unaliased_item_name;
use crate::planner::sort::{sort_ascending, sort_nulls_first};
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::{SortKey, SqlExpr, WindowSpec};
use nodedb_query::{FrameBound, WINDOW_FUNCTION_NAMES, WindowFrame};

use super::frame::convert_window_frame;
use super::named::{collect_named_windows, flatten_window_spec, resolve_named_def};
use super::nested::{lift_window_calls, refuse_window_in_window, whole_window_call};

/// Extract window function specifications from a SELECT's projection.
///
/// An item that is a window call gives one spec under the item's own name. A
/// window call inside an item's expression gives one spec under a working
/// key, which `convert_windowed_projection` reads.
pub fn extract_window_functions(
    select: &ast::Select,
    functions: &FunctionRegistry,
    scope: &TableScope,
) -> Result<Vec<WindowSpec>> {
    let named = collect_named_windows(&select.named_window)?;
    let mut specs = Vec::new();
    for (index, item) in select.projection.iter().enumerate() {
        let (expr, alias) = match item {
            // The projection names an unaliased item by `unaliased_item_name`
            // (`select/helpers.rs`). The window spec must carry the same
            // name, or its column never matches the projection.
            ast::SelectItem::UnnamedExpr(e) => (e, unaliased_item_name(e)),
            ast::SelectItem::ExprWithAlias { expr, alias } => (expr, normalize_ident(alias)),
            _ => continue,
        };
        if let Some(func) = whole_window_call(expr) {
            specs.push(convert_window_spec(func, &alias, functions, &named, scope)?);
        } else if let Some(lifted) = lift_window_calls(index, expr) {
            for (key, func) in &lifted.calls {
                specs.push(convert_window_spec(func, key, functions, &named, scope)?);
            }
        }
    }
    Ok(specs)
}

fn convert_window_spec(
    func: &ast::Function,
    alias: &str,
    functions: &FunctionRegistry,
    named: &HashMap<String, &ast::NamedWindowExpr>,
    scope: &TableScope,
) -> Result<WindowSpec> {
    refuse_window_in_window(func)?;
    if func.name.0.len() > 1 {
        let qualified: String = func
            .name
            .0
            .iter()
            .map(|p| match p {
                ast::ObjectNamePart::Identifier(ident) => ident.value.clone(),
                _ => String::new(),
            })
            .collect::<Vec<_>>()
            .join(".");
        return Err(SqlError::Unsupported {
            detail: format!(
                "schema-qualified window function name '{qualified}': {SCHEMA_QUALIFIED_MSG}"
            ),
        });
    }
    let name = match func.name.0.first() {
        Some(ast::ObjectNamePart::Identifier(ident)) => normalize_ident(ident),
        _ => String::new(),
    };

    // Reject unknown names at plan time. PostgreSQL permits aggregates as
    // windows, so accept either Window or Aggregate categories.
    match functions.lookup(&name).map(|m| m.category) {
        Some(FunctionCategory::Window) | Some(FunctionCategory::Aggregate) => {}
        Some(FunctionCategory::Scalar) => {
            return Err(SqlError::InvalidFunction {
                detail: format!(
                    "function '{name}() OVER ()' does not exist as a window function \
                     (it is a scalar function)"
                ),
            });
        }
        None => {
            return Err(SqlError::InvalidFunction {
                detail: format!("function '{name}() OVER ()' does not exist"),
            });
        }
    }
    // The registry also holds aggregates and timeseries functions the window
    // evaluators do not compute (`stddev`, `ts_rate`, ...).
    if !WINDOW_FUNCTION_NAMES.contains(&name.as_str()) {
        return Err(SqlError::InvalidFunction {
            detail: format!(
                "function '{name}() OVER ()' has no window evaluator; window functions are: {}",
                WINDOW_FUNCTION_NAMES.join(", ")
            ),
        });
    }

    reject_unsupported_window_modifiers(func, &name)?;

    let args = convert_window_args(func, &name, scope)?;
    validate_constant_args(&name, &args)?;

    // Resolve the OVER target into a flattened partition/order/frame.
    let flat = match &func.over {
        Some(ast::WindowType::WindowSpec(spec)) => {
            Some(flatten_window_spec(spec, named, &mut Vec::new())?)
        }
        Some(ast::WindowType::NamedWindow(ident)) => {
            let n = normalize_ident(ident);
            let mut seen = vec![n.clone()];
            let base = resolve_named_def(&n, named, &mut seen)?;
            Some(flatten_window_spec(base, named, &mut seen)?)
        }
        None => None,
    };

    let (partition_by, order_by, frame) = match flat {
        Some(flat) => {
            let pb = flat
                .partition_by
                .iter()
                .map(|e| convert_expr(e, &ColumnScope::Relations(scope)))
                .collect::<Result<Vec<_>>>()?;
            let ob = flat
                .order_by
                .iter()
                .map(|o| {
                    Ok(SortKey {
                        expr: convert_expr(&o.expr, &ColumnScope::Relations(scope))?,
                        ascending: sort_ascending(&o.options)?,
                        nulls_first: sort_nulls_first(&o.options)?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let frame = match &flat.frame {
                Some(f) => convert_window_frame(f, &ob)?,
                // PostgreSQL default: when ORDER BY is present, RANGE UNBOUNDED
                // PRECEDING TO CURRENT ROW; when no ORDER BY, the window covers
                // the whole partition (RANGE UNBOUNDED PRECEDING TO UNBOUNDED
                // FOLLOWING).
                None => {
                    if ob.is_empty() {
                        WindowFrame {
                            mode: "range".into(),
                            start: FrameBound::UnboundedPreceding,
                            end: FrameBound::UnboundedFollowing,
                        }
                    } else {
                        WindowFrame::default()
                    }
                }
            };
            (pb, ob, frame)
        }
        // Bare `OVER ()` with no spec — whole input is one window.
        None => (
            Vec::new(),
            Vec::new(),
            WindowFrame {
                mode: "range".into(),
                start: FrameBound::UnboundedPreceding,
                end: FrameBound::UnboundedFollowing,
            },
        ),
    };

    Ok(WindowSpec {
        function: name,
        args,
        partition_by,
        order_by,
        alias: alias.into(),
        frame,
    })
}

/// Reject window call modifiers (`FILTER`, `IGNORE/RESPECT NULLS`, `WITHIN
/// GROUP`, `DISTINCT`/`ALL`, argument `ORDER BY`, parameters, subquery args)
/// rather than silently dropping them and computing wrong window results.
fn reject_unsupported_window_modifiers(func: &ast::Function, name: &str) -> Result<()> {
    if func.filter.is_some() {
        return Err(SqlError::Unsupported {
            detail: format!(
                "FILTER clause in window function '{name}() OVER (...)' is not supported"
            ),
        });
    }
    if let Some(treatment) = &func.null_treatment {
        return Err(SqlError::Unsupported {
            detail: format!(
                "{treatment} modifier in window function '{name}() OVER (...)' is not supported"
            ),
        });
    }
    if !func.within_group.is_empty() {
        return Err(SqlError::Unsupported {
            detail: format!(
                "WITHIN GROUP clause in window function '{name}() OVER (...)' is not supported"
            ),
        });
    }
    if !matches!(func.parameters, ast::FunctionArguments::None) {
        return Err(SqlError::Unsupported {
            detail: format!(
                "function parameters in window function '{name}() OVER (...)' are not supported"
            ),
        });
    }
    Ok(())
}

/// Convert a window function's argument list.
///
/// Each argument is a full expression that the evaluator evaluates per row.
/// An argument or modifier the converter cannot represent is an error, never a
/// dropped modifier or argument: discarding one silently computes wrong window
/// values while still reporting success.
fn convert_window_args(
    func: &ast::Function,
    name: &str,
    scope: &TableScope,
) -> Result<Vec<SqlExpr>> {
    let mut args = match &func.args {
        ast::FunctionArguments::List(list) => {
            if let Some(treatment) = &list.duplicate_treatment {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "{treatment} modifier in window function '{name}() OVER (...)' is not supported"
                    ),
                });
            }
            if let Some(clause) = list.clauses.first() {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "argument clause '{clause}' in window function '{name}() OVER (...)' is not supported"
                    ),
                });
            }
            let mut args = Vec::with_capacity(list.args.len());
            for arg in &list.args {
                match arg {
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                        args.push(convert_expr(e, &ColumnScope::Relations(scope))?)
                    }
                    // `COUNT(*) OVER (...)` — a wildcard carries no value to evaluate.
                    // The evaluator counts frame rows when no argument is present.
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard)
                        if name == "count" && list.args.len() == 1 =>
                    {
                        args.push(SqlExpr::Wildcard)
                    }
                    other => {
                        return Err(SqlError::Unsupported {
                            detail: format!("argument form in '{name}() OVER (...)': {other:?}"),
                        });
                    }
                }
            }
            args
        }
        ast::FunctionArguments::None => Vec::new(),
        ast::FunctionArguments::Subquery(_) => {
            return Err(SqlError::Unsupported {
                detail: format!(
                    "subquery argument in window function '{name}() OVER (...)' is not supported"
                ),
            });
        }
    };
    crate::planner::compare_type::type_function_call(
        name,
        &mut args,
        &ColumnScope::Relations(scope),
    )?;
    args.retain(|a| !matches!(a, SqlExpr::Wildcard));
    Ok(args)
}

/// Reject a non-constant in the argument positions PostgreSQL requires to be
/// constant: the `LAG`/`LEAD` offset and default, the `NTILE` bucket count,
/// and the `NTH_VALUE` position.
///
/// The evaluator resolves these once per partition rather than per row. Left
/// unvalidated, a non-constant there falls back to the position's default and
/// silently answers a different query than the one asked.
fn validate_constant_args(name: &str, args: &[SqlExpr]) -> Result<()> {
    let constant_positions: &[usize] = match name {
        "lag" | "lead" => &[1, 2],
        "ntile" => &[0],
        "nth_value" => &[1],
        _ => return Ok(()),
    };

    for &pos in constant_positions {
        if let Some(arg) = args.get(pos) {
            if !is_constant_window_arg(arg) {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "argument {} of '{name}() OVER (...)' must be a constant",
                        pos + 1
                    ),
                });
            }
            if name == "ntile" && pos == 0 && ntile_arg_non_positive(arg) {
                return Err(SqlError::InvalidNtileArgument {
                    detail: "argument of ntile must be greater than zero".into(),
                });
            }
        }
    }
    Ok(())
}

/// True when `expr` is a literal or a negated literal (e.g. `-1`).
fn is_constant_window_arg(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Literal(_) => true,
        SqlExpr::UnaryOp {
            op: crate::types::UnaryOp::Neg,
            expr,
        } => matches!(expr.as_ref(), SqlExpr::Literal(_)),
        _ => false,
    }
}

/// True when a constant `ntile` bucket-count argument is numeric and `<= 0`.
fn ntile_arg_non_positive(expr: &SqlExpr) -> bool {
    use crate::types::{SqlValue, UnaryOp};
    match expr {
        SqlExpr::Literal(SqlValue::Int(n)) => *n <= 0,
        SqlExpr::Literal(SqlValue::Float(f)) => *f <= 0.0,
        SqlExpr::Literal(SqlValue::Decimal(d)) => *d <= rust_decimal::Decimal::ZERO,
        SqlExpr::UnaryOp {
            op: UnaryOp::Neg,
            expr,
        } => match expr.as_ref() {
            SqlExpr::Literal(SqlValue::Int(n)) => *n >= 0,
            SqlExpr::Literal(SqlValue::Float(f)) => *f >= 0.0,
            SqlExpr::Literal(SqlValue::Decimal(d)) => *d >= rust_decimal::Decimal::ZERO,
            _ => false,
        },
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::registry::FunctionRegistry;
    use crate::parser::statement::parse_sql;
    use crate::resolver::columns::test_support::open_scope;

    fn select_of(sql: &str) -> Box<ast::Select> {
        match parse_sql(sql).unwrap().into_iter().next().unwrap() {
            ast::Statement::Query(q) => match *q.body {
                ast::SetExpr::Select(s) => s,
                _ => panic!("not a SELECT"),
            },
            _ => panic!("not a query"),
        }
    }

    /// A registered aggregate or timeseries function the evaluators lack is
    /// refused here. It reaches the Data Plane otherwise.
    #[test]
    fn a_registered_function_with_no_window_evaluator_is_refused() {
        let reg = FunctionRegistry::new();
        for sql in [
            "SELECT stddev(x) OVER () AS s FROM t",
            "SELECT approx_count_distinct(x) OVER () AS s FROM t",
            "SELECT ts_rate(x) OVER (ORDER BY ts) AS s FROM t",
        ] {
            let select = select_of(sql);
            match extract_window_functions(&select, &reg, &open_scope("t")) {
                Err(SqlError::InvalidFunction { detail }) => {
                    assert!(detail.contains("no window evaluator"), "{sql}: {detail}");
                }
                other => panic!("{sql}: expected the refusal, got {other:?}"),
            }
        }
    }

    /// An unaliased window call carries the name the projection gives it.
    #[test]
    fn an_unaliased_window_call_is_named_by_its_lowered_text() {
        let reg = FunctionRegistry::new();
        for (sql, name) in [
            (
                "SELECT ROW_NUMBER() OVER (ORDER BY id) FROM t",
                "row_number() over (order by id)",
            ),
            (
                "SELECT RANK() OVER (ORDER BY id) FROM t",
                "rank() over (order by id)",
            ),
        ] {
            let select = select_of(sql);
            let specs = extract_window_functions(&select, &reg, &open_scope("t")).unwrap();
            assert_eq!(specs.len(), 1, "{sql}");
            assert_eq!(specs[0].alias, name, "{sql}");
        }
    }

    #[test]
    fn named_window_referenced_by_multiple_functions() {
        let reg = FunctionRegistry::new();
        let select = select_of(
            "SELECT first_value(price) OVER w AS o, last_value(price) OVER w AS c, sum(volume) OVER w AS v
             FROM ticks
             WINDOW w AS (PARTITION BY bucket ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
        );
        let specs = extract_window_functions(&select, &reg, &open_scope("ticks")).unwrap();
        assert_eq!(specs.len(), 3);
        for s in &specs {
            assert_eq!(
                s.partition_by.len(),
                1,
                "partition by must be resolved from WINDOW clause"
            );
            assert_eq!(
                s.order_by.len(),
                1,
                "order by must be resolved from WINDOW clause"
            );
            assert_eq!(s.frame.mode, "rows");
            assert!(matches!(s.frame.start, FrameBound::UnboundedPreceding));
            assert!(matches!(s.frame.end, FrameBound::UnboundedFollowing));
        }
    }

    #[test]
    fn undefined_named_window_is_rejected() {
        let reg = FunctionRegistry::new();
        let select = select_of("SELECT row_number() OVER missing AS r FROM t");
        let err = extract_window_functions(&select, &reg, &open_scope("ticks")).unwrap_err();
        assert!(
            format!("{err}").contains("missing"),
            "error must name the missing window: {err}"
        );
    }

    #[test]
    fn window_definition_referencing_another_resolves() {
        let reg = FunctionRegistry::new();
        let select = select_of(
            "SELECT sum(x) OVER w2 AS s FROM t WINDOW w1 AS (PARTITION BY a), w2 AS (w1 ORDER BY ts)",
        );
        let specs = extract_window_functions(&select, &reg, &open_scope("ticks")).unwrap();
        assert_eq!(specs.len(), 1);
        assert_eq!(
            specs[0].partition_by.len(),
            1,
            "PARTITION BY inherited from w1"
        );
        assert_eq!(specs[0].order_by.len(), 1, "ORDER BY added by w2");
    }

    #[test]
    fn circular_named_window_is_rejected() {
        let reg = FunctionRegistry::new();
        let select = select_of("SELECT sum(x) OVER w1 AS s FROM t WINDOW w1 AS (w2), w2 AS (w1)");
        let err = extract_window_functions(&select, &reg, &open_scope("ticks")).unwrap_err();
        assert!(
            format!("{err}").to_lowercase().contains("circular"),
            "got: {err}"
        );
    }

    #[test]
    fn ohlcv_shape_base_window_plus_derived_ordered_window() {
        // Mirrors nodedb-docs/use-cases/fintech-trading.rdx OHLCV bars:
        // a base `w` (PARTITION BY only) used by max/min/sum, and a derived
        // `w_ord` (= w + ORDER BY + frame) used by first_value/last_value.
        let reg = FunctionRegistry::new();
        let select = select_of(
            "SELECT first_value(price) OVER w_ord AS o, max(price) OVER w AS h,
                    min(price) OVER w AS l, last_value(price) OVER w_ord AS c, sum(volume) OVER w AS v
             FROM ticks
             WINDOW w     AS (PARTITION BY time_bucket('1m', ts), symbol),
                    w_ord AS (w ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
        );
        let specs = extract_window_functions(&select, &reg, &open_scope("ticks")).unwrap();
        assert_eq!(specs.len(), 5);
        for s in &specs {
            assert_eq!(
                s.partition_by.len(),
                2,
                "{}: partition inherited from w",
                s.function
            );
        }
        // first_value / last_value carry the ORDER BY + explicit frame from w_ord.
        for f in ["first_value", "last_value"] {
            let s = specs.iter().find(|s| s.function == f).unwrap();
            assert_eq!(s.order_by.len(), 1, "{f}: order by from w_ord");
            assert_eq!(s.frame.mode, "rows", "{f}: frame from w_ord");
            assert!(matches!(s.frame.start, FrameBound::UnboundedPreceding));
            assert!(matches!(s.frame.end, FrameBound::UnboundedFollowing));
        }
        // max / min / sum use the base w: no order, whole-partition frame.
        for f in ["max", "min", "sum"] {
            let s = specs.iter().find(|s| s.function == f).unwrap();
            assert!(s.order_by.is_empty(), "{f}: no order by");
            assert_eq!(s.frame.mode, "range");
            assert!(matches!(s.frame.start, FrameBound::UnboundedPreceding));
            assert!(matches!(s.frame.end, FrameBound::UnboundedFollowing));
        }
    }

    #[test]
    fn inline_window_referencing_named_inherits_partition() {
        let reg = FunctionRegistry::new();
        let select = select_of(
            "SELECT sum(x) OVER (w ORDER BY ts) AS s FROM t WINDOW w AS (PARTITION BY a)",
        );
        let specs = extract_window_functions(&select, &reg, &open_scope("ticks")).unwrap();
        assert_eq!(specs[0].partition_by.len(), 1);
        assert_eq!(specs[0].order_by.len(), 1);
    }

    fn strict_typed_scope() -> TableScope {
        use crate::resolver::columns::ResolvedTable;
        use crate::types::{CollectionInfo, ColumnInfo, EngineType, SqlDataType};

        let col = |name: &str, data_type: SqlDataType| ColumnInfo {
            name: name.into(),
            data_type,
            nullable: true,
            is_primary_key: false,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        };
        let info = CollectionInfo {
            name: "t".into(),
            engine: EngineType::DocumentStrict,
            columns: vec![col("id", SqlDataType::Int64), col("g", SqlDataType::String)],
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
            text_indexes: None,
            vector_indexes: None,
        };
        TableScope::single(ResolvedTable {
            name: info.name.clone(),
            alias: None,
            info,
        })
        .expect("single-relation scope")
    }

    #[test]
    fn window_args_validate_types_and_coerce_untyped_literals() {
        let reg = FunctionRegistry::new();
        let scope = strict_typed_scope();

        let bad_sum = select_of("SELECT sum(g) OVER () FROM t");
        assert!(matches!(
            extract_window_functions(&bad_sum, &reg, &scope),
            Err(SqlError::UndefinedFunctionSignature { .. })
        ));

        let bad_arity = select_of("SELECT row_number(1) OVER () FROM t");
        assert!(matches!(
            extract_window_functions(&bad_arity, &reg, &scope),
            Err(SqlError::UndefinedFunctionSignature { .. })
        ));

        let bad_ntile = select_of("SELECT ntile('bad') OVER () FROM t");
        assert!(matches!(
            extract_window_functions(&bad_ntile, &reg, &scope),
            Err(SqlError::InvalidTextRepresentation { .. })
        ));

        for sql in [
            "SELECT ntile(0) OVER () FROM t",
            "SELECT ntile(-1) OVER () FROM t",
        ] {
            let select = select_of(sql);
            assert!(
                matches!(
                    extract_window_functions(&select, &reg, &scope),
                    Err(SqlError::InvalidNtileArgument { .. })
                ),
                "{sql} must fail with InvalidNtileArgument (22014)"
            );
        }
        for sql in [
            "SELECT ntile(2) OVER () FROM t",
            "SELECT ntile(NULL) OVER () FROM t",
        ] {
            let select = select_of(sql);
            assert!(
                extract_window_functions(&select, &reg, &scope).is_ok(),
                "{sql} must succeed"
            );
        }

        let coerced_lag = select_of("SELECT lag(id, '1') OVER (ORDER BY id) AS prev FROM t");
        let specs = extract_window_functions(&coerced_lag, &reg, &scope).unwrap();
        assert!(matches!(
            specs[0].args.as_slice(),
            [
                SqlExpr::Column { .. },
                SqlExpr::Literal(crate::types::SqlValue::Int(1))
            ]
        ));

        let count_star = select_of("SELECT count(*) OVER () AS c FROM t");
        let specs = extract_window_functions(&count_star, &reg, &scope).unwrap();
        assert!(specs[0].args.is_empty());
    }

    #[test]
    fn unsupported_window_call_modifiers_are_rejected() {
        let reg = FunctionRegistry::new();
        let scope = open_scope("t");
        for (sql, expected_token) in [
            (
                "SELECT sum(x) FILTER (WHERE y > 0) OVER () FROM t",
                "FILTER",
            ),
            ("SELECT count(DISTINCT x) OVER () FROM t", "DISTINCT"),
            ("SELECT count(ALL x) OVER () FROM t", "ALL"),
            (
                "SELECT first_value(x) IGNORE NULLS OVER (ORDER BY y) FROM t",
                "IGNORE NULLS",
            ),
            (
                "SELECT first_value(x) RESPECT NULLS OVER (ORDER BY y) FROM t",
                "RESPECT NULLS",
            ),
            (
                "SELECT sum(x) WITHIN GROUP (ORDER BY y) OVER () FROM t",
                "WITHIN GROUP",
            ),
            ("SELECT sum(x ORDER BY y) OVER () FROM t", "ORDER BY"),
        ] {
            let select = select_of(sql);
            let err = extract_window_functions(&select, &reg, &scope).unwrap_err();
            match err {
                SqlError::Unsupported { detail } => {
                    assert!(
                        detail.contains(expected_token),
                        "{sql}: expected '{expected_token}' in error detail, got: {detail}"
                    );
                }
                other => panic!("{sql}: expected SqlError::Unsupported, got {other:?}"),
            }
        }
    }
}
