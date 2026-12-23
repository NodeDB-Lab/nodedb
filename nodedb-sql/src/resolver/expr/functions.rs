// SPDX-License-Identifier: Apache-2.0

use std::sync::LazyLock;

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::{SCHEMA_QUALIFIED_MSG, normalize_ident};
use crate::resolver::ColumnScope;
use crate::types::*;

use super::convert::convert_expr_depth;

/// Process-wide function registry backing the undefined-function gate in
/// [`convert_function_depth`]. `FunctionRegistry::new()` rebuilds the full
/// builtin table (aggregates + scalars) from scratch, so a fresh instance
/// per function-call site would redo that work on every call in every
/// statement; a lazily-initialized singleton amortizes it, mirroring
/// `planner::const_fold::DEFAULT_REGISTRY`.
static FUNCTION_REGISTRY: LazyLock<FunctionRegistry> = LazyLock::new(FunctionRegistry::new);

pub(super) fn convert_function_depth(
    func: &ast::Function,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<SqlExpr> {
    // Intercept PG FTS surface functions and lower them to pg_* internal names
    // before the generic path runs.
    if func.name.0.len() == 1 {
        let raw_name = match &func.name.0[0] {
            ast::ObjectNamePart::Identifier(ident) => ident.value.to_ascii_lowercase(),
            _ => String::new(),
        };
        if let Some(expr) = intercept_fts_function(&raw_name, func, depth, scope)? {
            return Ok(expr);
        }
    }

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
            detail: format!("schema-qualified function name '{qualified}': {SCHEMA_QUALIFIED_MSG}"),
        });
    }
    let name = func
        .name
        .0
        .iter()
        .map(|p| match p {
            ast::ObjectNamePart::Identifier(ident) => normalize_ident(ident),
            _ => String::new(),
        })
        .collect::<Vec<_>>()
        .join(".");

    // `current_schemas(bool)` — PostgreSQL catalog function returning TEXT[].
    // Fold to a literal array at parse time so `= ANY(current_schemas(...))` works
    // without threading session context into the data-plane evaluator.
    if (name == "current_schemas" || name == "current_schema")
        && let Some(expr) = intercept_catalog_function(&name, func, depth, scope)?
    {
        return Ok(expr);
    }

    // Plan-time existence gate: every special-form
    // interception above (FTS surface functions, catalog functions) has
    // already had its shot at `name` and returned early. Anything reaching
    // this point is a plain scalar/aggregate/window call that must be a
    // known builtin — `FunctionRegistry` is the single source of truth used
    // by aggregate/window classification and constant folding elsewhere in
    // this crate, so an unknown name here would otherwise flow through to
    // `SqlExpr::Function` and silently evaluate to `NULL` for every row at
    // runtime (`nodedb_query::functions::eval_function`'s fallback). Reject
    // it here instead, so the whole statement fails at plan time.
    if FUNCTION_REGISTRY.lookup(&name).is_none() {
        if let Some(udf) = crate::resolver::udf::lookup_user_function(&name) {
            let args = collect_function_args(&name, func, depth, scope)?;
            return crate::resolver::udf::resolve_udf_call(&udf, args);
        }
        return Err(SqlError::UndefinedFunction { name });
    }

    // Per-row gate. A sequence accessor is evaluated by the planner for a
    // FROM-less SELECT (`planner::catalog_expr_fold`) and a column DEFAULT
    // (`planner::defaults`), and by the Control Plane once per output row
    // for a SELECT-list item over a relation (the scope allows it there).
    // Every other row-scope clause (WHERE, ORDER BY, GROUP BY, HAVING, JOIN
    // ON, SET, aggregate and window arguments, subqueries) reaches the row
    // evaluator, which holds no sequence state and answers `NULL` for every
    // row. Refuse the call there so the statement fails at plan time.
    if scope.is_row_scope()
        && !scope.allows_cp_functions()
        && crate::functions::sequence_accessor::is_sequence_accessor(&name)
    {
        return Err(SqlError::SequencePerRowUnsupported { name });
    }

    let args = collect_function_args(&name, func, depth, scope)?;

    let distinct = match &func.args {
        ast::FunctionArguments::List(arg_list) => {
            matches!(
                arg_list.duplicate_treatment,
                Some(ast::DuplicateTreatment::Distinct)
            )
        }
        _ => false,
    };

    Ok(SqlExpr::Function {
        name,
        args,
        distinct,
    })
}

/// Intercept PG FTS surface functions and lower them to `pg_*` internal
/// function-call `SqlExpr` nodes.  Returns `Ok(None)` for non-FTS names.
///
/// `ts_rank_cd` is rejected with `SqlError::Unsupported` as per the
/// approved design.
fn intercept_fts_function(
    name: &str,
    func: &ast::Function,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<Option<SqlExpr>> {
    use crate::functions::fts_ops::pg_fts_funcs;

    if !matches!(
        name,
        "to_tsvector"
            | "to_tsquery"
            | "plainto_tsquery"
            | "phraseto_tsquery"
            | "websearch_to_tsquery"
            | "ts_rank"
            | "ts_rank_cd"
            | "ts_headline"
    ) {
        return Ok(None);
    }
    let args = collect_function_args(name, func, depth, scope)?;
    match name {
        "to_tsvector" => Ok(Some(SqlExpr::Function {
            name: "pg_to_tsvector".into(),
            args,
            distinct: false,
        })),
        "to_tsquery" => Ok(Some(pg_fts_funcs::lower_pg_to_tsquery(args))),
        "plainto_tsquery" => Ok(Some(pg_fts_funcs::lower_pg_plainto_tsquery(args))),
        "phraseto_tsquery" => Ok(Some(pg_fts_funcs::lower_phraseto_tsquery(args))),
        "websearch_to_tsquery" => Ok(Some(pg_fts_funcs::lower_pg_websearch_to_tsquery(args))),
        "ts_rank" => Ok(Some(SqlExpr::Function {
            name: "pg_ts_rank".into(),
            args,
            distinct: false,
        })),
        "ts_rank_cd" => Err(SqlError::Unsupported {
            detail: "ts_rank_cd is not supported; use ts_rank or bm25_score instead".into(),
        }),
        "ts_headline" => {
            let raw_args = match &func.args {
                ast::FunctionArguments::List(list) => list.args.as_slice(),
                _ => &[],
            };
            Ok(Some(pg_fts_funcs::lower_pg_ts_headline(raw_args, args)))
        }
        _ => Ok(None),
    }
}

/// Literal returned by `current_schema()` / bare `current_schema`.
pub(in crate::resolver::expr) fn current_schema_literal() -> SqlExpr {
    SqlExpr::Literal(SqlValue::String("public".into()))
}

/// Intercept PostgreSQL catalog functions and fold them to literal arrays.
///
/// `current_schemas(true)` → `ARRAY['pg_catalog', 'public']`
/// `current_schemas(false)` → `ARRAY['public']`
/// `current_schema()` → `'public'`
///
/// Returns `Ok(Some(expr))` when the function is folded, `Ok(None)` otherwise.
fn intercept_catalog_function(
    name: &str,
    func: &ast::Function,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<Option<SqlExpr>> {
    let args = collect_function_args(name, func, depth, scope)?;
    match name {
        "current_schemas" => {
            // Determine whether to include implicit schemas (pg_catalog).
            let include_implicit = match args.first() {
                Some(SqlExpr::Literal(SqlValue::Bool(b))) => *b,
                // Default to false when arg is missing or non-literal.
                _ => false,
            };
            let mut schemas: Vec<SqlExpr> = Vec::new();
            if include_implicit {
                schemas.push(SqlExpr::Literal(SqlValue::String("pg_catalog".into())));
            }
            schemas.push(SqlExpr::Literal(SqlValue::String("public".into())));
            Ok(Some(SqlExpr::ArrayLiteral(schemas)))
        }
        "current_schema" => Ok(Some(current_schema_literal())),
        _ => Ok(None),
    }
}

/// Functions whose raw `ast::Function` arguments are parsed by a downstream
/// planner pass that consumes named `key => value` options.
fn callee_consumes_named_args(name: &str) -> bool {
    name.eq_ignore_ascii_case("text_match")
        || name.eq_ignore_ascii_case("search")
        || name.eq_ignore_ascii_case("bm25_score")
        || name.eq_ignore_ascii_case("search_score")
        || name.eq_ignore_ascii_case("vector_distance")
        || name.eq_ignore_ascii_case("vector_cosine_distance")
        || name.eq_ignore_ascii_case("vector_neg_inner_product")
        || name.eq_ignore_ascii_case("__search_vector_distance__")
        || name.eq_ignore_ascii_case("graph_score")
}

/// Functions that accept a qualified wildcard (`table.*`) as a target field.
fn callee_accepts_qualified_wildcard(name: &str) -> bool {
    name.eq_ignore_ascii_case("text_match")
        || name.eq_ignore_ascii_case("search")
        || name.eq_ignore_ascii_case("bm25_score")
        || name.eq_ignore_ascii_case("search_score")
}

/// Collect function call arguments, converting each `Expr` to `SqlExpr`.
fn collect_function_args(
    name: &str,
    func: &ast::Function,
    depth: &mut usize,
    scope: &ColumnScope<'_>,
) -> Result<Vec<SqlExpr>> {
    if let Some(treatment) = &func.null_treatment {
        return Err(SqlError::FeatureNotSupported {
            detail: format!("{treatment} modifier in function '{name}()' is not supported"),
        });
    }
    if !func.within_group.is_empty() {
        return Err(SqlError::FeatureNotSupported {
            detail: format!("WITHIN GROUP clause in function '{name}()' is not supported"),
        });
    }
    match &func.args {
        ast::FunctionArguments::None => Ok(Vec::new()),
        ast::FunctionArguments::Subquery(_) => Err(SqlError::Unsupported {
            detail: "subquery in function args".into(),
        }),
        ast::FunctionArguments::List(arg_list) => {
            if let Some(clause) = arg_list.clauses.first() {
                return Err(SqlError::FeatureNotSupported {
                    detail: format!(
                        "argument clause '{clause}' in function '{name}()' is not supported"
                    ),
                });
            }
            let allow_named = callee_consumes_named_args(name);
            let allow_qualified_wildcard = callee_accepts_qualified_wildcard(name);
            let mut parsed = Vec::with_capacity(arg_list.args.len());
            for a in &arg_list.args {
                match a {
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => {
                        parsed.push(convert_expr_depth(e, depth, scope)?);
                    }
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Wildcard) => {
                        parsed.push(SqlExpr::Wildcard);
                    }
                    ast::FunctionArg::Unnamed(ast::FunctionArgExpr::QualifiedWildcard(_))
                        if allow_qualified_wildcard =>
                    {
                        parsed.push(SqlExpr::Wildcard);
                    }
                    ast::FunctionArg::Named {
                        arg: ast::FunctionArgExpr::Expr(e),
                        ..
                    }
                    | ast::FunctionArg::ExprNamed {
                        name: ast::Expr::Identifier(_),
                        arg: ast::FunctionArgExpr::Expr(e),
                        ..
                    } if allow_named => {
                        parsed.push(convert_expr_depth(e, depth, scope)?);
                    }
                    other => {
                        return Err(SqlError::FeatureNotSupported {
                            detail: format!("argument form in function '{name}()': {other:?}"),
                        });
                    }
                }
            }
            Ok(parsed)
        }
    }
}

#[cfg(test)]
mod tests {
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    use super::*;

    /// Parse `SELECT <expr>` and return the sole projection expression.
    fn parse_expr(sql: &str) -> ast::Expr {
        let stmts = Parser::parse_sql(&GenericDialect {}, sql).unwrap();
        match stmts.into_iter().next().unwrap() {
            ast::Statement::Query(q) => match *q.body {
                ast::SetExpr::Select(s) => match s.projection.into_iter().next().unwrap() {
                    ast::SelectItem::UnnamedExpr(e) => e,
                    ast::SelectItem::ExprWithAlias { expr, .. } => expr,
                    other => panic!("expected a bare/aliased expr projection, got {other:?}"),
                },
                _ => panic!("expected SELECT"),
            },
            _ => panic!("expected query"),
        }
    }

    /// Parse `SELECT <call>` and return the function-call AST node.
    fn function_ast(sql: &str) -> ast::Function {
        match parse_expr(sql) {
            ast::Expr::Function(f) => f,
            other => panic!("expected a function call expr, got {other:?}"),
        }
    }

    #[test]
    fn unknown_function_name_is_rejected() {
        let func = function_ast("SELECT totally_bogus_fn(1, 2)");
        let mut depth = 0;
        let err = convert_function_depth(&func, &mut depth, &ColumnScope::Unchecked).unwrap_err();
        match err {
            SqlError::UndefinedFunction { name } => assert_eq!(name, "totally_bogus_fn"),
            other => panic!("expected SqlError::UndefinedFunction, got {other:?}"),
        }
    }

    #[test]
    fn known_scalar_function_name_resolves() {
        let func = function_ast("SELECT upper('x')");
        let mut depth = 0;
        let expr = convert_function_depth(&func, &mut depth, &ColumnScope::Unchecked).unwrap();
        match expr {
            SqlExpr::Function { name, .. } => assert_eq!(name, "upper"),
            other => panic!("expected SqlExpr::Function, got {other:?}"),
        }
    }

    /// `func.name` is only lower-cased upstream (`normalize_ident`) for
    /// *unquoted* identifiers, so a quoted `"UPPER"` reaches the registry
    /// gate with its original case intact. The gate must still resolve it —
    /// `FunctionRegistry::lookup` case-folds internally — proving the
    /// existence check itself is case-insensitive, not merely riding on
    /// upstream normalization.
    #[test]
    fn function_lookup_is_case_insensitive() {
        let mut depth = 0;
        let lower = function_ast("SELECT upper('x')");
        let upper_quoted = function_ast(r#"SELECT "UPPER"('x')"#);
        assert!(
            convert_function_depth(&lower, &mut depth, &ColumnScope::Unchecked).is_ok(),
            "lowercase 'upper' must resolve"
        );
        assert!(
            convert_function_depth(&upper_quoted, &mut depth, &ColumnScope::Unchecked).is_ok(),
            "quoted 'UPPER' must still resolve via case-insensitive registry lookup"
        );
    }

    /// A FROM-less SELECT resolves against an empty relation set, where the
    /// planner evaluates the accessor through the catalog.
    #[test]
    fn a_sequence_accessor_resolves_without_a_relation() {
        let func = function_ast("SELECT nextval('s')");
        let mut depth = 0;
        let scope = crate::resolver::columns::TableScope::new();
        let expr = convert_function_depth(&func, &mut depth, &ColumnScope::Relations(&scope))
            .expect("a FROM-less sequence accessor must resolve");
        match expr {
            SqlExpr::Function { name, .. } => assert_eq!(name, "nextval"),
            other => panic!("expected SqlExpr::Function, got {other:?}"),
        }
    }

    /// A relation in scope makes the call per-row, which the row evaluator
    /// cannot serve, so the resolver refuses it.
    #[test]
    fn a_sequence_accessor_over_a_relation_is_refused() {
        let mut depth = 0;
        let outer = crate::resolver::columns::TableScope::new();
        let scope = crate::resolver::columns::TableScope::new().nested_in(outer);
        for call in [
            "SELECT nextval('s')",
            "SELECT currval('s')",
            "SELECT setval('s', 1)",
        ] {
            let func = function_ast(call);
            let err = convert_function_depth(&func, &mut depth, &ColumnScope::Relations(&scope))
                .unwrap_err();
            assert!(
                matches!(err, SqlError::SequencePerRowUnsupported { .. }),
                "expected SqlError::SequencePerRowUnsupported for {call}, got {err:?}"
            );
        }
    }

    /// A SELECT-list scope that allows Control-Plane functions resolves the
    /// accessor over a relation; a scope nested inside it does not inherit
    /// the allowance.
    #[test]
    fn a_cp_allowing_scope_resolves_the_accessor_and_a_nested_scope_refuses() {
        let mut depth = 0;
        let func = function_ast("SELECT nextval('s')");
        let allowed =
            crate::resolver::columns::test_support::open_scope("t").allowing_cp_functions();
        assert!(allowed.is_row_scope());
        let expr = convert_function_depth(&func, &mut depth, &ColumnScope::Relations(&allowed))
            .expect("a SELECT-list accessor over a relation must resolve");
        assert!(matches!(expr, SqlExpr::Function { ref name, .. } if name == "nextval"));

        let nested = crate::resolver::columns::TableScope::new().nested_in(allowed);
        let err = convert_function_depth(&func, &mut depth, &ColumnScope::Relations(&nested))
            .unwrap_err();
        assert!(matches!(err, SqlError::SequencePerRowUnsupported { .. }));
    }

    #[test]
    fn ts_headline_normalizes_all_four_overloads_to_canonical_order() {
        let resolve = |sql: &str| {
            let func = function_ast(sql);
            let mut d = 0;
            match convert_function_depth(&func, &mut d, &ColumnScope::Unchecked).expect(sql) {
                SqlExpr::Function { name, args, .. } => {
                    assert_eq!(name, "pg_ts_headline", "{sql}");
                    args
                }
                other => panic!("expected SqlExpr::Function for `{sql}`, got {other:?}"),
            }
        };

        // 2 args: (doc, query)
        let args = resolve("SELECT ts_headline('The quick fox', 'fox')");
        assert_eq!(args.len(), 2);
        assert!(matches!(&args[0], SqlExpr::Literal(SqlValue::String(v)) if v == "The quick fox"));
        assert!(matches!(&args[1], SqlExpr::Literal(SqlValue::String(v)) if v == "fox"));

        // 4 args: (config, doc, query, options) -> (doc, query, options, config)
        let args = resolve(
            "SELECT ts_headline('english', 'The quick fox', to_tsquery('fox'), 'StartSel=<<')",
        );
        assert_eq!(args.len(), 4);
        assert!(matches!(&args[0], SqlExpr::Literal(SqlValue::String(v)) if v == "The quick fox"));
        assert!(matches!(&args[1], SqlExpr::Function { name, .. } if name == "pg_to_tsquery"));
        assert!(matches!(&args[2], SqlExpr::Literal(SqlValue::String(v)) if v == "StartSel=<<"));
        assert!(matches!(&args[3], SqlExpr::Literal(SqlValue::String(v)) if v == "english"));

        // 3 args config-first (known config, ::regconfig, ::tsquery / to_tsquery)
        for sql in [
            "SELECT ts_headline('english', 'The quick fox', 'fox')",
            "SELECT ts_headline('pg_catalog.simple', 'The quick fox', 'fox')",
            "SELECT ts_headline('bogus_cfg'::regconfig, 'The quick fox', 'fox')",
            "SELECT ts_headline('bogus_cfg', 'The quick fox', to_tsquery('fox'))",
            "SELECT ts_headline('english', 'The quick fox', 'fox'::tsquery)",
        ] {
            let args = resolve(sql);
            assert_eq!(args.len(), 4, "{sql}");
            assert!(
                matches!(&args[0], SqlExpr::Literal(SqlValue::String(v)) if v == "The quick fox"),
                "{sql}: {args:?}"
            );
            assert!(
                matches!(&args[2], SqlExpr::Literal(SqlValue::String(v)) if v.is_empty()),
                "omitted options must normalize to empty string for `{sql}`"
            );
        }

        // 3 args doc-first (doc, query, options)
        for sql in [
            "SELECT ts_headline('The quick fox', to_tsquery('fox'), 'StartSel=<<')",
            "SELECT ts_headline('The quick fox', 'fox', 'StartSel=<<, StopSel=>>')",
            "SELECT ts_headline('english', 'english text', 'StartSel=<<')",
            "SELECT ts_headline('The quick fox', 'fox', NULL)",
        ] {
            let args = resolve(sql);
            assert_eq!(args.len(), 3, "{sql}");
            assert!(
                matches!(&args[0], SqlExpr::Literal(SqlValue::String(_))),
                "{sql}: {args:?}"
            );
        }
    }

    #[test]
    fn unsupported_scalar_function_arg_forms_are_rejected() {
        let pg_func = |sql: &str| {
            let stmts = crate::parser::statement::parse_sql(sql).unwrap();
            match stmts.into_iter().next().unwrap() {
                ast::Statement::Query(q) => match *q.body {
                    ast::SetExpr::Select(s) => match s.projection.into_iter().next().unwrap() {
                        ast::SelectItem::UnnamedExpr(ast::Expr::Function(f)) => f,
                        other => panic!("expected function expr, got {other:?}"),
                    },
                    _ => panic!("expected SELECT"),
                },
                _ => panic!("expected query"),
            }
        };

        for sql in [
            "SELECT upper(nosuch => 'x')",
            "SELECT upper(t.*)",
            "SELECT upper('x' ORDER BY y)",
            "SELECT ts_headline(doc => 'a', query => 'b')",
        ] {
            let func = pg_func(sql);
            let mut depth = 0;
            let err =
                convert_function_depth(&func, &mut depth, &ColumnScope::Unchecked).unwrap_err();
            assert!(
                matches!(err, SqlError::FeatureNotSupported { .. }),
                "{sql}: expected SqlError::FeatureNotSupported, got {err:?}"
            );
        }

        // Functions whose downstream planners consume named options or qualified
        // wildcards still pass resolver arg collection.
        for sql in [
            "SELECT bm25_score(body, 'x', mode => 'and', fuzzy => true)",
            "SELECT bm25_score(docs.*, 'x')",
            "SELECT graph_score(id, 'n1', depth => 2)",
        ] {
            let func = pg_func(sql);
            let mut depth = 0;
            convert_function_depth(&func, &mut depth, &ColumnScope::Unchecked)
                .unwrap_or_else(|e| panic!("{sql}: expected Ok, got {e:?}"));
        }
    }

    #[test]
    fn a_null_treatment_on_a_scalar_call_is_refused() {
        let func = function_ast("SELECT upper(x) IGNORE NULLS");
        let mut depth = 0;
        let err = convert_function_depth(&func, &mut depth, &ColumnScope::Unchecked).unwrap_err();
        let SqlError::FeatureNotSupported { detail } = err else {
            panic!("expected FeatureNotSupported, got {err:?}");
        };
        assert_eq!(
            detail,
            "IGNORE NULLS modifier in function 'upper()' is not supported"
        );
    }

    #[test]
    fn a_within_group_clause_on_a_scalar_call_is_refused() {
        let func = function_ast("SELECT upper(x) WITHIN GROUP (ORDER BY x)");
        let mut depth = 0;
        let err = convert_function_depth(&func, &mut depth, &ColumnScope::Unchecked).unwrap_err();
        let SqlError::FeatureNotSupported { detail } = err else {
            panic!("expected FeatureNotSupported, got {err:?}");
        };
        assert_eq!(
            detail,
            "WITHIN GROUP clause in function 'upper()' is not supported"
        );
    }
}
