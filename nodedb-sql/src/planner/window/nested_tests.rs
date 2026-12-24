// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::functions::registry::FunctionRegistry;
use crate::parser::statement::parse_sql;
use crate::planner::window::extract_window_functions;
use crate::resolver::columns::test_support::open_scope;
use crate::types::{SqlExpr, WindowSpec};

fn select_of(sql: &str) -> Box<ast::Select> {
    let statement = parse_sql(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .remove(0);
    let ast::Statement::Query(query) = statement else {
        panic!("{sql}: expected a query");
    };
    let ast::SetExpr::Select(select) = *query.body else {
        panic!("{sql}: expected a SELECT body");
    };
    select
}

fn plan(sql: &str) -> (Vec<Projection>, Vec<WindowSpec>) {
    let select = select_of(sql);
    let scope = open_scope("t");
    let projection = convert_windowed_projection(&select.projection, &scope)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let specs = extract_window_functions(&select, &FunctionRegistry::new(), &scope)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    (projection, specs)
}

/// Every unqualified column `expr` reads.
fn columns(expr: &SqlExpr) -> Vec<String> {
    crate::types::plan::referenced_columns(expr)
}

/// The expression reads the value its spec writes. Mutation: number the calls
/// apart on the two sides, and the expression reads NULL on every row.
#[test]
fn a_nested_window_call_reads_the_key_its_spec_writes() {
    for sql in [
        "SELECT ROW_NUMBER() OVER (ORDER BY id) + 1 AS n FROM t",
        "SELECT ROUND(AVG(a) OVER (), 2) AS n FROM t",
        "SELECT CAST(COUNT(*) OVER () AS TEXT) AS n FROM t",
        "SELECT CASE WHEN RANK() OVER (ORDER BY a) = 1 THEN 'x' ELSE 'y' END AS n FROM t",
        "SELECT COALESCE(LAG(a) OVER (ORDER BY id), 0) AS n FROM t",
    ] {
        let (projection, specs) = plan(sql);
        let [Projection::Computed { expr, alias }] = projection.as_slice() else {
            panic!("{sql}: {projection:?}");
        };
        assert_eq!(alias, "n", "{sql}");
        assert_eq!(specs.len(), 1, "{sql}");
        assert!(is_window_value_key(&specs[0].alias), "{sql}");
        assert_eq!(columns(expr), vec![specs[0].alias.clone()], "{sql}");
    }
}

#[test]
fn each_nested_call_takes_its_own_key() {
    let (projection, specs) = plan(
        "SELECT id, SUM(a) OVER () - MIN(a) OVER () AS spread, \
         MAX(a) OVER () + 1 AS top FROM t",
    );
    let names: Vec<&str> = specs.iter().map(|spec| spec.alias.as_str()).collect();
    assert_eq!(
        names,
        ["\0\0window_1_0", "\0\0window_1_1", "\0\0window_2_0"]
    );
    assert_eq!(projection.len(), 3);
}

/// An item that is itself a window call keeps its own name, with parentheses
/// too. Mutation: lift it as well, and `ORDER BY n` sorts by a working key.
#[test]
fn a_whole_window_call_is_not_lifted() {
    for (sql, name) in [
        ("SELECT ROW_NUMBER() OVER (ORDER BY id) AS n FROM t", "n"),
        ("SELECT (ROW_NUMBER() OVER (ORDER BY id)) AS n FROM t", "n"),
        (
            "SELECT (ROW_NUMBER() OVER (ORDER BY id)) FROM t",
            "(row_number() over (order by id))",
        ),
    ] {
        let (projection, specs) = plan(sql);
        assert_eq!(specs.len(), 1, "{sql}");
        assert_eq!(specs[0].alias, name, "{sql}");
        assert!(
            matches!(projection.as_slice(), [Projection::Computed { alias, .. }] if alias == name),
            "{sql}: {projection:?}"
        );
    }
}

/// An unaliased item shows the text the client wrote, never a working key.
#[test]
fn an_unaliased_item_is_named_by_its_written_text() {
    let (projection, _) = plan("SELECT ROW_NUMBER() OVER (ORDER BY id) + 1 FROM t");
    assert!(
        matches!(
            projection.as_slice(),
            [Projection::Computed { alias, .. }] if alias == "row_number() over (order by id) + 1"
        ),
        "{projection:?}"
    );
}

#[test]
fn a_window_inside_a_window_is_refused() {
    for sql in [
        "SELECT SUM(ROW_NUMBER() OVER ()) OVER () FROM t",
        "SELECT SUM(a) OVER (ORDER BY ROW_NUMBER() OVER ()) FROM t",
        "SELECT 1 + SUM(a) OVER (PARTITION BY RANK() OVER (ORDER BY a)) FROM t",
    ] {
        let select = select_of(sql);
        let refused = extract_window_functions(&select, &FunctionRegistry::new(), &open_scope("t"));
        assert!(
            matches!(refused, Err(SqlError::WindowingError { .. })),
            "{sql}: {refused:?}"
        );
    }
}

#[test]
fn a_window_inside_a_subquery_belongs_to_the_subquery() {
    let select = select_of(
        "SELECT (SELECT max(r) FROM (SELECT rank() OVER (ORDER BY v) r FROM u) x) + 1 FROM t",
    );
    assert!(!holds_window_call(&select.projection));
}
