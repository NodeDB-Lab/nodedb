// SPDX-License-Identifier: Apache-2.0

use crate::error::{Result, SqlError};
use crate::types::*;
use crate::valid_time::test_catalog::{Catalog, collection, one, plan};

/// The recursion `sql` defines.
fn recursion(sql: &str, catalog: &Catalog) -> Result<RecursiveScanPlan> {
    match plan(sql, catalog)? {
        SqlPlan::Cte(cte) => match cte.definitions.into_iter().next() {
            Some((_, SqlPlan::RecursiveScan(plan))) => Ok(plan),
            other => panic!("{sql}: expected a recursive scan, got {other:?}"),
        },
        other => panic!("{sql}: expected a CTE, got {other:?}"),
    }
}

/// `r(id, v)` walked over `t` with `from` as the recursive arm's FROM clause
/// and everything after it.
fn walk(from: &str) -> String {
    format!(
        "WITH RECURSIVE r AS (SELECT id, v FROM t WHERE id = 1 \
         UNION ALL SELECT e.id, e.v FROM {from}) SELECT id FROM r"
    )
}

fn strict() -> Catalog {
    one(EngineType::DocumentStrict, false)
}

fn link() -> Option<(String, String)> {
    Some(("v".into(), "id".into()))
}

/// Every spelling of the one link plans the same recursion. Wrong value:
/// `None`, which walks the whole collection, or the pair reversed.
/// Mutation: drop the second branch of `column_link`.
#[test]
fn each_spelling_of_the_link_plans_it() {
    for from in [
        "t e JOIN r ON e.v = r.id",
        "t e INNER JOIN r ON r.id = e.v",
        "t e JOIN r ON (e.v = r.id)",
        "r JOIN t e ON e.v = r.id",
        "t e CROSS JOIN r WHERE e.v = r.id",
        "t e, r WHERE r.id = e.v",
        "t e JOIN r x ON e.v = x.id",
    ] {
        let plan = recursion(&walk(from), &strict()).unwrap_or_else(|e| panic!("{from}: {e}"));
        assert_eq!(plan.join_link, link(), "{from}");
        assert!(plan.recursive_filters.is_empty(), "{from}: {plan:?}");
        assert!(plan.step.filters.is_empty(), "{from}: {plan:?}");
    }
}

/// `USING` links the column both relations carry.
#[test]
fn using_links_the_shared_column() {
    let plan = recursion(&walk("t e JOIN r USING (v)"), &strict()).expect("plan");
    assert_eq!(plan.join_link, Some(("v".into(), "v".into())));
}

/// A second conjunct is kept, on the side that can evaluate it. Wrong value:
/// both lists empty, and the walk returns rows the statement excludes.
/// Mutation: `continue` for every conjunct after the link.
#[test]
fn the_other_conjuncts_are_kept() {
    let plan = recursion(
        &walk("t e JOIN r ON e.v = r.id AND e.v > 2 WHERE r.v < 9 AND e.id <> r.v"),
        &strict(),
    )
    .expect("plan");
    assert_eq!(plan.join_link, link());
    assert_eq!(plan.recursive_filters.len(), 1, "{plan:?}");
    assert_eq!(plan.step.filters.len(), 2, "{plan:?}");
}

/// A join the recursion cannot follow is refused. Wrong value: a plan with
/// no link, or one that drops the predicate.
/// Mutation: return `link: None` instead of the refusal in `plan_arm`.
#[test]
fn a_join_without_one_column_equality_is_refused() {
    for from in [
        "t e JOIN r ON e.v < r.id",
        "t e JOIN r ON e.v = r.id OR e.id = r.id",
        "t e JOIN r ON true",
        "t e JOIN r ON e.v + 1 = r.id",
        "t e JOIN r ON e.v = 1",
        "t e CROSS JOIN r",
        "t e NATURAL JOIN r",
        "t e JOIN r ON e.v = r.id JOIN t u ON u.id = e.id",
        "r",
    ] {
        let planned = recursion(&walk(from), &strict());
        assert!(
            matches!(
                planned,
                Err(SqlError::FeatureNotSupported { .. } | SqlError::UnknownTable { .. })
            ),
            "{from}: {planned:?}"
        );
    }
}

/// An outer join is refused whichever side the CTE is on.
#[test]
fn an_outer_join_is_refused() {
    for from in [
        "t e LEFT JOIN r ON e.v = r.id",
        "r LEFT JOIN t e ON e.v = r.id",
        "t e RIGHT JOIN r ON e.v = r.id",
        "t e FULL JOIN r ON e.v = r.id",
    ] {
        let planned = recursion(&walk(from), &strict());
        assert!(
            matches!(
                planned,
                Err(SqlError::FeatureNotSupported { .. } | SqlError::InvalidRecursiveSelfRef { .. })
            ),
            "{from}: {planned:?}"
        );
    }
}

/// The recursion reads one collection. Wrong value: a plan over `t` that
/// answers from the wrong collection.
/// Mutation: accept any name in `arm_relations`.
#[test]
fn another_collection_in_the_arm_is_refused() {
    let catalog = Catalog(vec![
        collection("t", EngineType::DocumentStrict, false),
        collection("u", EngineType::DocumentStrict, false),
    ]);
    let planned = recursion(&walk("u e JOIN r ON e.v = r.id"), &catalog);
    assert!(
        matches!(planned, Err(SqlError::FeatureNotSupported { .. })),
        "{planned:?}"
    );
}

/// The step carries the arm's SELECT list under the CTE's names. Wrong
/// value: an empty list, which returns the stored row.
/// Mutation: return `Vec::new()` for `ArmOutput::Columns`.
#[test]
fn the_step_carries_the_select_list() {
    let plan = recursion(
        "WITH RECURSIVE r(id, depth) AS (SELECT id, 0 FROM t WHERE id = 1 \
         UNION ALL SELECT e.id, r.depth + 1 FROM t e JOIN r ON e.v = r.id \
         WHERE r.depth < 3) SELECT id, depth FROM r",
        &strict(),
    )
    .expect("plan");
    let names: Vec<&str> = plan
        .step
        .projection
        .iter()
        .map(|p| match p {
            Projection::Computed { alias, .. } => alias.as_str(),
            other => panic!("expected a computed column, got {other:?}"),
        })
        .collect();
    assert_eq!(names, ["id", "depth"]);
    assert_eq!(plan.projection.len(), 2);
    assert_eq!(plan.step.filters.len(), 1);
}

/// One star in each arm returns stored rows.
#[test]
fn a_star_in_each_arm_reads_whole_rows() {
    let plan = recursion(
        "WITH RECURSIVE r AS (SELECT * FROM t WHERE id = 1 \
         UNION SELECT e.* FROM t e JOIN r ON e.v = r.id) SELECT * FROM r",
        &strict(),
    )
    .expect("plan");
    assert!(matches!(plan.projection.as_slice(), [Projection::Star]));
    assert!(plan.step.projection.is_empty());
}

/// Two arms of different width are refused with 42601.
/// Mutation: drop the length test in `plan_arm`.
#[test]
fn arms_of_different_width_are_refused() {
    let planned = recursion(
        "WITH RECURSIVE r AS (SELECT id, v FROM t WHERE id = 1 \
         UNION ALL SELECT e.id FROM t e JOIN r ON e.v = r.id) SELECT id FROM r",
        &strict(),
    );
    assert!(
        matches!(planned, Err(SqlError::Arity { .. })),
        "{planned:?}"
    );
}

/// A column neither relation holds is refused, never read as NULL.
#[test]
fn an_unknown_column_in_the_arm_is_refused() {
    let planned = recursion(
        "WITH RECURSIVE r AS (SELECT id, v FROM t WHERE id = 1 \
         UNION ALL SELECT e.id, r.nope FROM t e JOIN r ON e.v = r.id) SELECT id FROM r",
        &strict(),
    );
    assert!(
        matches!(planned, Err(SqlError::UnknownColumn { .. })),
        "{planned:?}"
    );
}

/// A clause the recursion does not run is refused in either arm. Wrong
/// value: a plan that drops it.
/// Mutation: return `Ok(())` from `refuse_unread_clauses`.
#[test]
fn an_unread_clause_is_refused_in_either_arm() {
    for (anchor, step) in [
        (
            "SELECT DISTINCT id, v FROM t",
            "SELECT e.id, e.v FROM t e JOIN r ON e.v = r.id",
        ),
        (
            "SELECT id, v FROM t",
            "SELECT DISTINCT e.id, e.v FROM t e JOIN r ON e.v = r.id",
        ),
        (
            "SELECT id, count(*) FROM t GROUP BY id",
            "SELECT e.id, e.v FROM t e JOIN r ON e.v = r.id",
        ),
        (
            "SELECT id, v FROM t",
            "SELECT e.id, max(e.v) FROM t e JOIN r ON e.v = r.id",
        ),
        (
            "SELECT id, v FROM t",
            "SELECT e.id, e.v FROM t e JOIN r ON e.v = r.id GROUP BY e.id, e.v",
        ),
        (
            "SELECT id, v FROM t",
            "SELECT e.id, row_number() OVER (ORDER BY e.id) FROM t e JOIN r ON e.v = r.id",
        ),
        (
            "SELECT id, v FROM t WHERE v IN (SELECT v FROM t)",
            "SELECT e.id, e.v FROM t e JOIN r ON e.v = r.id",
        ),
    ] {
        let sql =
            format!("WITH RECURSIVE r(id, v) AS ({anchor} UNION ALL {step}) SELECT id FROM r");
        let planned = recursion(&sql, &strict());
        assert!(
            matches!(planned, Err(SqlError::FeatureNotSupported { .. })),
            "{sql}: {planned:?}"
        );
    }
}

/// `SELECT ALL` is the default, not a DISTINCT.
/// Mutation: test `select.distinct.is_some()`.
#[test]
fn select_all_plans() {
    let sql = "WITH RECURSIVE r AS (SELECT ALL id, v FROM t WHERE id = 1 \
               UNION ALL SELECT ALL e.id, e.v FROM t e JOIN r ON e.v = r.id) SELECT id FROM r";
    assert!(recursion(sql, &strict()).is_ok());
}

/// Each engine a collection scan can read plans, and an array is refused.
#[test]
fn every_scannable_engine_plans() {
    for engine in [
        EngineType::DocumentSchemaless,
        EngineType::DocumentStrict,
        EngineType::KeyValue,
        EngineType::Columnar,
        EngineType::Spatial,
    ] {
        let planned = recursion(&walk("t e JOIN r ON e.v = r.id"), &one(engine, false));
        assert!(planned.is_ok(), "{engine:?}: {planned:?}");
    }
    let timeseries = "WITH RECURSIVE r AS (SELECT ts, v FROM t WHERE v = 1 \
                      UNION ALL SELECT e.ts, e.v FROM t e JOIN r ON e.v = r.v) SELECT v FROM r";
    let planned = recursion(timeseries, &one(EngineType::Timeseries, false));
    assert!(planned.is_ok(), "timeseries: {planned:?}");
    assert!(
        plan(
            &walk("t e JOIN r ON e.v = r.id"),
            &one(EngineType::Array, false)
        )
        .is_err()
    );
}
