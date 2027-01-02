// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::types::EngineType;
use crate::valid_time::test_catalog::{one, plan};

const WHOLE_ROW_ENGINES: [EngineType; 3] = [
    EngineType::DocumentStrict,
    EngineType::DocumentSchemaless,
    EngineType::Timeseries,
];

/// The body of the first definition of `sql`'s plan.
fn body(sql: &str, engine: EngineType) -> SqlPlan {
    match plan(sql, &one(engine, false)).expect("plans") {
        SqlPlan::Cte(CtePlan {
            mut definitions, ..
        }) => definitions.remove(0).1,
        other => panic!("{engine:?} {sql}: expected a definition, got {other:?}"),
    }
}

/// The SELECT list of a read of a stored relation.
fn read_list(plan: &SqlPlan) -> &[Projection] {
    match plan {
        SqlPlan::Scan { projection, .. }
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan { projection, .. }) => projection,
        other => panic!("expected a scan, got {other:?}"),
    }
}

fn evaluates(projection: &[Projection], name: &str) -> bool {
    projection
        .iter()
        .any(|p| matches!(p, Projection::Computed { alias, .. } if alias == name))
}

#[test]
fn a_nested_star_evaluates_its_items_in_a_tail() {
    for engine in WHOLE_ROW_ENGINES {
        let plan = body("SELECT b FROM (SELECT *, v + 1 AS b FROM t) d", engine);
        let SqlPlan::Subquery {
            input, projection, ..
        } = &plan
        else {
            panic!("{engine:?}: expected a tail, got {plan:?}");
        };
        assert!(evaluates(projection, "b"), "{engine:?}: {plan:?}");
        // A star over a closed schema is listed column by column.
        let listed: Vec<&str> = projection
            .iter()
            .filter_map(|item| match item {
                Projection::Column(name) | Projection::Computed { alias: name, .. } => {
                    Some(name.as_str())
                }
                _ => None,
            })
            .collect();
        let expected: &[&str] = match engine {
            EngineType::DocumentSchemaless => &["b"],
            EngineType::Timeseries => &["ts", "v", "b"],
            _ => &["id", "v", "b"],
        };
        assert_eq!(listed, expected, "{engine:?}: {plan:?}");
        assert!(read_list(input).is_empty(), "{engine:?}: {plan:?}");
    }
}

/// The Control Plane evaluates the statement's own items over its result.
#[test]
fn a_statement_star_keeps_its_items_for_the_control_plane() {
    for engine in WHOLE_ROW_ENGINES {
        let plan = plan("SELECT *, v + 1 AS b FROM t", &one(engine, false)).expect("plans");
        assert!(holds_cp_entry(read_list(&plan)), "{engine:?}: {plan:?}");
    }
}

/// A set operation evaluates each branch's items over that branch's rows. A
/// renamed column beside the star is one of them, so it has a value.
#[test]
fn a_set_operation_branch_keeps_its_items() {
    for engine in WHOLE_ROW_ENGINES {
        let plan = body(
            "SELECT b FROM (SELECT *, v AS w, v + 1 AS b FROM t UNION ALL \
             SELECT *, v AS w, v + 2 AS b FROM t) d",
            engine,
        );
        // Over closed schemas a tail names the rows of the operation.
        let operation = match &plan {
            SqlPlan::Subquery { input, .. } if engine != EngineType::DocumentSchemaless => input,
            other => other,
        };
        let SqlPlan::Union { inputs, .. } = operation else {
            panic!("{engine:?}: expected a union, got {plan:?}");
        };
        for branch in inputs {
            let later = |name: &str| {
                read_list(branch).iter().any(
                    |item| matches!(item, Projection::CpComputed { alias, .. } if alias == name),
                )
            };
            assert!(later("b"), "{engine:?}: {plan:?}");
            assert!(later("w"), "{engine:?}: {plan:?}");
        }
    }
}

/// The sort and the bound cut stored rows, so the scan applies them.
#[test]
fn a_sort_and_a_bound_stay_on_the_scan() {
    let plan = body(
        "SELECT b FROM (SELECT *, v + 1 AS b FROM t ORDER BY v LIMIT 2 OFFSET 1) d",
        EngineType::DocumentStrict,
    );
    let SqlPlan::Subquery {
        input,
        sort_keys: tail_keys,
        limit: None,
        offset: 0,
        ..
    } = &plan
    else {
        panic!("expected an unbounded tail, got {plan:?}");
    };
    assert!(tail_keys.is_empty());
    assert!(
        matches!(input.as_ref(), SqlPlan::Scan { sort_keys, limit: Some(2), offset: 1, .. }
            if sort_keys.len() == 1),
        "{plan:?}"
    );
}

/// DISTINCT compares evaluated rows and a window reads every row, so each
/// runs in the tail, and the bound runs after it.
#[test]
fn distinct_and_windows_run_in_the_tail_before_the_bound() {
    for (sql, distinct, windows) in [
        (
            "SELECT b FROM (SELECT DISTINCT *, v + 1 AS b FROM t LIMIT 2) d",
            true,
            0,
        ),
        (
            "SELECT b FROM (SELECT *, v + 1 AS b, row_number() OVER (ORDER BY v) AS rn \
             FROM t LIMIT 2) d",
            false,
            1,
        ),
    ] {
        let plan = body(sql, EngineType::DocumentStrict);
        let SqlPlan::Subquery {
            input,
            distinct: tail_distinct,
            window_functions,
            limit: Some(2),
            ..
        } = &plan
        else {
            panic!("{sql}: expected a bounded tail, got {plan:?}");
        };
        assert_eq!(*tail_distinct, distinct, "{sql}");
        assert_eq!(window_functions.len(), windows, "{sql}");
        assert!(
            matches!(input.as_ref(), SqlPlan::Scan { limit: None, distinct: false,
                window_functions, .. } if window_functions.is_empty()),
            "{sql}: {plan:?}"
        );
    }
}

/// A derived table over a derived table reads the inner one by name. Its own
/// items evaluate over the rows that read returns.
#[test]
fn a_star_over_a_nested_definition_evaluates_in_a_tail() {
    let plan = body(
        "SELECT c FROM (SELECT *, b + 1 AS c FROM (SELECT *, v + 1 AS b FROM t) i) o",
        EngineType::DocumentStrict,
    );
    let SqlPlan::Cte(CtePlan { definitions, outer }) = &plan else {
        panic!("expected a nested definition, got {plan:?}");
    };
    for (tail, alias) in [(&definitions[0].1, "b"), (outer.as_ref(), "c")] {
        assert!(
            matches!(tail, SqlPlan::Subquery { projection, .. } if evaluates(projection, alias)),
            "{alias}: {plan:?}"
        );
    }
}
