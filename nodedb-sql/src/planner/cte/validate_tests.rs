// SPDX-License-Identifier: Apache-2.0

use crate::error::SqlError;
use crate::types::EngineType;
use crate::valid_time::test_catalog::{one, plan};

/// A step that reads the CTE in a subquery is refused wherever the subquery
/// sits. Wrong value: a plan that reads the CTE's name as a collection.
/// Mutation: visit `select.selection` alone.
#[test]
fn a_self_reference_in_a_subquery_is_refused() {
    let catalog = one(EngineType::DocumentStrict, false);
    for step in [
        "SELECT e.id FROM t e JOIN r ON e.v = r.id WHERE e.v IN (SELECT id FROM r)",
        "SELECT (SELECT max(id) FROM r) FROM t e JOIN r ON e.v = r.id",
        "SELECT e.id FROM t e JOIN r ON e.v = r.id AND EXISTS (SELECT 1 FROM r)",
    ] {
        let sql = format!(
            "WITH RECURSIVE r(id) AS (SELECT id FROM t WHERE id = 1 UNION ALL {step}) \
             SELECT id FROM r"
        );
        let planned = plan(&sql, &catalog);
        assert!(
            matches!(planned, Err(SqlError::InvalidRecursiveSelfRef { .. })),
            "{sql}: {planned:?}"
        );
    }
}

/// The recursion follows one reference to the CTE.
#[test]
fn a_second_self_reference_is_refused() {
    let sql = "WITH RECURSIVE r(id) AS (SELECT id FROM t WHERE id = 1 UNION ALL \
               SELECT e.id FROM t e JOIN r ON e.v = r.id JOIN r s ON e.v = s.id) \
               SELECT id FROM r";
    let planned = plan(sql, &one(EngineType::DocumentStrict, false));
    assert!(
        matches!(planned, Err(SqlError::InvalidRecursiveSelfRef { .. })),
        "{planned:?}"
    );
}
