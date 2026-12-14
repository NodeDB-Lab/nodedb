// SPDX-License-Identifier: Apache-2.0

//! Refusal of a temporal read clause on a write statement.

use super::error::ValidTimeWriteError;
use crate::error::Result;
use crate::temporal::TemporalScope;

/// Refuse `temporal` on a `statement` that writes `target`.
///
/// A write sets valid time through `_ts_valid_from` / `_ts_valid_until` in
/// its rows. `FOR VALID_TIME`, `FOR SYSTEM_TIME` and `AS OF` select what a
/// read sees, so a write that carries one is refused instead of ignoring it.
pub(crate) fn refuse_temporal_clause(
    statement: &'static str,
    target: &str,
    temporal: TemporalScope,
) -> Result<()> {
    if temporal.is_temporal() {
        return Err(ValidTimeWriteError::TemporalClause {
            statement,
            target: target.to_string(),
        }
        .into());
    }
    Ok(())
}

/// Refuse `temporal` on an `UPDATE`, `DELETE` or `MERGE` statement.
///
/// The refusal names the statement's target as the statement wrote it.
/// Every other statement kind passes.
pub(crate) fn refuse_temporal_clause_on(
    stmt: &sqlparser::ast::Statement,
    temporal: TemporalScope,
) -> Result<()> {
    use sqlparser::ast::{FromTable, SetExpr, Statement};
    match stmt {
        Statement::Query(query) => match query.body.as_ref() {
            SetExpr::Insert(inner)
            | SetExpr::Update(inner)
            | SetExpr::Delete(inner)
            | SetExpr::Merge(inner) => refuse_temporal_clause_on(inner, temporal),
            _ => Ok(()),
        },
        Statement::Update(update) => {
            refuse_temporal_clause("UPDATE", &update.table.to_string(), temporal)
        }
        Statement::Delete(delete) => {
            let tables = match &delete.from {
                FromTable::WithFromKeyword(tables) | FromTable::WithoutKeyword(tables) => tables,
            };
            let target = tables
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ");
            refuse_temporal_clause("DELETE", &target, temporal)
        }
        Statement::Merge(merge) => {
            refuse_temporal_clause("MERGE", &merge.table.to_string(), temporal)
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use crate::types::EngineType;
    use crate::valid_time::ValidTimeWriteError as Fault;
    use crate::valid_time::test_catalog::{Catalog, collection, refusal};

    fn two_documents() -> Catalog {
        Catalog(vec![
            collection("t", EngineType::DocumentSchemaless, true),
            collection("s", EngineType::DocumentSchemaless, true),
        ])
    }

    #[test]
    fn a_temporal_clause_on_merge_is_refused() {
        let fault = refusal(
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = 1 \
             FOR SYSTEM_TIME AS OF 5",
            &two_documents(),
        );
        assert!(
            matches!(
                fault,
                Fault::TemporalClause {
                    statement: "MERGE",
                    ..
                }
            ),
            "{fault}"
        );
    }

    /// A MERGE arm and an `UPDATE ... FROM` value read source rows at run
    /// time, so neither sets a valid-time column.
    #[test]
    fn merge_and_update_from_refuse_a_valid_column() {
        for sql in [
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET _ts_valid_from = 5",
            "MERGE INTO t USING s ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT (id, _ts_valid_from) VALUES (s.id, 5)",
            "UPDATE t SET _ts_valid_until = 5 FROM s WHERE t.id = s.id",
        ] {
            let fault = refusal(sql, &two_documents());
            assert!(
                matches!(fault, Fault::UnsupportedTarget { ref collection, .. } if collection == "t"),
                "{sql}: {fault}"
            );
        }
    }

    #[test]
    fn truncate_and_index_ddl_refuse_a_temporal_clause() {
        for sql in [
            "TRUNCATE t FOR SYSTEM_TIME AS OF 5",
            "CREATE INDEX i ON t (v) FOR SYSTEM_TIME AS OF 5",
            "DROP INDEX i FOR SYSTEM_TIME AS OF 5",
        ] {
            let fault = refusal(sql, &two_documents());
            assert!(
                matches!(fault, Fault::TemporalClause { .. }),
                "{sql}: {fault}"
            );
        }
    }
}
