// SPDX-License-Identifier: Apache-2.0

//! Parse `ALTER COLLECTION ... ADD COLUMN ... MATERIALIZED_SUM`.

use super::super::clause::ClauseCursor;
use crate::ddl_ast::statement::AlterCollectionOp;
use crate::error::SqlError;

/// Grammar quoted back to the client whenever a `MATERIALIZED_SUM` clause is
/// present but malformed.
const MATERIALIZED_SUM_SYNTAX: &str = "syntax: ALTER COLLECTION <target> ADD COLUMN <col> <type> \
     MATERIALIZED_SUM SOURCE <source> ON <source>.<col> = <target>.<col> VALUE <source>.<col>";

/// Build a `MATERIALIZED_SUM` parse error naming the clause that failed.
fn materialized_sum_error(what: &str) -> SqlError {
    SqlError::Parse {
        detail: format!("MATERIALIZED_SUM: {what}. {MATERIALIZED_SUM_SYNTAX}"),
    }
}

/// Parse `ADD [COLUMN] <col> <type> [AS] MATERIALIZED_SUM SOURCE <src>
/// ON <src>.<col> = <target>.<col> VALUE <src>.<col>` into a typed
/// [`AlterCollectionOp::AddMaterializedSum`].
///
/// Returns a typed parse error if any required keyword is absent, rather than
/// declining the statement: no other route handles `MATERIALIZED_SUM`, so
/// declining would surface an error about the `COLLECTION` keyword instead of
/// about the clause the user actually got wrong.
pub(super) fn parse_materialized_sum(
    c: &mut ClauseCursor<'_, '_>,
    collection_name: &str,
) -> Result<AlterCollectionOp, SqlError> {
    let fail = |what: &str| materialized_sum_error(what);
    c.expect_keyword("ADD")
        .map_err(|_| fail("missing ADD [COLUMN] clause"))?;
    c.eat_keyword("COLUMN");
    let target_column = c
        .name("column")
        .map_err(|_| fail("missing target column name"))?;

    // The column is real — it is read back with a plain SELECT and written by
    // every maintenance write — so a type is required.
    if c.peek_keyword("MATERIALIZED_SUM") || c.peek_keyword("AS") || c.peek_keyword("DEFAULT") {
        return Err(fail("missing target column type"));
    }
    let target_column_type = c
        .raw_until(
            "column type",
            &[&["AS", "MATERIALIZED_SUM"], &["MATERIALIZED_SUM"]],
        )
        .map_err(|_| fail("missing target column type"))?
        .to_string();
    c.eat_keyword("AS");
    c.expect_keyword("MATERIALIZED_SUM")
        .map_err(|_| fail("MATERIALIZED_SUM must follow the column type"))?;
    if !c.eat_keyword("SOURCE") {
        return Err(fail("missing SOURCE keyword"));
    }
    let source_collection = c
        .name("source collection")
        .map_err(|_| fail("missing source collection name"))?;
    if !c.eat_keyword("ON") {
        return Err(fail("missing ON clause"));
    }
    let on_clause = c
        .raw_until("ON", &[&["VALUE"]])
        .map_err(|_| fail("missing ON clause"))?;
    let target_collection = collection_name.to_lowercase();
    let (join_column, target_join_column) =
        extract_on_columns(on_clause, &source_collection, &target_collection).ok_or_else(|| {
            fail(&format!(
                "the ON clause must equate a column of '{source_collection}' with a column of \
                 '{target_collection}', each written <collection>.<column>, got '{}'",
                on_clause.trim()
            ))
        })?;
    if !c.eat_keyword("VALUE") {
        return Err(fail("missing VALUE keyword"));
    }
    let value_raw = c.rest();
    let value_expr = extract_value_expr(value_raw, &source_collection).ok_or_else(|| {
        fail("VALUE must be a single column reference; use a pre-computed column for expressions")
    })?;

    Ok(AlterCollectionOp::AddMaterializedSum {
        target_collection,
        target_column,
        target_column_type,
        source_collection,
        join_column,
        target_join_column,
        value_expr,
    })
}

/// The `(source column, target column)` of `<source>.<col> = <target>.<col>`,
/// written in either side order. `None` unless the clause is one equality
/// between one column of each collection.
fn extract_on_columns(
    join_clause: &str,
    source_coll: &str,
    target_coll: &str,
) -> Option<(String, String)> {
    let (left, right) = join_clause.split_once('=')?;
    let left = left.trim().to_lowercase();
    let right = right.trim().to_lowercase();
    let column_of = |side: &str, collection: &str| {
        let column = side
            .strip_prefix(&collection.to_lowercase())?
            .strip_prefix('.')?;
        (!column.is_empty() && column.chars().all(|ch| ch.is_alphanumeric() || ch == '_'))
            .then(|| column.to_string())
    };
    column_of(&left, source_coll)
        .zip(column_of(&right, target_coll))
        .or_else(|| column_of(&right, source_coll).zip(column_of(&left, target_coll)))
}

/// Extract the value column — a simple column reference or qualified
/// `source.column`. Returns `None` for an expression, which requires a
/// pre-computed column.
fn extract_value_expr(expr_str: &str, source_coll: &str) -> Option<String> {
    let lower = expr_str.trim().to_lowercase();
    let prefix = format!("{source_coll}.");
    let col_name = lower.strip_prefix(&prefix).unwrap_or(&lower).to_string();
    (!col_name.is_empty() && col_name.chars().all(|c| c.is_alphanumeric() || c == '_'))
        .then_some(col_name)
}

#[cfg(test)]
mod tests {
    use super::super::super::clause::tokenize;
    use super::*;

    fn sum_with_on(on: &str) -> Result<AlterCollectionOp, SqlError> {
        let sql = format!(
            "ALTER COLLECTION accounts ADD COLUMN balance DECIMAL \
             MATERIALIZED_SUM SOURCE entries ON {on} VALUE entries.amount"
        );
        let toks = tokenize(&sql);
        let mut c = ClauseCursor::new(&sql, &toks, "ALTER COLLECTION");
        c.expect_keywords(&["ALTER", "COLLECTION"]).expect("prefix");
        let name = c.name("collection").expect("name");
        parse_materialized_sum(&mut c, &name)
    }

    #[test]
    fn on_clause_is_read_in_either_side_order() {
        for on in [
            "entries.acct = accounts.code",
            "accounts.code = entries.acct",
        ] {
            let parsed = sum_with_on(on).expect(on);
            assert!(
                matches!(
                    &parsed,
                    AlterCollectionOp::AddMaterializedSum {
                        join_column,
                        target_join_column,
                        ..
                    } if join_column == "acct" && target_join_column == "code"
                ),
                "{on}: {parsed:?}"
            );
        }
    }

    #[test]
    fn on_clause_without_one_column_of_each_collection_is_refused() {
        for on in [
            "entries.acct = entries.id",
            "accounts.acct = accounts.id",
            "zz.acct = accounts.id",
            "entries.acct = zz.id",
            "acct = id",
            "accounts.id = acct",
            "entries.acct = id",
            "entries.acct = accounts.id AND entries.b = accounts.b",
            "entries.acct = accounts.",
        ] {
            let error = sum_with_on(on).expect_err(on);
            let SqlError::Parse { detail } = error else {
                panic!("{on}: expected a parse error");
            };
            assert!(detail.contains(&format!("got '{on}'")), "{on}: {detail}");
        }
    }
}
