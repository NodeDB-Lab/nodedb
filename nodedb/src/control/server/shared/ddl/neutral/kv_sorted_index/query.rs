// SPDX-License-Identifier: BUSL-1.1

//! The sorted-index read functions: `RANK`, `TOPK`, `RANGE`, `SORTED_COUNT`.
//!
//! Each names an index and returns keys, ranks, or counts drawn from the
//! collection it was built over, so each resolves that collection and gates on
//! it before a plan is built (see [`super::gate`]). The native sorted-index
//! read opcodes run through [`run_read`] too, so both protocols gate, route and
//! see the caller's transaction the same way.

use crate::bridge::envelope::Response;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::state::SharedState;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::{PhysicalPlan, SortedIndexRead};

use super::super::super::result::{DdlError, DdlResult};
use super::dispatch::{
    RANK_COLUMNS, SORTED_COUNT_COLUMNS, SortedIndexTarget, dispatch_read, respond_json,
    respond_rows,
};
use super::gate::gate_read;
use super::parse::{ddl_err, parse_function_args, parse_score_arg, unquote};
use super::txn_read::{ReadScope, plan_read};

/// What a read delivers instead of row bodies, for the refusal message.
fn what(read: &SortedIndexRead) -> &'static str {
    match read {
        SortedIndexRead::Rank { .. } => {
            "RANK(), which returns a position in the sorted index rather than rows"
        }
        SortedIndexRead::TopK { .. } => {
            "TOPK(), which returns the sorted index's ranked keys rather than rows"
        }
        SortedIndexRead::Range { .. } => {
            "RANGE(), which returns the sorted index's ranked keys rather than rows"
        }
        SortedIndexRead::Count => {
            "SORTED_COUNT(), which returns a count over the sorted index rather than rows"
        }
        SortedIndexRead::Score { .. } => {
            "a sorted-index score read, which returns a sort key rather than rows"
        }
    }
}

/// Gate, plan and dispatch one sorted-index read.
///
/// Gated on the index's owning collection, routed to the core that holds its
/// rows, and run in the caller's transaction when one is open. Returns the
/// plan that ran and the Data Plane reply.
pub(crate) async fn run_read(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    txn_ctx: &DmlTxnCtx<'_>,
    index_name: &str,
    read: SortedIndexRead,
) -> Result<(String, PhysicalPlan, Response), DdlError> {
    let collection =
        gate_read(state, identity, database_id, index_name, what(&read), &read).await?;
    // Inside a client block the read ranks the block's snapshot.
    let snapshot = txn_ctx.txn_snapshot(state).await.map_err(|error| {
        let (_, sqlstate, message) =
            crate::control::server::pgwire::types::error_to_sqlstate(&error);
        ddl_err(sqlstate, message)
    })?;
    let sorted = plan_read(
        &ReadScope {
            txn_ctx,
            tenant_id: identity.tenant_id,
            database_id,
            collection: &collection,
            index_name,
            snapshot,
        },
        read,
    );
    let plan = sorted.plan.clone();
    let response = dispatch_read(
        state,
        &SortedIndexTarget {
            tenant_id: identity.tenant_id,
            database_id,
            collection: &collection,
        },
        sorted,
    )
    .await?;
    Ok((collection, plan, response))
}

/// Handle `SELECT RANK(index_name, 'key_value')`
pub async fn select_rank(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let args = parse_function_args(sql)?;
    if args.len() < 2 {
        return Err(ddl_err(
            "42601",
            "RANK requires 2 arguments: (index_name, key_value)",
        ));
    }

    // A string literal is data: the index name resolves exactly as written,
    // with no case folding.
    let index_name = unquote(&args[0]);
    let primary_key = unquote(&args[1]).into_bytes();

    let read = SortedIndexRead::Rank { primary_key };
    let (_, _, response) =
        run_read(state, identity, database_id, txn_ctx, &index_name, read).await?;
    Ok(respond_json(&response, RANK_COLUMNS[0].name))
}

/// Handle `SELECT * FROM TOPK(index_name, k)`, `SELECT key FROM TOPK(...)`,
/// or `SELECT TOPK(index_name, k)`.
pub async fn select_topk(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let projection = parse_ranked_projection(sql, "TOPK")?;
    let args = parse_function_args(sql)?;
    if args.len() < 2 {
        return Err(ddl_err(
            "42601",
            "TOPK requires 2 arguments: (index_name, k)",
        ));
    }

    // A string literal is data: the index name resolves exactly as written,
    // with no case folding.
    let index_name = unquote(&args[0]);
    let k: u32 = args[1].trim().parse().map_err(|_| {
        ddl_err(
            "42601",
            format!("TOPK: k must be a positive integer, got '{}'", args[1]),
        )
    })?;

    let read = SortedIndexRead::TopK { k };
    let (collection, _, response) =
        run_read(state, identity, database_id, txn_ctx, &index_name, read).await?;
    respond_rows(
        state,
        identity,
        database_id,
        &collection,
        &response,
        projection.as_deref(),
    )
}

/// Handle `SELECT * FROM RANGE(index_name, score_min, score_max)` or projected
/// columns from `RANGE(...)`.
pub async fn select_range(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let projection = parse_ranked_projection(sql, "RANGE")?;
    let args = parse_function_args(sql)?;
    if args.len() < 3 {
        return Err(ddl_err(
            "42601",
            "RANGE requires 3 arguments: (index_name, score_min, score_max)",
        ));
    }

    // A string literal is data: the index name resolves exactly as written,
    // with no case folding.
    let index_name = unquote(&args[0]);
    let read = SortedIndexRead::Range {
        score_min: parse_score_arg(&args[1]),
        score_max: parse_score_arg(&args[2]),
    };
    let (collection, _, response) =
        run_read(state, identity, database_id, txn_ctx, &index_name, read).await?;
    respond_rows(
        state,
        identity,
        database_id,
        &collection,
        &response,
        projection.as_deref(),
    )
}

/// Handle `SELECT SORTED_COUNT(index_name)`
pub async fn select_sorted_count(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
    txn_ctx: &DmlTxnCtx<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let args = parse_function_args(sql)?;
    if args.is_empty() {
        return Err(ddl_err(
            "42601",
            "SORTED_COUNT requires 1 argument: (index_name)",
        ));
    }

    // A string literal is data: the index name resolves exactly as written,
    // with no case folding.
    let index_name = unquote(&args[0]);
    let (_, _, response) = run_read(
        state,
        identity,
        database_id,
        txn_ctx,
        &index_name,
        SortedIndexRead::Count,
    )
    .await?;
    Ok(respond_json(&response, SORTED_COUNT_COLUMNS[0].name))
}

/// Parse the projection list of `SELECT <cols> FROM TOPK/RANGE(...)`.
/// Returns `Ok(None)` for `SELECT TOPK(...)` or `SELECT * FROM ...`.
pub(crate) fn parse_ranked_projection(
    sql: &str,
    fn_name: &str,
) -> Result<Option<Vec<&'static str>>, DdlError> {
    let trimmed = sql.trim();
    let Some(after_select) = nodedb_types::strip_prefix_ascii_case_insensitive(trimmed, "SELECT")
    else {
        return Ok(None);
    };
    let after_select = after_select.trim_start();
    let Some(from_pos) = find_from_keyword(after_select) else {
        return Ok(None);
    };
    let select_list = after_select[..from_pos].trim();
    if select_list == "*" {
        return Ok(None);
    }
    let mut cols = Vec::new();
    for raw in select_list.split(',') {
        let item = raw.trim().trim_matches('"');
        if item == "*" {
            return Err(ddl_err(
                "42601",
                format!("cannot mix '*' with explicit columns in {fn_name} projection"),
            ));
        } else if item.eq_ignore_ascii_case("rank") {
            if cols.contains(&"rank") {
                return Err(ddl_err(
                    "42601",
                    format!("duplicate column 'rank' in {fn_name} projection"),
                ));
            }
            cols.push("rank");
        } else if item.eq_ignore_ascii_case("key") {
            if cols.contains(&"key") {
                return Err(ddl_err(
                    "42601",
                    format!("duplicate column 'key' in {fn_name} projection"),
                ));
            }
            cols.push("key");
        } else {
            return Err(ddl_err(
                "42703",
                format!("column '{item}' does not exist in {fn_name} result"),
            ));
        }
    }
    if cols.is_empty() {
        return Ok(None);
    }
    Ok(Some(cols))
}

/// Return static column specs for `Describe` on `TOPK(...)` or `RANGE(...)`.
pub(crate) fn describe_ranked_columns(
    sql: &str,
    fn_name: &str,
) -> &'static [crate::control::server::response_shape::types::ColumnSpec] {
    use super::dispatch::{KEY_ONLY_COLUMNS, KEY_RANK_COLUMNS, RANK_COLUMNS, RANKED_KEYS_COLUMNS};
    match parse_ranked_projection(sql, fn_name) {
        Ok(Some(cols)) => match cols.as_slice() {
            ["key"] => KEY_ONLY_COLUMNS,
            ["rank"] => RANK_COLUMNS,
            ["key", "rank"] => KEY_RANK_COLUMNS,
            _ => RANKED_KEYS_COLUMNS,
        },
        _ => RANKED_KEYS_COLUMNS,
    }
}

fn find_from_keyword(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut in_quote = false;
    let mut depth = 0i32;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if in_quote {
            if b == b'\'' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'\'' {
                    i += 2;
                    continue;
                }
                in_quote = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_quote = true,
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ if depth == 0
                && i + 4 <= bytes.len()
                && (i == 0 || bytes[i - 1].is_ascii_whitespace())
                && (i + 4 == bytes.len() || bytes[i + 4].is_ascii_whitespace())
                && s[i..i + 4].eq_ignore_ascii_case("FROM") =>
            {
                return Some(i);
            }
            _ => {}
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranked_projection_parses_star_and_named_columns() {
        assert_eq!(
            parse_ranked_projection("SELECT * FROM TOPK('lb', 5)", "TOPK").unwrap(),
            None
        );
        assert_eq!(
            parse_ranked_projection("SELECT key FROM TOPK('lb', 5)", "TOPK").unwrap(),
            Some(vec!["key"])
        );
        assert_eq!(
            parse_ranked_projection("SELECT key, rank FROM RANGE('lb', 1, 10)", "RANGE").unwrap(),
            Some(vec!["key", "rank"])
        );
        let err = parse_ranked_projection("SELECT nope FROM TOPK('lb', 5)", "TOPK")
            .expect_err("unknown column must fail");
        assert_eq!(err.sqlstate, "42703");
    }
}
