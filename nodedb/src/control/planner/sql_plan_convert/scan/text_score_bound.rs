// SPDX-License-Identifier: BUSL-1.1

//! LIMIT pushdown into a text body under a relational tail.
//!
//! The tail above a text body applies the query's ORDER BY and LIMIT. When
//! the tail only cuts rows (no filter, DISTINCT, or window) the body can
//! return fewer rows and the tail's answer is unchanged.
//!
//! A `bm25_score(...)` scan with no `text_match` emits every admitted row:
//!
//! - no ORDER BY: any `limit + offset` admitted rows.
//! - ORDER BY one score column: the first `limit + offset` rows in that
//!   order, kept in a bounded top-k by the Data Plane.
//!
//! A `text_match` search ranks its hits by BM25 score descending, then by
//! surrogate ascending. ORDER BY one score column descending, whose spec
//! (field, query, mode, fuzzy) equals the search's, sorts by the same score.
//! The tail's sort is stable, so its first `limit + offset` rows are the
//! search's first `limit + offset` hits, and `top_k` takes that bound. A
//! sharded search keeps the answer too: each shard's first rows hold every
//! row of the gathered first rows. A phrase search ranks by match position,
//! not by BM25 score, so it takes no bound.
//!
//! Any other ORDER BY leaves the body unbounded. The tail still applies its
//! own ORDER BY and LIMIT over the rows returned.

use nodedb_physical::physical_plan::{
    QueryOp, ScoreScanBound, ScoreScanOrder, TextOp, TextScoreSpec,
};
use nodedb_sql::types::{SortKey, SqlExpr};
use nodedb_types::text_search::QueryMode;

use crate::bridge::envelope::PhysicalPlan;

/// The tail clauses a pushdown must respect.
pub(in crate::control::planner::sql_plan_convert) struct TextBodyTail<'a> {
    pub sort_keys: &'a [SortKey],
    pub limit: Option<usize>,
    pub offset: usize,
    /// Whether the tail filters, deduplicates, or computes windows: each
    /// reads rows past the cut, so no bound is pushed.
    pub reads_past_cut: bool,
}

/// Bound the text body `plan` is (or gathers) by the tail's LIMIT.
pub(in crate::control::planner::sql_plan_convert) fn bound_text_body(
    plan: &mut PhysicalPlan,
    tail: &TextBodyTail<'_>,
) {
    if tail.reads_past_cut {
        return;
    }
    let Some(limit) = tail.limit else {
        return;
    };
    let rows = limit.saturating_add(tail.offset);
    if let PhysicalPlan::Query(QueryOp::Exchange(exchange)) = plan {
        // Each shard returns its own first rows: their union holds the
        // first rows of the whole collection.
        bound_text_body(&mut exchange.child, tail);
        return;
    }
    let PhysicalPlan::Text(op) = plan else {
        return;
    };
    if let TextOp::BM25ScoreScan { scores, bound, .. } = op {
        if let Some(order) = score_scan_order(tail.sort_keys, scores) {
            *bound = Some(ScoreScanBound { rows, order });
        }
        return;
    }
    if let TextOp::Search {
        field,
        query,
        top_k,
        mode,
        fuzzy,
        scores,
        ..
    } = op
    {
        let search = SearchSpec {
            field: field.as_deref(),
            query,
            mode: *mode,
            fuzzy: *fuzzy,
        };
        if sorts_by_search_rank(tail.sort_keys, scores, &search) {
            *top_k = (*top_k).min(rows);
        }
    }
}

/// The query a `TextOp::Search` ranks by.
struct SearchSpec<'a> {
    field: Option<&'a str>,
    query: &'a str,
    mode: QueryMode,
    fuzzy: bool,
}

/// Whether `sort_keys` order rows the way the search ranks them: one key,
/// descending, naming a score column whose spec equals the search's.
fn sorts_by_search_rank(
    sort_keys: &[SortKey],
    scores: &[TextScoreSpec],
    search: &SearchSpec<'_>,
) -> bool {
    let [key] = sort_keys else {
        return false;
    };
    if key.ascending {
        return false;
    }
    let SqlExpr::Column { name, .. } = &key.expr else {
        return false;
    };
    // The last column of an alias is the value a row carries under it.
    scores
        .iter()
        .rev()
        .find(|s| &s.alias == name)
        .is_some_and(|s| {
            s.field.as_deref() == search.field
                && s.query == search.query
                && s.mode == search.mode
                && s.fuzzy == search.fuzzy
        })
}

/// The bounded order of a score scan under `sort_keys`. `None` when the
/// keys leave the scan unbounded. `Some(None)` bounds it with no order.
fn score_scan_order(
    sort_keys: &[SortKey],
    scores: &[TextScoreSpec],
) -> Option<Option<ScoreScanOrder>> {
    match sort_keys {
        [] => Some(None),
        [key] => match &key.expr {
            SqlExpr::Column { name, .. } if scores.iter().any(|s| &s.alias == name) => {
                Some(Some(ScoreScanOrder {
                    alias: name.clone(),
                    ascending: key.ascending,
                    nulls_first: key.nulls_first,
                }))
            }
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
#[path = "text_score_bound_tests.rs"]
mod tests;
