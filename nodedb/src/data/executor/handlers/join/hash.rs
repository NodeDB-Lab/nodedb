// SPDX-License-Identifier: BUSL-1.1

//! Hash join probe: emit join rows by probing a [`HashIndex`].

use std::cell::Cell;

use nodedb_query::join_match::ProbeScratch;

pub(super) use super::hash_index::HashIndex;
use super::scalar_left::JoinProbeFault;
use super::{binary_row_matches_filters, merge_join_docs_binary};
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::scan_budget::RowBudget;

/// The physical join type of a null-aware anti join: SQL `NOT IN
/// (subquery)`. A NULL in the non-empty subquery rejects every outer row,
/// and an outer NULL key is rejected unless the subquery is empty. Plain
/// `"anti"` is `NOT EXISTS`, where NULL keys only fail to match.
pub(super) const NULL_AWARE_ANTI: &str = "anti_null_aware";

/// Whether a physical join type pairs every left row with every right row
/// and so carries no key: a cross join or a scalar cross join.
pub(super) fn is_cross_product(join_type: &str) -> bool {
    join_type == "cross" || join_type == nodedb_physical::physical_plan::SCALAR_CROSS_JOIN
}

/// Whether a physical join type reads facts of the whole build side, so no
/// hash partition of it answers alone. A cross product pairs every row.
/// `NOT IN` reads every NULL key. A correlated `NOT IN` reads each group's
/// NULL facts, and a scalar left join counts each probe row's matches.
pub(super) fn reads_whole_build_side(join_type: &str) -> bool {
    is_cross_product(join_type)
        || join_type == NULL_AWARE_ANTI
        || join_type == nodedb_physical::physical_plan::SCALAR_LEFT_JOIN
        || join_type == nodedb_physical::physical_plan::ANTI_NULL_AWARE_CORRELATED_JOIN
}

/// The residual ON predicates of a join and the CRS context they evaluate in.
#[derive(Clone, Copy)]
pub(super) struct JoinResidual<'a> {
    pub(super) filters: &'a [crate::bridge::scan_filter::ScanFilter],
    pub(super) crs: &'a nodedb_crs::CrsContext<'a>,
}

impl JoinResidual<'_> {
    /// Whether the merged row `row` passes every residual predicate.
    pub(super) fn admits(&self, row: &[u8]) -> Result<bool, nodedb_query::EvalError> {
        binary_row_matches_filters(row, self.filters, self.crs)
    }
}

/// Whether `row` passes `residual`. A join without a residual admits it.
pub(super) fn residual_admits(
    residual: Option<&JoinResidual<'_>>,
    row: &[u8],
) -> Result<bool, nodedb_query::EvalError> {
    residual.map_or(Ok(true), |r| r.admits(row))
}

/// Parameters for probing a hash join index.
pub(super) struct ProbeParams<'a> {
    pub(super) probe_docs: &'a [(String, Vec<u8>)],
    pub(super) index: &'a HashIndex,
    pub(super) index_docs: &'a [(String, Vec<u8>)],
    pub(super) probe_keys: &'a [&'a str],
    pub(super) join_type: &'a str,
    pub(super) limit: usize,
    pub(super) probe_collection: &'a str,
    pub(super) index_collection: &'a str,
    /// Residual ON predicates. Candidates that fail these predicates do not
    /// count as matches for outer-join null extension. `None` when the join
    /// has no residual predicate.
    pub(super) join_filters: Option<JoinResidual<'a>>,
    /// For broadcast RIGHT/FULL joins: only the designated core should emit
    /// unmatched right-side rows. Other cores set this to `false` to avoid
    /// N× duplication of unmatched rows across cores.
    pub(super) emit_unmatched_right: bool,
    /// The byte budget of a no-LIMIT join's output, shared across batches
    /// and partitions. Each emitted row is charged to it. Once it is past
    /// the limit no row is emitted, and the caller fails the join with
    /// `ResourcesExhausted`. `None` charges nothing.
    pub(super) output_budget: Option<&'a Cell<RowBudget>>,
    pub(super) deadline: &'a DeadlineCheck,
}

impl ProbeParams<'_> {
    /// Whether another row fits: under the row limit, with the output budget
    /// not passed.
    pub(super) fn has_room(&self, results: &[Vec<u8>]) -> bool {
        results.len() < self.limit && !self.output_budget.is_some_and(|b| b.get().exceeded())
    }

    /// Charge `row` to the output budget and keep it. A row that takes the
    /// budget past its limit is not kept. The budget records the excess.
    pub(super) fn emit(&self, results: &mut Vec<Vec<u8>>, row: Vec<u8>) {
        if let Some(cell) = self.output_budget {
            let mut budget = cell.get();
            let fits = budget.charge(row.len()).is_ok();
            cell.set(budget);
            if !fits {
                return;
            }
        }
        results.push(row);
    }
}

/// Probe a hash index with probe-side documents and produce join results.
///
/// Returns binary msgpack rows — no JSON decode.
/// Matches keys under the join match rule: every key pair `Equal` under
/// `Value::sql_order`.
///
/// This is the single-shot (fully-materialized probe side) entry point. It is
/// composed from the streaming-friendly pieces [`probe_rows_into`] and
/// [`emit_unmatched_right_into`] so that the grace-hash streaming path can reuse
/// the EXACT same emission logic batch-by-batch without duplicating it. The
/// composed behavior here is byte-identical to passing the whole probe side in a
/// single batch.
///
/// A division/modulo-by-zero in a join's residual ON predicate PROPAGATES
/// as an `EvalError` (surfaced to the client as SQLSTATE 22012) rather than
/// folding to "no match": this fn is fallible and threads the error up to
/// the bridge Response boundary.
pub(super) fn probe_hash_index(p: &ProbeParams<'_>) -> Result<Vec<Vec<u8>>, JoinProbeFault> {
    let is_right = p.join_type == "right" || p.join_type == "full";
    let is_cross = is_cross_product(p.join_type);

    // A scalar cross join over an empty scalar side attaches NULL: each left
    // row passes with no right field. The caller refuses a side of more than
    // one row before the probe.
    if p.join_type == nodedb_physical::physical_plan::SCALAR_CROSS_JOIN && p.index_docs.is_empty() {
        let mut results = Vec::new();
        for (_, left_val) in p.probe_docs {
            if p.deadline.expired() {
                return Err(JoinProbeFault::DeadlineExceeded);
            }
            if !p.has_room(&results) {
                return Ok(results);
            }
            let merged = merge_join_docs_binary(left_val, None, p.probe_collection, "")?;
            if residual_admits(p.join_filters.as_ref(), &merged)? {
                p.emit(&mut results, merged);
            }
        }
        return Ok(results);
    }

    // Cross join: cartesian product (no hash lookup needed).
    if is_cross {
        let mut results = Vec::new();
        for (_, left_val) in p.probe_docs {
            if p.deadline.expired() {
                return Err(JoinProbeFault::DeadlineExceeded);
            }
            for (_, right_val) in p.index_docs {
                if p.deadline.expired() {
                    return Err(JoinProbeFault::DeadlineExceeded);
                }
                if !p.has_room(&results) {
                    return Ok(results);
                }
                let merged = merge_join_docs_binary(
                    left_val,
                    Some(right_val),
                    p.probe_collection,
                    p.index_collection,
                )?;
                // A division/modulo-by-zero in a join's residual ON
                // predicate PROPAGATES here (SQLSTATE 22012) rather than
                // folding to "no match".
                if residual_admits(p.join_filters.as_ref(), &merged)? {
                    p.emit(&mut results, merged);
                }
            }
        }
        return Ok(results);
    }

    // For RIGHT/FULL joins, pre-allocate a complete tracking vector so we
    // never miss marking a matched index-side row (even if we hit the limit
    // during the probe loop). This prevents the cartesian product bug where
    // incomplete tracking causes matched rows to be emitted as unmatched.
    let mut index_matched: Vec<bool> = if is_right {
        vec![false; p.index_docs.len()]
    } else {
        Vec::new()
    };
    let mut results = Vec::new();

    probe_rows_into(p, &mut results, &mut index_matched)?;

    // RIGHT/FULL: emit unmatched index-side rows.
    if is_right && p.emit_unmatched_right {
        emit_unmatched_right_into(p, &mut results, &index_matched)?;
    }

    Ok(results)
}

/// Append join output for the probe rows in `p.probe_docs` to `results`,
/// marking `index_matched` for RIGHT/FULL hits.
///
/// This is the per-probe-row emission loop body factored out of
/// [`probe_hash_index`]. It does NOT handle the cross-join cartesian product
/// (the caller short-circuits that) and does NOT perform the unmatched-right
/// sweep (call [`emit_unmatched_right_into`] separately, once, after all probe
/// batches are processed).
///
/// `p.limit` is honored against the SHARED `results.len()`, so this is safe to
/// call repeatedly with the same `results` for successive probe batches: the
/// global output limit is enforced across batches, not per batch. Likewise
/// `index_matched` is shared across batches so RIGHT/FULL match tracking
/// accumulates correctly.
///
/// `index_matched` must be sized `p.index_docs.len()` for RIGHT/FULL joins (and
/// may be empty otherwise — it is only indexed when the join is RIGHT/FULL).
///
/// A division/modulo-by-zero in a residual ON predicate PROPAGATES as an
/// `EvalError` (SQLSTATE 22012) rather than folding to "no match".
pub(super) fn probe_rows_into(
    p: &ProbeParams<'_>,
    results: &mut Vec<Vec<u8>>,
    index_matched: &mut [bool],
) -> Result<(), JoinProbeFault> {
    let is_left = p.join_type == "left" || p.join_type == "full";
    let is_right = p.join_type == "right" || p.join_type == "full";
    let is_semi = p.join_type == "semi";
    let null_aware = p.join_type == NULL_AWARE_ANTI;
    let is_anti = p.join_type == "anti" || null_aware;

    // `x NOT IN (s)` with a NULL in a non-empty `s` is never true.
    if null_aware && p.index.rejects_every_null_aware_probe() {
        return Ok(());
    }

    // One scratch serves every probe row of this call.
    let mut scratch = ProbeScratch::default();
    let mut filtered: Vec<usize> = Vec::new();
    for (_, value) in p.probe_docs {
        if p.deadline.expired() {
            return Err(JoinProbeFault::DeadlineExceeded);
        }
        // For RIGHT/FULL joins, we must complete the full probe to populate
        // index_matched, even after we have enough result rows.
        if !is_right && !p.has_room(results) {
            break;
        }
        // `NOT IN` compares row-wise: the row is dropped when some build
        // tuple possibly equals it, else emitted as unmatched. A NULL or
        // incomparable pair, such as `5` against `true`, is UNKNOWN and
        // drops the row. A residual ON predicate decides per pair below.
        if null_aware && p.join_filters.is_none() {
            if !p
                .index
                .not_in_rejects(value, p.probe_keys, p.index_docs, &mut scratch)?
                && p.has_room(results)
            {
                p.emit(
                    results,
                    merge_join_docs_binary(value, None, p.probe_collection, "")?,
                );
            }
            continue;
        }
        let null_key = p
            .index
            .probe_row(value, p.probe_keys, p.index_docs, &mut scratch)?;
        // `NULL NOT IN (s)` is unknown for a non-empty `s`: the row is
        // excluded. Over an empty `s` it is true, and the row is kept below.
        if null_aware && null_key && p.index.rows > 0 {
            continue;
        }
        // A closure can't use `?`, so filter with an explicit loop: a div-by-zero
        // in the residual ON predicate returns `Err` from this fn (SQLSTATE
        // 22012) instead of folding to "no match".
        let matched_indices: &[usize] = match p.join_filters.as_ref() {
            None => &scratch.matching.hits,
            Some(residual) => {
                filtered.clear();
                for &index in &scratch.matching.hits {
                    let merged = merge_join_docs_binary(
                        value,
                        Some(&p.index_docs[index].1),
                        p.probe_collection,
                        p.index_collection,
                    )?;
                    if residual.admits(&merged)? {
                        filtered.push(index);
                    }
                }
                &filtered
            }
        };

        if !matched_indices.is_empty() {
            if is_semi {
                if p.has_room(results) {
                    p.emit(
                        results,
                        merge_join_docs_binary(value, None, p.probe_collection, "")?,
                    );
                }
            } else if is_anti {
                // Skip — has match.
            } else {
                for &mi in matched_indices {
                    if p.deadline.expired() {
                        return Err(JoinProbeFault::DeadlineExceeded);
                    }
                    if is_right {
                        index_matched[mi] = true;
                    }
                    if p.has_room(results) {
                        p.emit(
                            results,
                            merge_join_docs_binary(
                                value,
                                Some(&p.index_docs[mi].1),
                                p.probe_collection,
                                p.index_collection,
                            )?,
                        );
                    }
                }
            }
        } else if is_anti && p.has_room(results) {
            p.emit(
                results,
                merge_join_docs_binary(value, None, p.probe_collection, "")?,
            );
        } else if is_left && p.has_room(results) {
            p.emit(
                results,
                merge_join_docs_binary(value, None, p.probe_collection, p.index_collection)?,
            );
        }
    }
    Ok(())
}

/// Emit unmatched index-side (build/right) rows for RIGHT/FULL joins into
/// `results`, honoring `p.limit` against the shared `results.len()`.
///
/// Call this exactly ONCE, after every probe batch has been fed through
/// [`probe_rows_into`] with the shared `index_matched`. In broadcast mode only
/// the designated core sets `p.emit_unmatched_right`; the caller is responsible
/// for gating on that flag (this function unconditionally sweeps).
pub(super) fn emit_unmatched_right_into(
    p: &ProbeParams<'_>,
    results: &mut Vec<Vec<u8>>,
    index_matched: &[bool],
) -> Result<(), JoinProbeFault> {
    for (i, (_, bytes)) in p.index_docs.iter().enumerate() {
        if p.deadline.expired() {
            return Err(JoinProbeFault::DeadlineExceeded);
        }
        if !p.has_room(results) {
            break;
        }
        if !index_matched[i] {
            p.emit(
                results,
                merge_join_docs_binary(&[], Some(bytes), "", p.index_collection)?,
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use nodedb_types::Value;

    use super::*;

    fn row(fields: &[(&str, Value)]) -> Value {
        Value::Object(
            fields
                .iter()
                .map(|(key, value)| ((*key).to_owned(), value.clone()))
                .collect(),
        )
    }

    fn native(fields: &[(&str, Value)]) -> Vec<u8> {
        zerompk::to_msgpack_vec(&row(fields)).expect("native row")
    }

    fn plain(fields: &[(&str, Value)]) -> Vec<u8> {
        nodedb_types::value_to_msgpack(&row(fields)).expect("plain row")
    }

    /// Output row count of a hash join of `probe` against `build` on `k`.
    fn join_rows(
        probe: &[(String, Vec<u8>)],
        build: &[(String, Vec<u8>)],
        join_type: &str,
    ) -> usize {
        let index = HashIndex::build(build, &["k"]).expect("build");
        let deadline = DeadlineCheck::none();
        probe_hash_index(&ProbeParams {
            probe_docs: probe,
            index: &index,
            index_docs: build,
            probe_keys: &["k"],
            join_type,
            limit: usize::MAX,
            probe_collection: "l",
            index_collection: "r",
            join_filters: None,
            emit_unmatched_right: true,
            output_budget: None,
            deadline: &deadline,
        })
        .expect("probe")
        .len()
    }

    /// The output budget keeps every row that fits and records the row
    /// that passes it. A budget that holds every row keeps them all.
    #[test]
    fn output_budget_stops_emission_and_records_the_excess() {
        let docs: Vec<(String, Vec<u8>)> = (0..50)
            .map(|i| (String::new(), native(&[("k", Value::Integer(i))])))
            .collect();
        let index = HashIndex::build(&docs, &["k"]).expect("build");
        let deadline = DeadlineCheck::none();
        let probe = |budget: &Cell<RowBudget>| {
            probe_hash_index(&ProbeParams {
                probe_docs: &docs,
                index: &index,
                index_docs: &docs,
                probe_keys: &["k"],
                join_type: "inner",
                limit: usize::MAX,
                probe_collection: "l",
                index_collection: "r",
                join_filters: None,
                emit_unmatched_right: true,
                output_budget: Some(budget),
                deadline: &deadline,
            })
            .expect("probe")
        };
        let unlimited = Cell::new(RowBudget::new(0));
        let all = probe(&unlimited);
        assert_eq!(all.len(), 50);
        let total: usize = all.iter().map(Vec::len).sum();

        let exact = Cell::new(RowBudget::new(total));
        assert_eq!(probe(&exact).len(), 50, "a budget at the total keeps all");
        assert!(!exact.get().exceeded());

        let short = Cell::new(RowBudget::new(total - 1));
        assert!(probe(&short).len() < 50);
        assert!(short.get().exceeded(), "the budget records the excess");
    }

    /// NULL and missing keys match nothing: inner and semi drop them, anti
    /// keeps the probe row, and outer joins null-extend them.
    #[test]
    fn null_keys_never_match() {
        let empty = zerompk::to_msgpack_vec(&Value::Object(Default::default())).expect("empty");
        let probe = vec![
            (String::new(), native(&[("k", Value::Null)])),
            (String::new(), empty.clone()),
            (String::new(), native(&[("k", Value::Integer(1))])),
        ];
        let build = vec![
            (String::new(), plain(&[("k", Value::Null)])),
            (String::new(), empty),
            (String::new(), plain(&[("k", Value::Integer(1))])),
        ];
        assert_eq!(join_rows(&probe, &build, "inner"), 1);
        assert_eq!(join_rows(&probe, &build, "semi"), 1);
        assert_eq!(join_rows(&probe, &build, "anti"), 2);
        assert_eq!(join_rows(&probe, &build, "left"), 3);
        assert_eq!(join_rows(&probe, &build, "right"), 3);
        assert_eq!(join_rows(&probe, &build, "full"), 5);
    }

    fn keyed(value: Value) -> (String, Vec<u8>) {
        (String::new(), native(&[("k", value)]))
    }

    /// `NOT IN`: a NULL in the non-empty subquery rejects every outer row,
    /// an outer NULL is rejected unless the subquery is empty, and other
    /// rows follow anti semantics. `NOT EXISTS` (`"anti"`) keeps NULL rows.
    #[test]
    fn null_aware_anti_follows_not_in_semantics() {
        let outer = vec![
            keyed(Value::Integer(1)),
            keyed(Value::Integer(2)),
            keyed(Value::Null),
        ];
        let plain_sub = vec![keyed(Value::Integer(1))];
        assert_eq!(join_rows(&outer, &plain_sub, NULL_AWARE_ANTI), 1);
        assert_eq!(join_rows(&outer, &plain_sub, "anti"), 2);

        let null_sub = vec![keyed(Value::Integer(1)), keyed(Value::Null)];
        assert_eq!(join_rows(&outer, &null_sub, NULL_AWARE_ANTI), 0);
        assert_eq!(join_rows(&outer, &null_sub, "anti"), 2);

        let missing_sub = vec![(
            String::new(),
            zerompk::to_msgpack_vec(&Value::Object(Default::default())).expect("empty"),
        )];
        assert_eq!(join_rows(&outer, &missing_sub, NULL_AWARE_ANTI), 0);

        assert_eq!(join_rows(&outer, &[], NULL_AWARE_ANTI), 3);
        assert_eq!(join_rows(&outer, &[], "anti"), 3);
    }

    /// A composite NOT IN key follows SQL row comparison: a NULL component
    /// is unknown, so it rejects only when the other components agree.
    #[test]
    fn null_aware_anti_compares_composite_keys_row_wise() {
        let row = |a: Value, b: Value| {
            (
                String::new(),
                zerompk::to_msgpack_vec(&Value::Object(
                    [("a".to_owned(), a), ("b".to_owned(), b)]
                        .into_iter()
                        .collect(),
                ))
                .expect("row"),
            )
        };
        let count = |outer: &[(String, Vec<u8>)], sub: &[(String, Vec<u8>)]| {
            let index = HashIndex::build(sub, &["a", "b"]).expect("build");
            let deadline = DeadlineCheck::none();
            probe_hash_index(&ProbeParams {
                probe_docs: outer,
                index: &index,
                index_docs: sub,
                probe_keys: &["a", "b"],
                join_type: NULL_AWARE_ANTI,
                limit: usize::MAX,
                probe_collection: "l",
                index_collection: "r",
                join_filters: None,
                emit_unmatched_right: true,
                output_budget: None,
                deadline: &deadline,
            })
            .expect("probe")
            .len()
        };
        use Value::{Integer as I, Null};
        let one = |a: Value, b: Value| vec![row(a, b)];
        // SQL row comparison: NULL components are unknown, not "always equal".
        assert_eq!(
            count(&one(I(1), I(1)), &one(I(2), Null)),
            1,
            "(1,1) NOT IN ((2,NULL))"
        );
        assert_eq!(
            count(&one(I(1), I(1)), &one(I(1), Null)),
            0,
            "(1,1) NOT IN ((1,NULL))"
        );
        assert_eq!(
            count(&one(I(1), Null), &one(I(2), I(2))),
            1,
            "(1,NULL) NOT IN ((2,2))"
        );
        assert_eq!(
            count(&one(I(1), Null), &one(I(1), I(2))),
            0,
            "(1,NULL) NOT IN ((1,2))"
        );
        assert_eq!(
            count(&one(I(1), Null), &[]),
            1,
            "empty subquery keeps every row"
        );
        assert_eq!(count(&one(I(1), I(1)), &one(I(1), I(1))), 0, "exact match");
    }

    /// Keys join by `Value::sql_order`: text that reads as a number joins
    /// it, and `NOT IN` drops a row an incomparable set value makes
    /// UNKNOWN.
    #[test]
    fn keys_join_by_sql_order_and_not_in_rejects_unknown() {
        let text = |s: &str| keyed(Value::String(s.into()));
        let build = vec![text("5"), keyed(Value::Integer(5)), text("abc")];
        assert_eq!(join_rows(&[text("5.0")], &build, "inner"), 1);
        assert_eq!(join_rows(&[keyed(Value::Integer(5))], &build, "inner"), 2);
        assert_eq!(join_rows(&[text("5")], &build, "inner"), 2);

        let bools = vec![keyed(Value::Bool(true))];
        assert_eq!(
            join_rows(&[keyed(Value::Integer(5))], &bools, NULL_AWARE_ANTI),
            0
        );
        assert_eq!(
            join_rows(&[keyed(Value::Bool(false))], &bools, NULL_AWARE_ANTI),
            1
        );
        assert_eq!(join_rows(&[keyed(Value::Integer(5))], &bools, "anti"), 1);
        let numbers = vec![keyed(Value::Integer(6)), text("7")];
        assert_eq!(
            join_rows(&[keyed(Value::Integer(5))], &numbers, NULL_AWARE_ANTI),
            1
        );
        assert_eq!(join_rows(&[text("6")], &numbers, NULL_AWARE_ANTI), 0);
    }

    #[test]
    fn null_aware_anti_name_matches_the_planner() {
        assert_eq!(
            nodedb_sql::types::JoinType::AntiNullAware.as_str(),
            NULL_AWARE_ANTI
        );
    }
}
