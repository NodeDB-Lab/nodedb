// SPDX-License-Identifier: BUSL-1.1

use std::cell::Cell;

use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::scan_budget::RowBudget;
use crate::data::executor::handlers::scan_budget_rows::{BudgetedScan, FilterSet};
use nodedb_query::msgpack_scan;

use super::hash::{HashIndex, JoinResidual, ProbeParams, probe_hash_index};
use super::null_aware_correlated::probe_null_aware_correlated;
use super::params::HashJoinParams;
use super::scalar_left::probe_scalar_left;
use super::support::row_qualifier;
use nodedb_physical::physical_plan::{ANTI_NULL_AWARE_CORRELATED_JOIN, SCALAR_LEFT_JOIN};

/// One locally-scanned join side: the collection to read and the two predicate
/// sets its rows must pass before the join sees them.
pub(super) struct JoinSideScan<'a> {
    pub(super) database_id: u64,
    pub(super) tenant_id: u64,
    pub(super) collection: &'a str,
    /// `QueryTuning::max_scan_result_bytes`, charged per kept row. `0`
    /// disables the bound.
    pub(super) budget_bytes: usize,
    /// Row-level-security filters the planner injected for this side.
    pub(super) rls_filters: &'a [u8],
    /// This side's own `WHERE` predicates.
    pub(super) scan_filters: &'a [u8],
    pub(super) deadline: &'a DeadlineCheck,
}

impl CoreLoop {
    /// Scan one join side locally, keeping only the rows that pass BOTH the
    /// side's policy filters and its own `WHERE` predicates.
    ///
    /// Both apply per side before the join: an excluded row must neither match
    /// a partner nor produce a null-extended outer row, and a post-join filter
    /// can do neither.
    ///
    /// Each kept row is charged to the byte budget. A side past it is
    /// `ResourcesExhausted`, never a prefix.
    fn scan_join_side(&self, side: JoinSideScan<'_>) -> crate::Result<Vec<(String, Vec<u8>)>> {
        self.scan_collection_within_budget(BudgetedScan {
            database_id: side.database_id,
            tenant_id: side.tenant_id,
            collection: side.collection,
            filters: &[
                FilterSet {
                    bytes: side.rls_filters,
                    context: "RLS filter (join side)",
                },
                FilterSet {
                    bytes: side.scan_filters,
                    context: "join side predicate",
                },
            ],
            budget_bytes: side.budget_bytes,
            deadline: side.deadline,
        })
    }

    /// Apply a join side's policy filters and its own `WHERE` predicates to
    /// rows a sub-plan already produced.
    fn retain_join_side_rows(
        &self,
        docs: Vec<(String, Vec<u8>)>,
        rls_filters: &[u8],
        scan_filters: &[u8],
    ) -> crate::Result<Vec<(String, Vec<u8>)>> {
        let kept = self.retain_rows_matching(docs, rls_filters, "RLS filter (join side)")?;
        self.retain_rows_matching(kept, scan_filters, "join side predicate")
    }
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_hash_join(
        &mut self,
        p: HashJoinParams<'_>,
    ) -> Response {
        let HashJoinParams {
            join,
            tid,
            left_collection,
            right_collection,
            left_alias,
            right_alias,
            left_input,
            right_input,
            left_bitmap,
            right_bitmap,
            left_rls_filters,
            right_rls_filters,
            left_scan_filters,
            right_scan_filters,
        } = p;

        debug!(
            core = self.core_id,
            %left_collection,
            %right_collection,
            left_alias = left_alias.unwrap_or(""),
            right_alias = right_alias.unwrap_or(""),
            keys = join.on.len(),
            %join.join_type,
            has_left_input = left_input.is_some(),
            "hash join"
        );

        // Each locally scanned side reads every row under the per-query byte
        // budget, and a side past it fails with `ResourcesExhausted`.
        let deadline = DeadlineCheck::for_task(join.task);
        let budget = self.query_tuning.max_scan_result_bytes;
        let join_filters: Vec<crate::bridge::scan_filter::ScanFilter> =
            if join.join_filter_bytes.is_empty() {
                Vec::new()
            } else {
                match zerompk::from_msgpack(join.join_filter_bytes) {
                    Ok(filters) => filters,
                    Err(e) => {
                        return self.response_error(
                            join.task,
                            ErrorCode::Internal {
                                detail: format!("decode join ON filters: {e}"),
                            },
                        );
                    }
                }
            };
        // A timeseries side reads its flushed partitions through a registry
        // that loads lazily.
        for collection in [left_collection, right_collection] {
            let did = join.task.request.database_id.as_u64();
            if let Err(e) = self.prepare_collection_scan(did, tid, collection) {
                return self.response_error(join.task, ErrorCode::from(e));
            }
        }

        // Gating predicate for the memory-bounded (grace-hash spill) completion
        // path: BOTH sides must be plain local scans — no Exchange sub-plan and
        // no bitmap prefilter on either side. Captured before the bitmap
        // sub-plans below are consumed by `.map`.
        //
        // Declared deferral: spilling Exchange-supplied or bitmap-prefiltered
        // sides needs a streaming Exchange + streaming key-normalization that
        // does not exist yet (the rows for those sides are produced by
        // `execute_plan` / a prefiltered scan plan and decoded all at once).
        // Until that lands, those cases keep today's behavior exactly:
        // materialize each side and surface `ResourcesExhausted` on over-budget.
        let both_sides_local = left_input.is_none()
            && right_input.is_none()
            && left_bitmap.is_none()
            && right_bitmap.is_none()
            && join_filters.is_empty();

        // Evaluate bitmap sub-plans first. These prefilter the local scan for
        // each side, pushing surrogate exclusion into the document engine before
        // any msgpack decode occurs.
        // A failing sub-plan fails the join: an empty bitmap would admit no
        // probe row and silently answer with a zero-row join.
        let left_bm = match left_bitmap
            .map(|sub_plan| {
                crate::data::executor::dispatch::bitmap::hashjoin_inline::run_bitmap_subplan(
                    self, join.task, sub_plan,
                )
            })
            .transpose()
        {
            Ok(bm) => bm,
            Err(e) => return self.response_error(join.task, e),
        };
        let right_bm = match right_bitmap
            .map(|sub_plan| {
                crate::data::executor::dispatch::bitmap::hashjoin_inline::run_bitmap_subplan(
                    self, join.task, sub_plan,
                )
            })
            .transpose()
        {
            Ok(bm) => bm,
            Err(e) => return self.response_error(join.task, e),
        };

        // Memory-bounded completion path. Only when BOTH sides are plain local
        // scans can we stream them. For every both-local, NON-CROSS join this
        // returns `Some` and COMPLETES the join without ever surfacing
        // `ResourcesExhausted` for over-input-budget: the build side buffers
        // under budget then streams the probe in bounded batches against the
        // in-memory index, or — on crossing budget — spills to a grace-hash
        // partitioner that streams the probe side. It returns `None` ONLY for a
        // cross / keyless join (declared deferral: cross-join probe streaming is
        // a separate unit), in which case the caller falls through to the
        // unchanged in-memory path below (which handles the cartesian product).
        if both_sides_local
            && let Some(resp) = self.try_grace_hash_join(
                &join,
                tid,
                crate::data::executor::handlers::join::grace_drive::LocalJoinSides {
                    left_collection,
                    right_collection,
                    left_alias,
                    right_alias,
                    left_rls_filters,
                    right_rls_filters,
                    left_scan_filters,
                    right_scan_filters,
                },
                budget,
            )
        {
            return resp;
        }

        // Resolve the left side.
        //
        // When `left_input` is `Some` (e.g. a `ProviderScan` supplied by the
        // coordinator), we execute that sub-plan and use its rows directly.
        // The join keys from the plan may carry a collection-name prefix
        // (e.g. `"left_coll.field"`) that was resolved by the planner when the
        // input was still an Exchange child. After coordinator resolution the
        // rows arrive pre-flattened but the key names may still carry that
        // prefix. We strip the prefix with suffix matching so the probe-side
        // hash lookup finds the right field regardless of qualification.
        let (left_docs, left_key_strs) = if let Some(sub_plan) = left_input {
            let sub_response = self.execute_plan(join.task, sub_plan);
            let docs =
                match crate::data::executor::response_codec::decode_response_to_docs(&sub_response)
                {
                    Some(d) => d,
                    None => return sub_response,
                };

            // Resolve join keys: if a key is absent as-is, walk the first doc's
            // map looking for a field whose name ends with ".<key>" (i.e. a
            // collection-prefix–qualified key such as "orders.amount") and use
            // that fully-qualified name instead.
            let mut resolved: Vec<String> = join.on.iter().map(|(l, _)| l.clone()).collect();
            if let Some((_, first_doc)) = docs.first() {
                for key in &mut resolved {
                    match msgpack_scan::resolve_qualified_key(first_doc, key) {
                        Ok(Some(qualified)) => *key = qualified,
                        Ok(None) => {}
                        Err(e) => return self.response_error(join.task, ErrorCode::from(e)),
                    }
                }
            }

            (docs, resolved)
        } else if let Some(bm) = left_bm {
            // An empty bitmap admits no row: the scan returns none.
            let scan_plan =
                match crate::data::executor::dispatch::bitmap::hashjoin_inline::prefiltered_scan_plan(
                    join.task.request.database_id,
                    left_collection,
                    bm,
                ) {
                    Ok(plan) => plan,
                    Err(e) => return self.response_error(join.task, ErrorCode::from(e)),
                };
            let resp = self.execute_plan(join.task, &scan_plan);
            // Forward a failing sub-plan response (e.g. ResourcesExhausted
            // from the bitmap scan) instead of swallowing it to an empty
            // Vec, which would silently return a zero-row join.
            // The prefiltered scan carries no predicate slot of its own,
            // so both of this side's filter sets apply to its rows here.
            let rows = match crate::data::executor::response_codec::decode_response_to_docs(&resp) {
                Some(d) => d,
                None => return resp,
            };
            let docs = match self.retain_join_side_rows(rows, left_rls_filters, left_scan_filters) {
                Ok(d) => d,
                Err(e) => {
                    return self.response_error(join.task, ErrorCode::from(e));
                }
            };
            let keys = join.on.iter().map(|(l, _)| l.clone()).collect();
            (docs, keys)
        } else {
            let docs = match self.scan_join_side(JoinSideScan {
                database_id: join.task.request.database_id.as_u64(),
                tenant_id: tid,
                collection: left_collection,
                budget_bytes: budget,
                rls_filters: left_rls_filters,
                scan_filters: left_scan_filters,
                deadline: &deadline,
            }) {
                Ok(d) => d,
                Err(e) => {
                    return self.response_error(join.task, ErrorCode::from(e));
                }
            };
            let keys = join.on.iter().map(|(l, _)| l.clone()).collect();
            (docs, keys)
        };

        if deadline.expired_now() {
            return self.response_error(join.task, ErrorCode::DeadlineExceeded);
        }

        // Memory-budget guard on the hash-join probe side (left).
        //
        // Symmetric with the build-side guard below. The probe side is fully
        // materialised before the right side is scanned. We check it first so
        // that an over-budget left input surfaces the error immediately rather
        // than after also materialising the right side. A budget of 0 disables
        // the check (treated as unlimited), matching the scan-budget convention.
        if let Some(err) = self.join_side_over_budget(join.task, &left_docs, budget) {
            return err;
        }

        // Resolve the right side.
        let right_docs = if let Some(sub_plan) = right_input {
            let sub_response = self.execute_plan(join.task, sub_plan);
            match crate::data::executor::response_codec::decode_response_to_docs(&sub_response) {
                Some(docs) => docs,
                None => return sub_response,
            }
        } else if let Some(bm) = right_bm {
            // An empty bitmap admits no row: the scan returns none.
            let scan_plan =
                match crate::data::executor::dispatch::bitmap::hashjoin_inline::prefiltered_scan_plan(
                    join.task.request.database_id,
                    right_collection,
                    bm,
                ) {
                    Ok(plan) => plan,
                    Err(e) => return self.response_error(join.task, ErrorCode::from(e)),
                };
            let resp = self.execute_plan(join.task, &scan_plan);
            // Forward a failing sub-plan response (e.g. ResourcesExhausted
            // from the bitmap scan) instead of swallowing it to an empty
            // Vec, which would silently return a zero-row join.
            // The prefiltered scan carries no predicate slot of its own,
            // so both of this side's filter sets apply to its rows here.
            let rows = match crate::data::executor::response_codec::decode_response_to_docs(&resp) {
                Some(d) => d,
                None => return resp,
            };
            match self.retain_join_side_rows(rows, right_rls_filters, right_scan_filters) {
                Ok(d) => d,
                Err(e) => {
                    return self.response_error(join.task, ErrorCode::from(e));
                }
            }
        } else {
            match self.scan_join_side(JoinSideScan {
                database_id: join.task.request.database_id.as_u64(),
                tenant_id: tid,
                collection: right_collection,
                budget_bytes: budget,
                rls_filters: right_rls_filters,
                scan_filters: right_scan_filters,
                deadline: &deadline,
            }) {
                Ok(d) => d,
                Err(e) => {
                    return self.response_error(join.task, ErrorCode::from(e));
                }
            }
        };

        if deadline.expired_now() {
            return self.response_error(join.task, ErrorCode::DeadlineExceeded);
        }

        let database_id = join.task.request.database_id;
        let left_prefix = left_alias.unwrap_or_else(|| row_qualifier(left_collection, database_id));
        let right_prefix =
            right_alias.unwrap_or_else(|| row_qualifier(right_collection, database_id));

        let left_keys: Vec<&str> = left_key_strs.iter().map(|s| s.as_str()).collect();
        let right_keys: Vec<&str> = join.on.iter().map(|(_, r)| r.as_str()).collect();

        // Memory-budget guard on the hash-join build side (right).
        //
        // The build side is fully materialised into `right_docs` before the
        // `HashIndex` is constructed. For a large build side this allocation
        // can OOM the TPC core. We check its byte total against the same
        // `max_scan_result_bytes` budget used by unbounded document/KV/columnar
        // scans. A budget of 0 disables the check (treated as unlimited),
        // matching the scan-budget convention.
        //
        // This is NOT a spill path — we do not drop or truncate rows.  We
        // surface a deterministic `ResourcesExhausted` error so the caller can
        // retry with a narrower predicate or explicit LIMIT.
        if let Some(err) = self.join_side_over_budget(join.task, &right_docs, budget) {
            return err;
        }

        // A scalar subquery used as an expression yields at most one row.
        // Each core holds the whole gathered scalar side, so every core
        // gives the same verdict.
        if join.join_type == nodedb_physical::physical_plan::SCALAR_CROSS_JOIN
            && right_docs.len() > 1
        {
            return self.response_error(
                join.task,
                ErrorCode::CardinalityViolation {
                    detail: "more than one row returned by a subquery used as an expression".into(),
                },
            );
        }

        // A correlated `NOT IN` groups the build rows itself, so its index
        // holds no key.
        let null_aware_correlated = join.join_type == ANTI_NULL_AWARE_CORRELATED_JOIN;
        let index_keys: &[&str] = if null_aware_correlated {
            &[]
        } else {
            &right_keys
        };
        let right_index = match HashIndex::build(&right_docs, index_keys) {
            Ok(index) => index,
            Err(e) => return self.response_error(join.task, ErrorCode::from(e)),
        };

        // Bound the emitted output. A user `LIMIT n` caps the probe at `n`
        // when no post-join WHERE filter runs after it. Otherwise the probe
        // has no row limit, and each emitted row is charged to the byte
        // budget. An output past it fails with `ResourcesExhausted`, never a
        // prefix. A budget of 0 is unlimited.
        let probe_limit = join.probe_limit();
        let output_budget = Cell::new(RowBudget::new(if probe_limit == usize::MAX {
            budget
        } else {
            0
        }));

        let crs = self.crs_context();
        let probe = ProbeParams {
            probe_docs: &left_docs,
            index: &right_index,
            index_docs: &right_docs,
            probe_keys: &left_keys,
            join_type: join.join_type,
            limit: probe_limit,
            probe_collection: left_prefix,
            index_collection: right_prefix,
            join_filters: (!join_filters.is_empty()).then_some(JoinResidual {
                filters: &join_filters,
                crs: &crs,
            }),
            emit_unmatched_right: true,
            output_budget: Some(&output_budget),
            deadline: &deadline,
        };
        let probed = if join.join_type == SCALAR_LEFT_JOIN {
            probe_scalar_left(&probe)
        } else if null_aware_correlated {
            probe_null_aware_correlated(&probe, &right_keys)
        } else {
            probe_hash_index(&probe)
        };
        let mut results = match probed {
            Ok(r) => r,
            // An evaluation error in a residual ON predicate reaches the
            // client under its own SQLSTATE, and a scalar side with two rows
            // for one outer row under `21000`.
            Err(fault) => return self.response_error(join.task, ErrorCode::from(fault)),
        };

        // The probe stops emitting at the row that passes the output budget.
        // The rows it kept are a prefix, so the join fails.
        if output_budget.get().exceeded() {
            return self.response_error(join.task, ErrorCode::ResourcesExhausted);
        }

        if let Err(e) = join.filter_and_project(&mut results, &crs) {
            return self.response_error(join.task, ErrorCode::from(e));
        }

        // A user LIMIT the probe did not apply cuts after the WHERE filter.
        join.apply_deferred_limit(&mut results);

        let payload = super::super::super::response_codec::encode_binary_rows(&results);
        self.response_with_payload(join.task, payload)
    }
}

#[cfg(test)]
mod tests {
    use crate::data::executor::handlers::scan_budget::{budget_exceeded, scan_bytes_exceeded};

    /// The budget guard helper (`scan_bytes_exceeded`) that backs the hash-join
    /// build-side memory check behaves correctly: it returns `true` only when the
    /// accumulated bytes exceed the budget, and treats a budget of 0 as unlimited.
    ///
    /// A full end-to-end test (build side over-budget → `ResourcesExhausted`
    /// response) requires a live `CoreLoop`, which is covered by the
    /// integration/cluster test suite. This unit test verifies the threshold
    /// function that gates the early return.
    #[test]
    fn build_side_budget_guard_helper_enforces_limit() {
        // One large row that exceeds the budget.
        let over_budget: Vec<(String, Vec<u8>)> = vec![
            ("id1".to_string(), vec![0u8; 600]),
            ("id2".to_string(), vec![0u8; 600]),
        ];
        // 603 + 603 = 1206 > 1024
        assert!(scan_bytes_exceeded(&over_budget, 1024));

        // Two small rows that fit within budget.
        let within_budget: Vec<(String, Vec<u8>)> = vec![
            ("id1".to_string(), vec![0u8; 100]),
            ("id2".to_string(), vec![0u8; 100]),
        ];
        // 103 + 103 = 206 <= 1024
        assert!(!scan_bytes_exceeded(&within_budget, 1024));
    }

    #[test]
    fn build_side_budget_zero_is_unlimited() {
        // A budget of 0 must disable the guard (matching the scan convention).
        let huge: Vec<(String, Vec<u8>)> = vec![("id".to_string(), vec![0u8; 1_000_000])];
        assert!(!scan_bytes_exceeded(&huge, 0));
        // Sanity: `budget_exceeded` itself also treats 0 as unlimited.
        assert!(!budget_exceeded(usize::MAX, 0));
    }

    #[test]
    fn build_side_budget_exactly_at_limit_is_allowed() {
        // Exactly on the budget boundary is NOT exceeded (strict >).
        // One row: value 1023 bytes + id "x" (1 byte) = 1024.
        let at_limit: Vec<(String, Vec<u8>)> = vec![("x".to_string(), vec![0u8; 1023])];
        assert!(!scan_bytes_exceeded(&at_limit, 1024));
    }
}
