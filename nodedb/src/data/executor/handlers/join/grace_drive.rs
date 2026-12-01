// SPDX-License-Identifier: BUSL-1.1

//! Memory-bounded build-side driver for the grace-hash join.
//!
//! This module owns the core grace-hash machinery ([`CoreLoop::drive_grace_build`],
//! [`CoreLoop::finish_grace_join`], [`GraceSources`], [`GraceJoinMeta`]) shared
//! by the local-scan, `ProviderScan`, and shuffle-join entry points, plus
//! [`CoreLoop::try_grace_hash_join_sources`] which `grace_input` calls when
//! both inputs are streamable (local scans, bare `ProviderScan`s, or spill files)
//! and the join is not cross / scalar-left / correlated-anti.
//!
//! `try_grace_hash_join_sources` streams the build (right) side row-at-a-time,
//! tracking bytes against `max_scan_result_bytes`:
//!
//! - **Under-budget build** — keeps buffered build rows, builds an in-memory
//!   `HashIndex`, and streams the probe (left) side against it in bounded
//!   <=budget batches.
//! - **Over-budget build** — switches to [`PartitionedSpiller`], spills both
//!   build and probe streams to disk partitions under `SpillQuotaTracker`, and
//!   probes each partition cleanly.
//!
//! Cross / keyless, scalar-left, and correlated-anti joins return `None` so
//! `execute_hash_join` falls through to its specialized in-memory paths.
//!
//! Why `P = 64`: 64 partitions keep per-partition working sets within one core's
//! arena (`per_partition_budget = max_scan_result_bytes / P`) with modest handle
//! counts.

use std::cell::Cell;

use super::grace_partitioner::GraceSpec;
use super::grace_spill::PartitionedSpiller;
use super::params::JoinParams;
use super::row_source::RowSource;
use super::support::row_qualifier;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::scan_budget::{RowBudget, budget_exceeded};

/// Fixed partition count for the grace-hash spill path. See module docs.
const GRACE_PARTITIONS: usize = 64;

/// The two row origins a grace-hash join consumes: the BUILD (right) side and
/// the PROBE (left) side, each as a [`RowSource`].
///
/// Bundling them keeps the grace entry points under the argument-count limit
/// while making the build/probe origin explicit. The local-join caller fills
/// both with [`RowSource::LocalScan`]; the cross-node shuffle-join consumer
/// fills both with [`RowSource::ShuffleStream`]. The grace ALGORITHM is identical
/// either way — only the input origin changes.
///
/// The probe source is consumed at one of two mutually-exclusive driver sites
/// (the spill-probe path OR the streamed-probe path, depending on whether the
/// build side spilled), each of which reads it through `for_each(&self)` — so it
/// is borrowed, never moved, and a single owned `probe` field suffices. Both
/// `RowSource` variants are cheap to clone should a future caller need a second
/// independent pass.
pub(super) struct GraceSources {
    /// BUILD (right) side rows.
    pub(super) build: RowSource,
    /// PROBE (left) side rows.
    pub(super) probe: RowSource,
}

/// Metadata needed alongside [`GraceSources`] by [`CoreLoop::try_grace_hash_join_sources`].
pub(super) struct GraceJoinMeta<'a> {
    pub(super) left_collection: &'a str,
    pub(super) right_collection: &'a str,
    pub(super) left_alias: Option<&'a str>,
    pub(super) right_alias: Option<&'a str>,
    pub(super) left_keys: &'a [&'a str],
    pub(super) right_keys: &'a [&'a str],
}

/// Per-side streaming accumulation state. Starts `Buffering`; transitions to
/// `Spilling` exactly once, when the running byte total crosses `budget`.
enum BuildState {
    Buffering {
        docs: Vec<(String, Vec<u8>)>,
        bytes: usize,
    },
    // Boxed: `PartitionedSpiller` is large (P partition buffers + writers);
    // box it so `BuildState` stays compact next to the small `Buffering` variant.
    Spilling(Box<PartitionedSpiller>),
}

impl CoreLoop {
    /// Memory-bounded completion entry point over arbitrary [`GraceSources`]
    /// (`LocalScan`, `MsgpackArray`, or `ShuffleStream` on either side).
    ///
    /// Returns `None` for cross / keyless, scalar-left, and correlated-anti
    /// joins so the caller falls back to the specialized in-memory path.
    pub(super) fn try_grace_hash_join_sources(
        &self,
        join: &JoinParams<'_>,
        sources: GraceSources,
        meta: GraceJoinMeta<'_>,
        budget: usize,
    ) -> Option<Response> {
        let database_id = join.task.request.database_id;
        let probe_collection = meta
            .left_alias
            .unwrap_or_else(|| row_qualifier(meta.left_collection, database_id));
        let index_collection = meta
            .right_alias
            .unwrap_or_else(|| row_qualifier(meta.right_collection, database_id));

        if super::hash::is_cross_product(join.join_type)
            || join.join_type == nodedb_physical::physical_plan::SCALAR_LEFT_JOIN
            || join.join_type == nodedb_physical::physical_plan::ANTI_NULL_AWARE_CORRELATED_JOIN
            || meta.right_keys.is_empty()
            || meta.left_keys.is_empty()
        {
            return None;
        }

        let spec = GraceSpec {
            build_keys: meta.right_keys,
            probe_keys: meta.left_keys,
            join_type: join.join_type,
            limit: join.probe_limit(),
            probe_collection,
            index_collection,
            emit_unmatched_right: true,
        };

        let unique_join_id = join.task.request_id().as_u64();
        Some(self.finish_grace_join(join, sources, &spec, budget, unique_join_id))
    }

    /// Shared completion tail for every grace-hash join, regardless of input
    /// origin (local-collection scans or staged shuffle files).
    ///
    /// Drives the build + probe via [`Self::drive_grace_build`] over `sources`,
    /// then applies `filter_and_project` and `encode_binary_rows`. The
    /// response shape is the same whether the rows came from local scans or a
    /// cross-node shuffle.
    ///
    /// A probe with no row limit charges each emitted row to `budget`. An
    /// output past it is `ResourcesExhausted`, never a prefix. Errors map
    /// deterministically: [`crate::Error::MemoryExhausted`] (over-budget
    /// skew) is `ResourcesExhausted`, and any other driver error keeps its
    /// own code.
    pub(super) fn finish_grace_join(
        &self,
        join: &JoinParams<'_>,
        sources: GraceSources,
        spec: &GraceSpec<'_>,
        budget: usize,
        unique_join_id: u64,
    ) -> Response {
        let output_budget = Cell::new(RowBudget::new(if spec.limit == usize::MAX {
            budget
        } else {
            0
        }));
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(join.task);
        let driven = self.drive_grace_build(
            sources,
            spec,
            budget,
            unique_join_id,
            join.task.request.tenant_id,
            Some(&output_budget),
            &deadline,
        );
        let mut results = match driven {
            Ok(rows) => rows,
            // A depth-cap skew error is "over budget" semantics — identical to
            // what the in-memory path surfaces — so it must map to
            // `ResourcesExhausted`, NOT `Internal`. (The envelope maps
            // `Error::MemoryExhausted` → `ErrorCode::ResourcesExhausted`; we match
            // the variant here so the wire code is correct regardless of where
            // the error was minted.) Any other error stays `Internal`.
            Err(crate::Error::MemoryExhausted { .. }) => {
                return self.response_error(join.task, ErrorCode::ResourcesExhausted);
            }
            Err(e) => {
                return self.response_error(join.task, ErrorCode::from(e));
            }
        };

        // The probe stops emitting at the row that passes the output budget.
        // The rows it kept are a prefix, so the join fails.
        if output_budget.get().exceeded() {
            return self.response_error(join.task, ErrorCode::ResourcesExhausted);
        }

        if let Err(e) = join.filter_and_project(&mut results, &self.crs_context()) {
            return self.response_error(join.task, ErrorCode::from(e));
        }
        join.apply_deferred_limit(&mut results);

        let payload = crate::data::executor::response_codec::encode_binary_rows(&results);
        self.response_with_payload(join.task, payload)
    }

    /// Drive the memory-bounded build + probe for a non-cross hash join over
    /// the supplied [`GraceSources`]. Always runs the join to completion and
    /// returns the encoded-ready join rows.
    ///
    /// The build/probe origins are whatever the caller passes: local-collection
    /// scans (local join) or staged shuffle files (cross-node shuffle-join
    /// consumer). The algorithm is identical for both — only the input origin
    /// differs.
    ///
    /// Streams the build (right) source, buffering until the per-query byte
    /// budget is crossed.
    ///
    /// - **Not crossed** (build fits budget, or `budget == 0` = unlimited): keep
    ///   the buffered build rows, build an in-memory `HashIndex`, and stream the
    ///   probe (left) source against it in bounded ≤budget batches (see
    ///   [`Self::stream_probe_against_index`]), sharing one `results` Vec and one
    ///   `index_matched` Vec across batches; a final unmatched-right sweep handles
    ///   RIGHT/FULL unmatched build rows. The probe is never fully materialized.
    /// - **Crossed**: switch to a [`PartitionedSpiller`], stream the probe into
    ///   it, complete the join, and remove the per-join spill directory.
    ///
    /// Each emitted row is charged to `output_budget` when one is given. The
    /// emission stops at the row that passes it, and the caller fails the
    /// join.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn drive_grace_build(
        &self,
        sources: GraceSources,
        spec: &GraceSpec<'_>,
        budget: usize,
        unique_join_id: u64,
        tenant_id: nodedb_types::TenantId,
        output_budget: Option<&Cell<RowBudget>>,
        deadline: &crate::data::executor::deadline::DeadlineCheck,
    ) -> crate::Result<Vec<Vec<u8>>> {
        let spill_dir = self
            .data_dir
            .join("join-spill")
            .join(format!("core-{}", self.core_id()))
            .join(format!("{unique_join_id}"));

        // Per-partition residency bound: the aggregate across P partitions stays
        // within the same `max_scan_result_bytes` budget the in-memory path uses.
        // Floored at 1 so a tiny-but-nonzero budget still spills (a 0
        // per-partition budget would make `PartitionedSpiller` never spill —
        // i.e. stay fully in memory — which would defeat the bound). We only
        // reach this path when `budget != 0`, so the floor never fabricates a
        // bound for the unlimited case.
        let per_partition_budget = (budget / GRACE_PARTITIONS).max(1);

        let mut state = BuildState::Buffering {
            docs: Vec::new(),
            bytes: 0,
        };

        // Split the sources: the build pass below consumes `build_source`, and
        // exactly one of the two mutually-exclusive completion arms
        // (streamed-probe-against-index vs. spill-probe) borrows `probe_source`
        // via `for_each(&self)`. Destructuring keeps both owned for the duration.
        let GraceSources {
            build: build_source,
            probe: probe_source,
        } = sources;

        // Stream the BUILD (right) side. The closure transitions the state from
        // Buffering to Spilling exactly once, the first time the running byte
        // total crosses `budget` (matching `scan_bytes_exceeded`: id + value
        // bytes, strict `>`).
        let build_res = build_source.for_each(self, |id, bytes| {
            if deadline.expired() {
                return Err(crate::Error::DataPlane(ErrorCode::DeadlineExceeded));
            }
            // Append this row to the active side. When a buffering side crosses
            // budget, `mem::take` the buffered rows out (leaving the buffer empty)
            // and return them so we transition Buffering → Spilling exactly once.
            // Returning the drained rows from the match arm itself means there is
            // no separate (and unreachable) re-match of the post-transition state.
            let drained: Option<Vec<(String, Vec<u8>)>> = match &mut state {
                BuildState::Buffering { docs, bytes: total } => {
                    *total = total.saturating_add(bytes.len()).saturating_add(id.len());
                    // Only the value bytes are later fed to push_build; the id
                    // is never used, so avoid the allocation.
                    docs.push((String::new(), bytes.to_vec()));
                    // budget == 0 → unlimited → never spill.
                    if budget_exceeded(*total, budget) {
                        Some(std::mem::take(docs))
                    } else {
                        None
                    }
                }
                BuildState::Spilling(spiller) => {
                    spiller.push_build(bytes)?;
                    None
                }
            };

            if let Some(drained) = drained {
                // Transition Buffering → Spilling: create the spill dir, drain the
                // buffered build rows into the spiller, then continue streaming to it.
                std::fs::create_dir_all(&spill_dir).map_err(|e| crate::Error::Storage {
                    engine: "join-spill".into(),
                    detail: format!(
                        "failed to create grace-join spill dir {}: {e}",
                        spill_dir.display()
                    ),
                })?;
                let mut spiller = PartitionedSpiller::new(
                    spec,
                    GRACE_PARTITIONS,
                    per_partition_budget,
                    // FINISH-TIME re-partition trigger: the FULL per-query budget.
                    // `finish_and_probe` materializes ONE partition at a time, so
                    // a partition is only too big to materialize when it exceeds
                    // the whole-query budget — NOT `per_partition_budget` (which is
                    // `budget / 64` and would force every partition to look
                    // oversized). When this path runs `budget != 0` always (the
                    // build side only crosses into spilling when `budget != 0`), so
                    // `materialize_cap` is a real positive bound here.
                    budget,
                    spill_dir.clone(),
                    self.spill_quota.lease(tenant_id, true),
                );
                for (_, row) in &drained {
                    spiller.push_build(row)?;
                }
                state = BuildState::Spilling(Box::new(spiller));
            }
            Ok(())
        });
        if let Err(e) = build_res {
            drop(state);
            if spill_dir.exists() {
                let _ = crate::data::executor::handlers::spill::cleanup::remove_spill_dir(
                    crate::data::executor::handlers::spill::cleanup::SpillKind::Join,
                    &spill_dir,
                );
            }
            return Err(e);
        }

        match state {
            BuildState::Buffering { docs, .. } => {
                // Build side stayed within budget — keep the buffered build rows,
                // build the in-memory index, and STREAM the probe (left) side
                // against it in bounded ≤budget batches. Byte-identical to the old
                // in-memory path: same build row set/order, same `probe_rows_into`
                // emission, same global limit / index_matched accumulation; only
                // WHEN each probe row is processed differs, never the order.
                self.stream_probe_against_index(
                    &probe_source,
                    &docs,
                    spec,
                    budget,
                    output_budget,
                    deadline,
                )
            }
            BuildState::Spilling(mut spiller) => {
                // Stream the PROBE (left) side directly into the spiller — never
                // materialized in RAM. Errors propagate (no silent drop); on any
                // error we still remove the spill dir below by routing through the
                // shared cleanup tail.
                let probe_result = (|| -> crate::Result<Vec<Vec<u8>>> {
                    probe_source.for_each(self, |_id, bytes| {
                        if deadline.expired() {
                            return Err(crate::Error::DataPlane(ErrorCode::DeadlineExceeded));
                        }
                        spiller.push_probe(bytes)
                    })?;
                    spiller.finish_and_probe(output_budget, deadline)
                })();

                // Remove the per-join spill directory regardless of outcome.
                // A cleanup that fails files its report and fails the join. A
                // probe error outranks it: the cleanup error is already filed.
                let cleanup = crate::data::executor::handlers::spill::cleanup::remove_spill_dir(
                    crate::data::executor::handlers::spill::cleanup::SpillKind::Join,
                    &spill_dir,
                );
                let rows = probe_result?;
                cleanup?;
                Ok(rows)
            }
        }
    }
}
