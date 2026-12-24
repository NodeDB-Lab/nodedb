// SPDX-License-Identifier: BUSL-1.1

//! Coordinator-side streaming gather, bounded buffer-or-spill transition for
//! local `HashJoin` inputs, and leak-proof `PlanSpillGuard` cleanup.

use std::path::PathBuf;
use std::sync::Arc;

use futures::StreamExt;
use nodedb_physical::physical_plan::{
    PhysicalPlan, QueryOp, plan_contains_cluster_partitioned_leaf,
};
use tokio::io::{AsyncWriteExt, BufWriter};

use crate::control::gateway::core::QueryContext;
use crate::control::server::exchange::read_scope::ReadScope;
use crate::control::state::SharedState;
use crate::data::executor::handlers::scan_budget::budget_exceeded;
use crate::data::executor::handlers::spill::SpillLease;
use crate::data::executor::handlers::spill::cleanup::remove_join_spill_file;
use crate::data::executor::response_codec::{
    RowContext, encode_binary_rows, flatten_rows_in_context, for_each_flat_row_in_context,
};
use crate::types::{ReadShards, TenantId};

use super::cluster_leaf::gather_cluster_partitioned;

/// Gathered join input payload: either inline flat msgpack rows or a local
/// `[u32 LE len][row-bytes]` framed spill file backed by [`SpillQuotaTracker`].
pub(crate) enum GatheredJoinPayload {
    Inline {
        rows: Vec<u8>,
        read_vshards: ReadShards,
    },
    Spilled {
        spill_path: PathBuf,
        read_vshards: ReadShards,
    },
}

/// Drop guard that unlinks any `coord-*.frames` spill files referenced by a
/// resolved plan and releases their [`SpillQuotaTracker`] leases on early exit.
pub(crate) struct PlanSpillGuard {
    spill_quota: Arc<crate::data::executor::handlers::spill::SpillQuotaTracker>,
    paths: Vec<PathBuf>,
}

impl PlanSpillGuard {
    pub(crate) fn new(
        spill_quota: Arc<crate::data::executor::handlers::spill::SpillQuotaTracker>,
    ) -> Self {
        Self {
            spill_quota,
            paths: Vec::new(),
        }
    }

    pub(crate) fn from_plan(
        spill_quota: Arc<crate::data::executor::handlers::spill::SpillQuotaTracker>,
        plan: &PhysicalPlan,
    ) -> Self {
        let mut guard = Self::new(spill_quota);
        guard.collect_from_plan(plan);
        guard
    }

    pub(crate) fn collect_from_plan(&mut self, plan: &PhysicalPlan) {
        let PhysicalPlan::Query(op) = plan else {
            return;
        };
        match op {
            QueryOp::ProviderScan {
                spill_path: Some(path),
                ..
            } => self.paths.push(PathBuf::from(path)),
            QueryOp::Exchange(ex) => self.collect_from_plan(&ex.child),
            QueryOp::UnbudgetedScan(inner) | QueryOp::PostProcess { input: inner, .. } => {
                self.collect_from_plan(inner);
            }
            QueryOp::Aggregate {
                input: Some(inner), ..
            }
            | QueryOp::PartialAggregateState {
                input: Some(inner), ..
            }
            | QueryOp::RecursiveScan {
                input: Some(inner), ..
            } => self.collect_from_plan(inner),
            QueryOp::HashJoin {
                left_input,
                right_input,
                left_bitmap,
                right_bitmap,
                ..
            } => {
                for child in [left_input, right_input, left_bitmap, right_bitmap]
                    .into_iter()
                    .flatten()
                {
                    self.collect_from_plan(child);
                }
            }
            QueryOp::NestedLoopJoin {
                left_input,
                right_input,
                ..
            }
            | QueryOp::SortMergeJoin {
                left_input,
                right_input,
                ..
            } => {
                for child in [left_input, right_input].into_iter().flatten() {
                    self.collect_from_plan(child);
                }
            }
            QueryOp::LateralTopK {
                outer_plan,
                on_subqueries,
                ..
            }
            | QueryOp::LateralLoop {
                outer_plan,
                on_subqueries,
                ..
            } => {
                self.collect_from_plan(outer_plan);
                for on in on_subqueries {
                    self.collect_from_plan(&on.plan);
                }
            }
            QueryOp::SetOp { inputs, .. } => {
                for input in inputs {
                    self.collect_from_plan(input);
                }
            }
            QueryOp::ProviderScan {
                spill_path: None, ..
            }
            | QueryOp::Aggregate { input: None, .. }
            | QueryOp::PartialAggregateState { input: None, .. }
            | QueryOp::PartialAggregate { .. }
            | QueryOp::ShuffleJoinConsume { .. }
            | QueryOp::ShuffleAggregateConsume { .. }
            | QueryOp::FacetCounts { .. }
            | QueryOp::RecursiveScan { input: None, .. }
            | QueryOp::RecursiveValue { .. } => {}
        }
    }

    /// Release ownership of tracked paths so a caller returning them out of
    /// scope does not unlink them prematurely.
    pub(crate) fn disarm(&mut self) {
        self.paths.clear();
    }
}

impl Drop for PlanSpillGuard {
    fn drop(&mut self) {
        for path in &self.paths {
            let _ = remove_join_spill_file(path);
            self.spill_quota.release_file_lease(path);
        }
    }
}

struct ActiveCoordSpill {
    path: PathBuf,
    writer: BufWriter<tokio::fs::File>,
    lease: Option<SpillLease>,
    active: bool,
}

impl ActiveCoordSpill {
    async fn create(state: &SharedState, tenant_id: TenantId) -> crate::Result<Self> {
        let path = state
            .data_dir
            .join("join-spill")
            .join(format!("coord-{}.frames", state.next_request_id()));
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| crate::Error::Storage {
                    engine: "join-spill".into(),
                    detail: format!(
                        "failed to create coordinator spill dir {}: {e}",
                        parent.display()
                    ),
                })?;
        }
        let file = tokio::fs::File::create(&path)
            .await
            .map_err(|e| crate::Error::Storage {
                engine: "join-spill".into(),
                detail: format!("failed to create coordinator spill {}: {e}", path.display()),
            })?;
        Ok(Self {
            path,
            writer: BufWriter::new(file),
            lease: Some(state.spill_quota.lease(tenant_id, true)),
            active: true,
        })
    }

    fn append_row_to_scratch(&mut self, row: &[u8], framed: &mut Vec<u8>) -> crate::Result<()> {
        let len = u32::try_from(row.len()).map_err(|_| crate::Error::Storage {
            engine: "join-spill".into(),
            detail: format!(
                "coordinator spill row length {} exceeds u32::MAX",
                row.len()
            ),
        })?;
        if let Some(lease) = self.lease.as_mut() {
            lease.try_charge((4usize + row.len()) as u64)?;
        }
        framed.extend_from_slice(&len.to_le_bytes());
        framed.extend_from_slice(row);
        Ok(())
    }

    async fn flush_chunk(&mut self, framed: &[u8]) -> crate::Result<()> {
        if framed.is_empty() {
            return Ok(());
        }
        self.writer
            .write_all(framed)
            .await
            .map_err(|e| crate::Error::Storage {
                engine: "join-spill".into(),
                detail: format!(
                    "failed to write coordinator spill {}: {e}",
                    self.path.display()
                ),
            })
    }

    async fn finish(mut self, state: &SharedState) -> crate::Result<PathBuf> {
        self.writer
            .flush()
            .await
            .map_err(|e| crate::Error::Storage {
                engine: "join-spill".into(),
                detail: format!(
                    "failed to flush coordinator spill {}: {e}",
                    self.path.display()
                ),
            })?;
        let path = self.path.clone();
        if let Some(lease) = self.lease.take() {
            state.spill_quota.register_file_lease(path.clone(), lease);
        }
        self.active = false;
        Ok(path)
    }
}

impl Drop for ActiveCoordSpill {
    fn drop(&mut self) {
        if self.active {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// Stream a child scan across its owning vShards and return either inline
/// flattened msgpack rows (within `max_scan_result_bytes`, or whenever
/// `allow_spill == false`) or a local framed spill file backed by
/// [`SpillQuotaTracker`].
pub(crate) async fn gather_all_vshards_or_spill(
    state: &SharedState,
    child: PhysicalPlan,
    scope: ReadScope<'_>,
    row_context: RowContext,
    array_rows: bool,
    allow_spill: bool,
    unbudgeted: bool,
) -> crate::Result<GatheredJoinPayload> {
    let budget = state.tuning.query.max_scan_result_bytes;

    if plan_contains_cluster_partitioned_leaf(&child) {
        let outcome = Box::pin(gather_cluster_partitioned(state, child, scope)).await?;
        let read_vshards = outcome.read_vshards.clone();
        let rows = if array_rows {
            outcome.merged_array()?
        } else {
            flatten_rows_in_context(&outcome.merged_rows(false)?, row_context)?
        };
        if allow_spill && budget_exceeded(rows.len(), budget) {
            let spill_path = spill_flat_msgpack_array(state, scope.tenant_id, &rows).await?;
            return Ok(GatheredJoinPayload::Spilled {
                spill_path,
                read_vshards,
            });
        }
        return Ok(GatheredJoinPayload::Inline { rows, read_vshards });
    }

    let dispatched = if unbudgeted {
        PhysicalPlan::Query(QueryOp::UnbudgetedScan(Box::new(child)))
    } else {
        child
    };
    let gateway = state.installed_gateway()?;
    let ctx = QueryContext {
        tenant_id: scope.tenant_id,
        trace_id: scope.trace_id,
        database_id: scope.database_id,
        txn_id: scope.txn_id,
        linearizable: scope.linearizable,
    };
    let max_stream_bytes = if allow_spill {
        usize::MAX
    } else {
        state.tuning.network.max_query_result_bytes as usize
    };
    let mut stream =
        Box::pin(gateway.stream_internal_outcome(&ctx, dispatched, max_stream_bytes)).await?;

    let mut read_vshards = ReadShards::new();
    let mut buffered_rows: Vec<Vec<u8>> = Vec::new();
    let mut raw_bytes: usize = 0;
    let mut spill_writer: Option<ActiveCoordSpill> = None;
    let mut framed_scratch: Vec<u8> = Vec::new();
    let effective_context = if array_rows {
        RowContext::Flat
    } else {
        row_context
    };

    while let Some(batch) = stream.next().await {
        let batch = batch?;
        read_vshards.merge(&batch.read_vshards);
        if batch.payload.is_empty() {
            continue;
        }
        if let Some(writer) = spill_writer.as_mut() {
            framed_scratch.clear();
            for_each_flat_row_in_context(&batch.payload, effective_context, |row| {
                writer.append_row_to_scratch(row, &mut framed_scratch)
            })?;
            writer.flush_chunk(&framed_scratch).await?;
            continue;
        }

        let mut crossed = false;
        for_each_flat_row_in_context(&batch.payload, effective_context, |row| {
            raw_bytes = raw_bytes.saturating_add(row.len());
            if allow_spill && budget_exceeded(raw_bytes, budget) {
                crossed = true;
            }
            buffered_rows.push(row.to_vec());
            Ok(())
        })?;

        if crossed {
            let mut writer = ActiveCoordSpill::create(state, scope.tenant_id).await?;
            framed_scratch.clear();
            for row in buffered_rows.drain(..) {
                writer.append_row_to_scratch(&row, &mut framed_scratch)?;
            }
            spill_writer = Some(writer);
            if let Some(writer) = spill_writer.as_mut() {
                writer.flush_chunk(&framed_scratch).await?;
            }
        }
    }

    if let Some(writer) = spill_writer {
        let spill_path = writer.finish(state).await?;
        Ok(GatheredJoinPayload::Spilled {
            spill_path,
            read_vshards,
        })
    } else {
        Ok(GatheredJoinPayload::Inline {
            rows: encode_binary_rows(&buffered_rows),
            read_vshards,
        })
    }
}

/// Spill an already-flattened msgpack row array into a framed `coord-*.frames`
/// file under `SpillQuotaTracker`.
pub(crate) async fn spill_flat_msgpack_array(
    state: &SharedState,
    tenant_id: TenantId,
    flat_array: &[u8],
) -> crate::Result<PathBuf> {
    let mut writer = ActiveCoordSpill::create(state, tenant_id).await?;
    let mut framed = Vec::new();
    for_each_flat_row_in_context(flat_array, RowContext::Flat, |row| {
        writer.append_row_to_scratch(row, &mut framed)
    })?;
    writer.flush_chunk(&framed).await?;
    writer.finish(state).await
}
