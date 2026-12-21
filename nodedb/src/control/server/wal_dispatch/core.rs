// SPDX-License-Identifier: BUSL-1.1

#![deny(clippy::wildcard_enum_match_arm)]

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::credential::CredentialStore;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::{NO_APPLY_KEY, WalAppender, WalManager};

use super::super::wal_dispatch_kv;

/// Outcome of [`wal_append_if_write`] / [`wal_append_if_write_with_creds`]:
/// the allocated WAL LSN (if a durable record was appended) and, for a
/// TTL-bearing KV write or a timeseries ingest, the wall-clock instant
/// resolved at append time.
///
/// `resolved_now_ms` mirrors `lsn`'s cross-plane contract: the caller stamps
/// it onto the dispatched `Request` (via `WriteDispatch` / `DataPlaneDispatch`)
/// so the Data Plane's live apply installs the SAME instant the durable WAL
/// record carries, rather than re-reading the wall clock at apply time — the
/// two must agree by construction, or a crash between WAL append and apply
/// lets replay recompute `now_ms` at restart time and drift the TTL's expiry
/// forward by the crash-to-restart delay. A plain struct rather than a
/// `(Option<Lsn>, Option<u64>)` tuple: both fields are the same "maybe a
/// number" shape and trivially swappable by position across the several call
/// sites this threads through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalAppendOutcome {
    /// WAL LSN allocated for this write, or `None` for reads / control ops /
    /// WAL-bypassed writes.
    pub lsn: Option<crate::types::Lsn>,
    /// Wall-clock instant (ms since epoch) resolved for a TTL-bearing KV
    /// write's `expire_at_ms`, or a timeseries ingest's untimed rows. `None`
    /// for every other write.
    pub resolved_now_ms: Option<u64>,
    /// The record is a stream marker. Its batched install makes effects
    /// durable before the write's ack barrier, so the record must be durable
    /// before the install starts.
    pub stream_marker: bool,
}

/// Inputs for [`wal_append`]: the write's target coordinates, the plan whose
/// redo record is to be encoded, and the two optional knobs only some callers
/// need.
pub struct WalAppendRequest<'a> {
    /// The appender, which names the apply key every appended record carries.
    pub wal: WalAppender<'a>,
    /// The event source the write runs with. Every row-write record it
    /// appends carries it, so WAL replay rebuilds the event the live write
    /// emits.
    pub event_source: crate::event::EventSource,
    pub tenant_id: TenantId,
    pub vshard_id: VShardId,
    pub database_id: DatabaseId,
    pub plan: &'a PhysicalPlan,
    /// Credential store for the timeseries `wal=false` bypass check.
    pub credentials: Option<&'a CredentialStore>,
    /// Wall-clock instant (ms since epoch) to resolve a TTL-bearing KV write's
    /// `expire_at_ms`, or a timeseries ingest's untimed rows, against, instead
    /// of reading this node's clock. `Some` only when the instant was decided
    /// elsewhere and the durable record must carry that exact value: a
    /// Raft-committed entry carries the instant the proposing node resolved,
    /// and every replica's redo record — like every replica's live apply —
    /// must install it verbatim, or a replica's WAL replay resurrects a
    /// different value than its peers.
    pub now_override: Option<u64>,
}

/// Append a client autocommit write to the WAL for single-node durability.
///
/// Serializes the write as MessagePack and appends to the appropriate
/// WAL record type. Read operations are no-ops (return Ok immediately).
/// The records carry no apply key: no replicated proposal owns them. Row-write
/// records carry `EventSource::User`. Any other write goes through
/// [`wal_append`] and names its own source.
///
/// Returns the WAL LSN allocated for writes it appended (`Some`), or `None`
/// for reads / control ops that need no WAL record. The caller stamps the
/// returned LSN onto the dispatched `Request` so the Data Plane can note the
/// committed write as applied.
pub fn wal_append_if_write(
    wal: &WalManager,
    tenant_id: TenantId,
    vshard_id: VShardId,
    database_id: DatabaseId,
    plan: &PhysicalPlan,
) -> crate::Result<WalAppendOutcome> {
    wal_append_if_write_with_creds(wal, tenant_id, vshard_id, database_id, plan, None)
}

/// WAL append with optional credential store for timeseries WAL bypass check.
///
/// Returns the appended write's WAL LSN (`Some`), or `None` for reads / control
/// ops / WAL-bypassed writes.
pub fn wal_append_if_write_with_creds(
    wal: &WalManager,
    tenant_id: TenantId,
    vshard_id: VShardId,
    database_id: DatabaseId,
    plan: &PhysicalPlan,
    credentials: Option<&CredentialStore>,
) -> crate::Result<WalAppendOutcome> {
    wal_append(WalAppendRequest {
        wal: wal.appender(NO_APPLY_KEY),
        // This entry point appends a client autocommit write.
        event_source: crate::event::EventSource::User,
        tenant_id,
        vshard_id,
        database_id,
        plan,
        credentials,
        now_override: None,
    })
}

/// Encode and append the redo record for `plan`, if it is a write.
///
/// The full-control entry point behind [`wal_append_if_write`] /
/// [`wal_append_if_write_with_creds`]; callers that must pin a TTL-bearing KV
/// write's resolved instant reach for this one.
pub fn wal_append(req: WalAppendRequest<'_>) -> crate::Result<WalAppendOutcome> {
    let WalAppendRequest {
        wal,
        event_source,
        tenant_id,
        vshard_id,
        database_id,
        plan,
        credentials,
        now_override,
    } = req;
    let wal = wal.with_event_source(event_source);
    let mut resolved_now_ms: Option<u64> = None;
    let mut stream_marker = false;
    // Every engine routes through one exhaustive per-engine match (no `_`
    // catch-all anywhere, enforced by `deny(wildcard_enum_match_arm)`), so a
    // future write variant of any engine fails to compile until its durability
    // is decided by name — it can never silently become non-durable.
    let appended: Option<crate::types::Lsn> = match plan {
        PhysicalPlan::Document(op) => {
            super::document::wal_append_document_op(wal, tenant_id, vshard_id, database_id, op)?
        }
        PhysicalPlan::Vector(op) => {
            super::vector::wal_append_vector_op(wal, tenant_id, vshard_id, database_id, op)?
        }
        PhysicalPlan::Crdt(op) => {
            super::crdt::wal_append_crdt_op(wal, tenant_id, vshard_id, database_id, op)?
        }
        PhysicalPlan::Graph(op) => {
            super::graph::wal_append_graph_op(wal, tenant_id, vshard_id, database_id, op)?
        }
        PhysicalPlan::Columnar(op) => {
            super::columnar::wal_append_columnar_op(wal, tenant_id, vshard_id, database_id, op)?
        }
        // A timeseries ingest resolves the instant its untimed rows take,
        // threaded back out via `resolved_now_ms`.
        PhysicalPlan::Timeseries(op) => {
            let outcome =
                super::timeseries::wal_append_timeseries_op(super::timeseries::TimeseriesAppend {
                    wal,
                    tenant_id,
                    vshard_id,
                    database_id,
                    op,
                    credentials,
                    now_override,
                })?;
            resolved_now_ms = outcome.resolved_now_ms;
            outcome.lsn
        }
        // KV write operations — delegated to wal_dispatch_kv. A TTL-bearing
        // write resolves a wall-clock instant (`expire_at_ms`), threaded back
        // out via `resolved_now_ms`.
        PhysicalPlan::Kv(kv_op) => {
            let outcome = wal_dispatch_kv::wal_append_kv_op(
                wal,
                tenant_id,
                vshard_id,
                database_id,
                kv_op,
                now_override,
            )?;
            resolved_now_ms = outcome.resolved_now_ms;
            outcome.lsn
        }
        PhysicalPlan::Array(op) => {
            super::array::wal_append_array_op(wal, tenant_id, vshard_id, database_id, op)?
        }
        PhysicalPlan::Text(op) => {
            super::text::wal_append_text_op(wal, tenant_id, vshard_id, database_id, op)?
        }
        PhysicalPlan::Spatial(op) => {
            super::spatial::wal_append_spatial_op(wal, tenant_id, vshard_id, database_id, op)?
        }
        // A committed transaction's redo record: one `TransactionRedo` WAL
        // record per apply, on every replica, in apply order. Its commit
        // boundary lands right below it, so boot can validate a record whose
        // install has no outcome. A Calvin slice's stage vote validated it,
        // so it carries none. The instant retention is judged at is fixed
        // here once: the boundary and the dispatched install both carry it.
        PhysicalPlan::Meta(nodedb_physical::physical_plan::MetaOp::ApplyTransactionRedo {
            redo,
            sum_targets,
            origin,
            calvin,
            reads,
            snapshot_ordinal,
            pins,
            ..
        }) => {
            let payload = super::redo_marker::redo_wal_payload(redo, sum_targets, pins)?;
            stream_marker = payload.stream_marker;
            if calvin.is_some() {
                Some(wal.append_transaction_redo_bytes(
                    tenant_id,
                    vshard_id,
                    database_id,
                    &payload.bytes,
                )?)
            } else {
                let judged_at_ms = redo_judged_instant_ms(wal.system_ordinal());
                resolved_now_ms = u64::try_from(judged_at_ms).ok();
                Some(wal.append_bounded_transaction_redo_bytes(
                    tenant_id,
                    vshard_id,
                    database_id,
                    &payload.bytes,
                    crate::wal::CommitBoundary {
                        origin: *origin,
                        snapshot_ordinal: *snapshot_ordinal,
                        reads: reads.clone(),
                        judged_at_ms,
                    },
                )?)
            }
        }
        // NotAWrite — reads / query ops / control commands. `Meta` durable
        // writes (WAL append, transaction batch, Calvin apply) are logged on
        // their own dedicated paths, never through this autocommit oracle;
        // `Query` is joins/aggregates/scans; `ClusterArray` is a routing wrapper
        // resolved by the coordinator before the SPSC bridge — it fans its cells
        // out to the owning shards, and each owner's apply mints the redo for
        // the cells it actually holds. All produce no durable record here.
        PhysicalPlan::Meta(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => None,
    };
    Ok(WalAppendOutcome {
        lsn: appended,
        resolved_now_ms,
        stream_marker,
    })
}

/// The instant a committed redo's install judges retention at, in ms since
/// the Unix epoch: the millisecond of the system-time ordinal its records
/// carry, else the wall clock now.
fn redo_judged_instant_ms(system_ordinal: Option<i64>) -> i64 {
    system_ordinal.map_or_else(
        || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |elapsed| {
                    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
                })
        },
        nodedb_types::ordinal_to_ms,
    )
}

#[cfg(test)]
#[path = "core_tests.rs"]
mod tests;
