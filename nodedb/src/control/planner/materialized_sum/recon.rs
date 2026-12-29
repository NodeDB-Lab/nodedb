// SPDX-License-Identifier: BUSL-1.1

//! The reconnaissance scan behind the predicate-driven materialized-sum
//! resolution.
//!
//! A `BulkUpdate` / `BulkDelete` / `TRUNCATE` names its rows by PREDICATE, not
//! by body: at plan time the Control Plane holds no row to read a join key off.
//! It reads them the same way the OLLP dependent-predicate path predicts its
//! write set — one scan of the same predicate, before execution — and resolves
//! the join values that scan surfaces.
//!
//! A `PointUpdate` / `PointDelete` names ONE row and carries no body either — an
//! update carries field assignments, a delete carries only a key — so its join
//! key is likewise only readable from the stored row.
//! [`recon_point_row`] reads that one row through the SAME routing, so there is
//! one way to read a source row at plan time rather than two that can disagree
//! about where the collection lives.
//!
//! Like the OLLP pre-execution scan, the read is routed through the gateway: a
//! bare local dispatch on a coordinator that does not host the collection's
//! vShard returns nothing, which will silently under-resolve and leave the
//! write with no target to address.
//!
//! # Transaction view
//!
//! Inside a transaction block the read carries the transaction's id. The Data
//! Plane then reads the transaction's staging overlay over committed base, as
//! an in-transaction `SELECT` does. A statement's write applies on top of the
//! rows the transaction's earlier statements staged, so its images are read
//! there too. A base-only read misses a row the transaction inserted and
//! returns the base value of a row it rewrote. The delta settled from such an
//! image is wrong by that row's staged contribution.
//!
//! # The cut a settled read observes
//!
//! A read a delta is settled from takes a read cut first ([`read_cut`]), then
//! reads. The cut's ordinal travels with the images onto the read-set entry.
//! A delta settled from them holds only while no committed version of the
//! rows has a later ordinal, so the apply validates the read at that ordinal.
//! A write between the cut and the read can only abort the statement, never
//! let a moved image through.
//!
//! # Plane discipline
//!
//! Runs on the coordinator's Control Plane (Tokio). The scan goes through the
//! gateway exactly as a `SELECT` does — no storage I/O and no io_uring here.

use nodedb_types::{Surrogate, TenantId};

use crate::control::state::SharedState;
use crate::types::{DatabaseId, TraceId, TxnId};
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};

/// The ordinal of a read cut taken now: every version committed after it,
/// and every version it does not cover, has a higher ordinal. A read that
/// settles a delta takes it before it reads.
pub(crate) async fn read_cut(state: &SharedState) -> crate::Result<i64> {
    let now_ms = nodedb_types::ordinal_to_ms(nodedb_types::wall_now_ns_i64());
    Ok(crate::control::read_cut::statement_cap(state, now_ms)
        .await?
        .cap)
}

/// Scan `collection` for the rows `filters` matches, returning each row's full
/// typed document, preserving `Decimal`, `Timestamp`, and other
/// `nodedb_types::Value` tags for plan-time expression evaluation.
///
/// Whole documents rather than a projection: the join column of every binding
/// the collection drives has to be readable, and so does every column an
/// expression assignment to a join column evaluates over. A projection will
/// have to enumerate all of them and will silently drop a value the assignment
/// depends on.
///
/// Empty `filters` means "no WHERE clause" — every row, which is what `TRUNCATE`
/// needs.
///
/// `txn_id` is the open transaction the statement runs in, `None` outside a
/// transaction block. See the module's transaction view.
pub(in crate::control::planner) async fn recon_scan_row_values(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    txn_id: Option<TxnId>,
    collection: &str,
    filters: Vec<u8>,
) -> crate::Result<Vec<nodedb_types::Value>> {
    let scan_plan = PhysicalPlan::Document(DocumentOp::Scan {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        filters,
        rls_filters: vec![],
        limit: usize::MAX,
        offset: 0,
        sort_keys: vec![],
        distinct: false,
        projection: vec![],
        computed_columns: vec![],
        window_functions: vec![],
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
    });

    let payloads =
        execute_read(state, tenant_id, database_id, txn_id, collection, scan_plan).await?;
    let mut rows = Vec::new();
    for payload in &payloads {
        rows.extend(decode_row_values(payload.as_slice())?);
    }
    Ok(rows)
}

/// Read the ONE stored row `surrogate` addresses, or `None` when no such row
/// exists.
///
/// The point-shaped counterpart of [`recon_scan_row_values`], for the write plans that
/// name a single row and carry no body: `PointUpdate` and `PointDelete` read
/// their join key off this image, and `PointPut` / `Upsert` read off it the join
/// key the row is ABOUT to leave, which the submitted body cannot report.
///
/// `None` is the ordinary answer, not a failure: an upsert that inserts, and an
/// update or delete whose primary key matches nothing, all rewrite no stored row
/// and so owe no target anything.
///
/// Identity is the surrogate, exactly as on the write path — `document_id` is
/// the user-facing primary key and carries no storage addressing.
///
/// `txn_id` is the open transaction the statement runs in, `None` outside a
/// transaction block. A row this transaction staged reads as staged, and a row
/// it staged a delete of reads as absent.
pub(crate) async fn recon_point_row(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    txn_id: Option<TxnId>,
    collection: &str,
    document_id: &str,
    surrogate: Surrogate,
) -> crate::Result<Option<serde_json::Value>> {
    let get_plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        document_id: document_id.to_owned(),
        surrogate: Some(surrogate),
        pk_bytes: document_id.as_bytes().to_vec(),
        // No RLS filters, for the same reason the recon scan carries none: this
        // read decides which TOTAL a write moves, not what a principal can see.
        // Filtering it will let a row the caller cannot read leave its
        // contribution stranded on a target forever.
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    });

    let payloads =
        execute_read(state, tenant_id, database_id, txn_id, collection, get_plan).await?;
    // A point get answers with the row's normalized MessagePack body, and with
    // an EMPTY payload when the row is absent.
    Ok(payloads
        .iter()
        .find(|payload| !payload.is_empty())
        .and_then(|payload| {
            crate::data::executor::response_codec::decode_body_plain_json(payload.as_slice()).ok()
        }))
}

/// Run one read plan through the gateway, returning the raw payloads.
///
/// A bare local dispatch on a coordinator that does not host the collection's
/// vShard returns nothing, which will silently under-resolve and leave the
/// write with no target to address — so every plan-time read routes through
/// the gateway.
///
/// Inside a transaction the read also folds the staging overlay. A staged
/// write moves no committed version, so the apply's check of a settled read
/// detects a concurrent commit to the rows read, and never this
/// transaction's own staged writes.
async fn execute_read(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    txn_id: Option<TxnId>,
    collection: &str,
    plan: PhysicalPlan,
) -> crate::Result<Vec<Vec<u8>>> {
    // A name that resolves to no collection key is refused before the read.
    nodedb_types::CollectionKey::from_qualified_str(database_id, collection)?;
    let gateway = state.installed_gateway()?;
    let gw_ctx = crate::control::gateway::core::QueryContext {
        tenant_id,
        trace_id: TraceId::ZERO,
        database_id,
        // The transaction's staging overlay over committed base, as an
        // in-transaction read sees it.
        txn_id,
        linearizable: true,
    };
    // A shard verdict keeps its own typed error.
    let outcome = gateway.execute_internal_outcome(&gw_ctx, plan).await?;
    Ok(outcome.payloads)
}

/// Typed counterpart of [`recon_point_row`], preserving `nodedb_types::Value`
/// tags so plan-time assignment evaluation matches the Data Plane.
pub(crate) async fn recon_point_row_value(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    txn_id: Option<TxnId>,
    collection: &str,
    document_id: &str,
    surrogate: Surrogate,
) -> crate::Result<Option<nodedb_types::Value>> {
    let get_plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        document_id: document_id.to_owned(),
        surrogate: Some(surrogate),
        pk_bytes: document_id.as_bytes().to_vec(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    });

    let payloads =
        execute_read(state, tenant_id, database_id, txn_id, collection, get_plan).await?;
    Ok(payloads
        .iter()
        .find(|payload| !payload.is_empty())
        .and_then(|payload| {
            crate::data::executor::response_codec::decode_row_body(payload.as_slice()).ok()
        }))
}

/// Decode a `DocumentOp::Scan` payload into one typed row per document.
///
/// The scan answers `{id, data}` envelopes, so each row's body is its `data`.
/// A payload in no row shape is an error. A row body that will not decode
/// carries no readable column, so it contributes no join value; it is left to
/// the write path, which fails on the same body rather than silently
/// mis-accounting it.
fn decode_row_values(payload: &[u8]) -> crate::Result<Vec<nodedb_types::Value>> {
    Ok(crate::data::executor::response_codec::scan_rows_in_context(
        payload,
        crate::data::executor::response_codec::RowContext::ScanEnvelope,
    )?
    .into_iter()
    .filter_map(|(_, body)| crate::data::executor::response_codec::decode_row_body(&body).ok())
    .collect())
}
