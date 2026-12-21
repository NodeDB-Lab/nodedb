// SPDX-License-Identifier: BUSL-1.1

//! The record group of a document or edge write.
//!
//! A write whose stored rows are decided at apply — an update's post-image, a
//! predicate's row set, a versioned row's stamp, an edge version's ordinal —
//! reports every row it stored or removed in
//! `Response::write_set`. The Control Plane journals those rows as the parts
//! of the write's record group (see `wal::redo::group`), in entry order,
//! while the write's order fence is held (see `write_order_fence`), so WAL
//! order matches the order the rows reached storage.
//!
//! Before dispatch the write appends its group's origin and opens the group:
//! its forward record followed by an announcing `WriteGroup` record, or an
//! opening `WriteGroup` record when it has no forward record or when its
//! forward record belongs inside the group. The origin's LSN is the write's
//! LSN on its core, so every event the write emits names it. Every group
//! gets at least one part, so a group whose parts never arrived shows in the
//! WAL.

use crate::bridge::envelope::{EdgeImage, PhysicalPlan, RowEffect, WriteSetEntry};
use crate::types::installed_document::InstalledDocument;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::manager::WalAppender;
use crate::wal::redo::installed_document::InstalledDocumentRedo;
use crate::wal::{RedoSubRecord, WriteGroup, WriteGroupRecord};
use nodedb_physical::physical_plan::StorageMode;
use nodedb_physical::physical_plan::{DocumentOp, GraphOp, MetaOp};
use nodedb_wal::record::RecordType;

use super::core::{WalAppendRequest, wal_append};
use super::document::{encode_document_delete_record, opening_forward_sub_record};
use super::graph::{encode_edge_delete, encode_edge_put};

/// The bytes of a part's sub-records, when one WAL record holds at most
/// `max_payload` bytes. A larger write set spreads over more parts. One
/// sub-record never splits.
pub(super) const fn part_budget(max_payload: usize) -> usize {
    max_payload.saturating_sub(2 * crate::wal::redo::continuation::RECORD_OVERHEAD)
}

/// Return `Some(collection)` when `plan` journals rows *after* the Data Plane
/// applies it, from `Response::write_set`. `None` for a plan that stores no
/// document row and no edge. The collection is the fallback an entry without
/// its own names.
pub fn plan_post_apply_redo(plan: &PhysicalPlan) -> Option<String> {
    match plan {
        PhysicalPlan::Document(op) => document_post_apply_collection(op),
        // An autocommit edge write's version ordinal is decided at apply, so
        // the edge versions it wrote are journalled after apply. Their
        // entries home to the write's own vShard.
        PhysicalPlan::Graph(
            GraphOp::EdgePut { collection, .. } | GraphOp::EdgeDelete { collection, .. },
        ) => Some(collection.to_string()),
        PhysicalPlan::Graph(
            GraphOp::EdgePutBatch { edges } | GraphOp::EdgeDeleteBatch { edges },
        ) => edges.first().map(|edge| edge.collection.to_string()),
        // A committed transaction's materialized-sum folds write rows no
        // redo sub-record names. Each write-set entry names its own target
        // collection, so the transaction's first collection is only the
        // fallback an entry without one will use.
        PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo { collections, .. }) => {
            collections.first().cloned()
        }
        _ => None,
    }
}

/// Return `Some(collection)` when the funnel opens a record group for
/// `plan`: every plan [`plan_post_apply_redo`] names, and a committed
/// transaction record that names no collection, such as one that only
/// publishes. Its finished install then leaves a part or a write set, so
/// boot never judges an installed record again. Such a record writes no
/// row, so it takes no write-order fence and no other row-write rule: only
/// its group opens. A Calvin slice that names no collection opens none.
pub fn plan_record_group(plan: &PhysicalPlan) -> Option<String> {
    if let Some(collection) = plan_post_apply_redo(plan) {
        return Some(collection);
    }
    let PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo {
        collections,
        calvin: None,
        ..
    }) = plan
    else {
        return None;
    };
    collections.is_empty().then(String::new)
}

/// [`plan_post_apply_redo`] for a document op.
fn document_post_apply_collection(op: &DocumentOp) -> Option<String> {
    match op {
        DocumentOp::PointUpdate { collection, .. }
        | DocumentOp::PointPut { collection, .. }
        | DocumentOp::PointInsert { collection, .. }
        | DocumentOp::PointDelete { collection, .. }
        | DocumentOp::Upsert { collection, .. }
        | DocumentOp::BatchUpsert { collection, .. }
        | DocumentOp::BulkUpdate { collection, .. }
        | DocumentOp::BulkDelete { collection, .. }
        | DocumentOp::BatchInsert { collection, .. }
        | DocumentOp::Truncate { collection, .. }
        | DocumentOp::ApplyBalanceDelta { collection, .. } => Some(collection.to_string()),
        DocumentOp::UpdateFromJoin {
            target_collection, ..
        }
        | DocumentOp::Merge {
            target_collection, ..
        } => Some(target_collection.to_string()),
        // Every entry of a resolved write names its own collection.
        DocumentOp::ResolvedWrite { mutations, .. } => mutations
            .first()
            .map(|mutation| mutation.collection().to_string()),
        // Reads, index DDL and the Control-Plane-expanded INSERT ... SELECT
        // write no row the post-apply redo journals.
        DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::ResolveWrite(_) => None,
    }
}

/// The origin of a write's record group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupOrigin {
    /// LSN of the origin record. The write runs at this LSN on its core, and
    /// every event it emits names it.
    pub lsn: Lsn,
}

/// What the pre-dispatch append of a grouped write produced.
#[derive(Debug, Clone, Copy)]
pub struct GroupOriginAppend {
    pub origin: GroupOrigin,
    /// See `WalAppendOutcome::resolved_now_ms`.
    pub resolved_now_ms: Option<u64>,
    /// See `WalAppendOutcome::stream_marker`.
    pub stream_marker: bool,
}

/// Append the origin of the group of `req.plan`, a write that journals rows
/// after apply.
///
/// - A point write whose apply always reports rows beyond its own (a delete,
///   a put or insert that folds sum targets) journals its forward record as
///   an opening `WriteGroup` record, so a restore that lacks the parts drops
///   the forward record with them.
/// - Any other plan with a forward record journals it as usual, and that
///   record is the origin. An announcing record follows it at once.
/// - A plan with no forward record journals an opening record with no rows.
pub fn append_group_origin(req: WalAppendRequest<'_>) -> crate::Result<GroupOriginAppend> {
    let wal = req.wal.with_event_source(req.event_source);
    let (tenant_id, vshard_id, database_id) = (req.tenant_id, req.vshard_id, req.database_id);
    let starting = |group: WriteGroup, ops: Vec<RedoSubRecord>| {
        wal.append_write_group(
            tenant_id,
            vshard_id,
            database_id,
            &WriteGroupRecord {
                schemas: Vec::new(),
                group,
                ops,
                redo: None,
            },
        )
    };
    if let PhysicalPlan::Document(op) = req.plan
        && let Some(forward) = opening_forward_sub_record(op)?
    {
        let lsn = starting(WriteGroup::OPENING, vec![forward])?;
        return Ok(GroupOriginAppend {
            origin: GroupOrigin { lsn },
            resolved_now_ms: None,
            stream_marker: false,
        });
    }
    let outcome = wal_append(req)?;
    let lsn = match outcome.lsn {
        Some(lsn) => {
            starting(WriteGroup::announcing(lsn.as_u64()), Vec::new())?;
            lsn
        }
        None => starting(WriteGroup::OPENING, Vec::new())?,
    };
    Ok(GroupOriginAppend {
        origin: GroupOrigin { lsn },
        resolved_now_ms: outcome.resolved_now_ms,
        stream_marker: outcome.stream_marker,
    })
}

/// Where [`append_group_parts`] journals a write's rows.
#[derive(Debug, Clone, Copy)]
pub struct WriteSetTarget<'a> {
    pub tenant_id: TenantId,
    /// The vShard of the write, and of every entry without its own collection.
    pub vshard_id: VShardId,
    pub database_id: DatabaseId,
    /// The collection of every entry without its own.
    pub collection: &'a str,
    /// The write's group origin.
    pub origin: GroupOrigin,
}

/// One part's home, ordered effects, and referenced schema witnesses.
pub type GroupRun = (VShardId, Vec<RedoSubRecord>, Vec<StorageMode>);

/// The parts a write set journals as, in entry order.
#[derive(Debug)]
pub struct GroupParts {
    /// Each part's vShard and sub-records. Never empty: a write set with no
    /// row to journal gets one part with no rows, which closes the group.
    pub runs: Vec<GroupRun>,
    /// Whether an entry cancels the origin.
    pub cancels_origin: bool,
}

impl GroupParts {
    /// The part count every part announces.
    pub fn count(&self) -> crate::Result<u32> {
        u32::try_from(self.runs.len()).map_err(|_| crate::Error::Internal {
            detail: format!(
                "a write set spreads over {} parts, more than a group counts",
                self.runs.len()
            ),
        })
    }
}

/// Split `write_set` into the parts of the write's group.
///
/// Consecutive entries of one vShard share a part, as long as the part stays
/// within a WAL record of `max_payload` bytes. The split depends on the write
/// set and `max_payload` alone, so boot rebuilds the same parts from a stored
/// write set and the limit stored with it.
///
/// Each sub-record journals `entry.identity` as its `document_id` and
/// `entry.surrogate` in the `u32` slot, so the Event Plane replay names the
/// row the way a live event does and the Data Plane replay keys on the
/// surrogate.
pub fn plan_group_parts(
    target: &WriteSetTarget<'_>,
    write_set: &[WriteSetEntry],
    max_payload: usize,
) -> crate::Result<GroupParts> {
    let budget = part_budget(max_payload);
    let mut runs: Vec<GroupRun> = Vec::new();
    let mut run_bytes = 0usize;
    let mut cancels_origin = false;
    for entry in write_set {
        if matches!(entry.effect, RowEffect::CancelForward) {
            cancels_origin = true;
            continue;
        }
        let vshard = entry_vshard(entry, target)?;
        let mut schemas = runs
            .last_mut()
            .filter(|(home, _, _)| *home == vshard)
            .map(|(_, _, schemas)| std::mem::take(schemas))
            .unwrap_or_default();
        let previous_schema_count = schemas.len();
        let mut sub = sub_record(entry, target.collection, &mut schemas)?.ok_or_else(|| {
            crate::Error::Internal {
                detail: "cancel entry escaped group partition".into(),
            }
        })?;
        let schema_cost = |schemas: &[StorageMode]| -> crate::Result<usize> {
            zerompk::to_msgpack_vec(&schemas)
                .map(|bytes| bytes.len())
                .map_err(|error| crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("installed schemas encode: {error}"),
                })
        };
        let mut cost = sub
            .payload
            .len()
            .saturating_add(crate::wal::redo::continuation::SUB_RECORD_OVERHEAD);
        if schemas.len() > previous_schema_count {
            cost = cost.saturating_add(schema_cost(&schemas[previous_schema_count..])?);
        }
        let fits = runs.last().is_some_and(|(home, _, _)| *home == vshard)
            && run_bytes.saturating_add(cost) <= budget;
        if fits {
            if let Some((_, ops, existing)) = runs.last_mut() {
                *existing = schemas;
                ops.push(sub);
                run_bytes += cost;
            }
            continue;
        }
        if let Some((home, _, existing)) = runs.last_mut()
            && *home == vshard
        {
            schemas.truncate(previous_schema_count);
            *existing = schemas;
        }
        let mut schemas = Vec::new();
        sub = sub_record(entry, target.collection, &mut schemas)?.ok_or_else(|| {
            crate::Error::Internal {
                detail: "cancel entry escaped group partition".into(),
            }
        })?;
        cost = sub
            .payload
            .len()
            .saturating_add(crate::wal::redo::continuation::SUB_RECORD_OVERHEAD)
            .saturating_add(schema_cost(&schemas)?);
        if cost > budget {
            return Err(crate::Error::Internal {
                detail: format!(
                    "a write-set row and schema of {cost} bytes exceeds the WAL record limit of {max_payload} bytes"
                ),
            });
        }
        run_bytes = cost;
        runs.push((vshard, vec![sub], schemas));
    }
    if runs.is_empty() {
        runs.push((target.vshard_id, Vec::new(), Vec::new()));
    }
    Ok(GroupParts {
        runs,
        cancels_origin,
    })
}

/// Append the parts of `parts` whose number `present` does not name, and
/// return the last LSN appended. A part number counts from 1.
pub fn append_planned_parts(
    wal: WalAppender<'_>,
    target: &WriteSetTarget<'_>,
    parts: GroupParts,
    present: impl Fn(u32) -> bool,
) -> crate::Result<Option<Lsn>> {
    let count = parts.count()?;
    let origin = target.origin.lsn.as_u64();
    let mut last = None;
    for (part, (vshard, ops, schemas)) in (1..=count).zip(parts.runs) {
        if present(part) {
            continue;
        }
        let record = WriteGroupRecord {
            schemas,
            group: WriteGroup::part_of(origin, part, count),
            ops,
            redo: None,
        };
        last =
            Some(wal.append_write_group(target.tenant_id, vshard, target.database_id, &record)?);
    }
    Ok(last)
}

/// Append `write_set` as the parts of the write's group, in entry order, and
/// return the last LSN appended.
///
/// When an entry cancels the origin, a `WriteAborted` marker naming it
/// follows every part, so replay never applies the origin's own rows and a
/// crash before the marker leaves the parts in place.
pub fn append_group_parts(
    wal: WalAppender<'_>,
    target: WriteSetTarget<'_>,
    write_set: &[WriteSetEntry],
) -> crate::Result<Option<Lsn>> {
    let parts = plan_group_parts(&target, write_set, wal.max_payload())?;
    let cancels_origin = parts.cancels_origin;
    let mut last = append_planned_parts(wal, &target, parts, |_| false)?;
    if cancels_origin {
        last = Some(wal.append_write_aborted(
            target.tenant_id,
            target.vshard_id,
            target.database_id,
            target.origin.lsn,
        )?);
    }
    Ok(last)
}

/// The sub-record `entry` journals, `None` for a cancel of the origin.
fn sub_record(
    entry: &WriteSetEntry,
    fallback: &str,
    schemas: &mut Vec<StorageMode>,
) -> crate::Result<Option<RedoSubRecord>> {
    let collection = entry.collection.as_deref().unwrap_or(fallback);
    let (record_type, payload) = match &entry.effect {
        RowEffect::InstalledPut { image, event } => (
            RecordType::Put,
            InstalledDocumentRedo {
                collection: collection.to_string(),
                document_id: entry.identity.as_str().to_string(),
                surrogate: entry.surrogate,
                event: event.clone(),
                image: InstalledDocument {
                    canonical: image.canonical.clone(),
                    stored: image.stored.clone(),
                    version: image.version,
                    schema: crate::wal::redo::capture::intern_schema(schemas, &image.schema)?,
                    chain_head: image.chain_head.clone(),
                },
            }
            .encode()?,
        ),
        RowEffect::Delete { system_from } => (
            RecordType::Delete,
            encode_document_delete_record(
                collection,
                entry.identity.as_str(),
                entry.surrogate,
                *system_from,
            )?,
        ),
        RowEffect::CancelForward => return Ok(None),
        RowEffect::Edge(EdgeImage::Put(put)) => (RecordType::Put, encode_edge_put(put.clone())?),
        RowEffect::Edge(EdgeImage::Delete(delete)) => {
            (RecordType::Delete, encode_edge_delete(delete.clone())?)
        }
    };
    Ok(Some(RedoSubRecord {
        record_type: record_type as u32,
        payload,
    }))
}

/// The vShard `entry`'s row homes to. A cross-collection entry homes to its
/// own collection's vShard.
fn entry_vshard(entry: &WriteSetEntry, target: &WriteSetTarget<'_>) -> crate::Result<VShardId> {
    match &entry.collection {
        // A write-set entry names its storage collection, the qualified name.
        Some(collection) => Ok(nodedb_types::CollectionKey::from_qualified_str(
            target.database_id,
            collection,
        )?
        .vshard()),
        None => Ok(target.vshard_id),
    }
}

#[cfg(test)]
#[path = "write_set_redo_tests.rs"]
mod tests;
