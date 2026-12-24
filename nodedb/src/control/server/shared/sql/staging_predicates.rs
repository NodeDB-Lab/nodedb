// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral predicates for the in-transaction write-staging gate.
//! Shared by every protocol's dispatch loop; no pgwire types imported here.

use crate::bridge::envelope::PhysicalPlan;
use nodedb_physical::physical_plan::{
    ArrayOp, ColumnarInsertIntent, ColumnarOp, CrdtOp, CrdtWriteVerb, DocumentOp, GraphOp,
    KvBatchIntent, KvOp, SpatialOp, TimeseriesOp, VectorOp,
};

/// Allow-list of plans the in-transaction path stages at statement time: Document
/// point writes, predicate `BulkUpdate`/`BulkDelete`, and `Upsert`. `InsertSelect`
/// is not here — it resolves into `PointInsert` ops that flow through on their own.
pub fn is_point_write(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Document(
            DocumentOp::PointPut { .. }
                | DocumentOp::PointInsert { .. }
                | DocumentOp::PointDelete { .. }
                | DocumentOp::PointUpdate { .. }
                | DocumentOp::BulkUpdate { .. }
                | DocumentOp::BulkDelete { .. }
                | DocumentOp::Upsert { .. }
        )
    )
}

/// The command a stageable write resolves to, decided from the plan alone.
/// `ConflictUpsert` is the one shape whose tag the response decides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedWriteShape {
    Insert,
    Update,
    Delete,
    Upsert,
    ConflictUpsert,
    RawPayload,
    /// `TRUNCATE`: an overlay marker with no row count.
    Truncate,
}

/// Classify a plan into the [`StagedWriteShape`] the in-transaction staging gate
/// stages it as, or `None` if the plan is not stageable. `None` covers: Document
/// scans/reads, KV reads/autocommit-only resolve ops, Columnar/
/// Timeseries/Spatial/Graph/Array reads and maintenance ops, Vector search, every
/// `CrdtOp` other than the row writes `DocUpsert`/`DocDelete`/`DocTruncate`, and every
/// non-write-engine `PhysicalPlan` variant (`Text`, `Query`, `Meta`,
/// `ClusterArray`, `ClusterEvent`). The single-node `ArrayOp::{Put, Delete}` stages
/// here; the `ClusterArrayOp::{Put, Delete}` routing wrapper is not listed because
/// `route_in_tx_write` fans it out per vShard first (`session::array_fanout_stage`),
/// then stages each per-vShard `ArrayOp`. `Incr`/`Cas`/`GetSet`/`BatchPut` also
/// stage TTL into the overlay so a same-txn `GetTtl` sees it.
pub fn stageable_write_shape(plan: &PhysicalPlan) -> Option<StagedWriteShape> {
    match plan {
        PhysicalPlan::Document(DocumentOp::PointPut { .. } | DocumentOp::PointInsert { .. }) => {
            Some(StagedWriteShape::Insert)
        }
        PhysicalPlan::Document(DocumentOp::PointUpdate { .. } | DocumentOp::BulkUpdate { .. }) => {
            Some(StagedWriteShape::Update)
        }
        PhysicalPlan::Document(DocumentOp::PointDelete { .. } | DocumentOp::BulkDelete { .. }) => {
            Some(StagedWriteShape::Delete)
        }
        PhysicalPlan::Document(DocumentOp::Upsert { .. }) => Some(StagedWriteShape::Upsert),
        PhysicalPlan::Document(DocumentOp::Truncate { .. }) => Some(StagedWriteShape::Truncate),
        // A materialized-sum move on another shard's target row: a
        // read-modify-write of one row, staged as its post-image.
        PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta { .. }) => {
            Some(StagedWriteShape::Update)
        }
        PhysicalPlan::Document(_) => None,

        PhysicalPlan::Kv(op) => kv_write_shape(op),

        PhysicalPlan::Columnar(ColumnarOp::Insert { .. }) => Some(StagedWriteShape::Insert),
        // Same Update/Delete shapes as the Document bulk predicate-DML arms above.
        PhysicalPlan::Columnar(ColumnarOp::Update { .. } | ColumnarOp::ResolvedUpdate { .. }) => {
            Some(StagedWriteShape::Update)
        }
        // `ResolvedDelete` is the resolved-row-set form of the same statement, same shape.
        PhysicalPlan::Columnar(ColumnarOp::Delete { .. } | ColumnarOp::ResolvedDelete { .. }) => {
            Some(StagedWriteShape::Delete)
        }
        PhysicalPlan::Columnar(ColumnarOp::Truncate { .. }) => Some(StagedWriteShape::Truncate),
        PhysicalPlan::Columnar(_) => None,

        PhysicalPlan::Timeseries(TimeseriesOp::Ingest { .. }) => Some(StagedWriteShape::Insert),
        PhysicalPlan::Timeseries(TimeseriesOp::Truncate { .. }) => Some(StagedWriteShape::Truncate),
        PhysicalPlan::Timeseries(_) => None,

        PhysicalPlan::Spatial(SpatialOp::Insert { .. }) => Some(StagedWriteShape::Insert),
        PhysicalPlan::Spatial(SpatialOp::Delete { .. }) => Some(StagedWriteShape::Delete),
        PhysicalPlan::Spatial(_) => None,

        // Matches the autocommit `execute_edge_put` path: an edge either exists or it doesn't.
        PhysicalPlan::Graph(GraphOp::EdgePut { .. } | GraphOp::EdgePutBatch { .. }) => {
            Some(StagedWriteShape::Insert)
        }
        PhysicalPlan::Graph(GraphOp::EdgeDelete { .. } | GraphOp::EdgeDeleteBatch { .. }) => {
            Some(StagedWriteShape::Delete)
        }
        // Mutates an existing node's label bitset in place, not a row Insert/Delete.
        PhysicalPlan::Graph(GraphOp::SetNodeLabels { .. } | GraphOp::RemoveNodeLabels { .. }) => {
            Some(StagedWriteShape::Update)
        }
        PhysicalPlan::Graph(_) => None,

        PhysicalPlan::Array(ArrayOp::Put { .. }) => Some(StagedWriteShape::Insert),
        PhysicalPlan::Array(ArrayOp::Delete { .. }) => Some(StagedWriteShape::Delete),
        PhysicalPlan::Array(_) => None,

        // Vector-primary direct writes: the same shapes `describe_vector` renders
        // for the autocommit statement.
        PhysicalPlan::Vector(
            VectorOp::DirectInsert { .. } | VectorOp::DirectInsertIfAbsent { .. },
        ) => Some(StagedWriteShape::Insert),
        PhysicalPlan::Vector(VectorOp::DirectUpsert {
            on_conflict_updates,
            ..
        }) if !on_conflict_updates.is_empty() => Some(StagedWriteShape::ConflictUpsert),
        PhysicalPlan::Vector(VectorOp::DirectUpsert { .. }) => Some(StagedWriteShape::Upsert),
        PhysicalPlan::Vector(VectorOp::DirectDelete { .. }) => Some(StagedWriteShape::Delete),
        PhysicalPlan::Vector(VectorOp::DirectTruncate { .. }) => Some(StagedWriteShape::Truncate),
        PhysicalPlan::Vector(VectorOp::DirectUpdate { .. }) => Some(StagedWriteShape::Update),
        PhysicalPlan::Vector(_) => None,

        // A CRDT row write stages under the tag of the SQL verb that produced
        // it: the plan fixes the verb, so the shape is decided here.
        PhysicalPlan::Crdt(CrdtOp::DocUpsert { verb, .. }) => Some(match verb {
            CrdtWriteVerb::Insert => StagedWriteShape::Insert,
            CrdtWriteVerb::Upsert => StagedWriteShape::Upsert,
            CrdtWriteVerb::Update => StagedWriteShape::Update,
        }),
        PhysicalPlan::Crdt(CrdtOp::DocDelete { .. } | CrdtOp::DocDeleteMany { .. }) => {
            Some(StagedWriteShape::Delete)
        }
        PhysicalPlan::Crdt(CrdtOp::DocTruncate { .. }) => Some(StagedWriteShape::Truncate),
        // `Apply`/`ApplyAuthenticated` are refused inside a transaction by
        // `route_in_tx_write`. The `List*` edits, snapshot import, constraint
        // and policy DDL, history ops, and reads buffer for COMMIT or run as
        // reads.
        PhysicalPlan::Crdt(
            CrdtOp::Read { .. }
            | CrdtOp::Apply { .. }
            | CrdtOp::ApplyAuthenticated { .. }
            | CrdtOp::ImportSnapshot { .. }
            | CrdtOp::SetConstraints { .. }
            | CrdtOp::DropConstraints { .. }
            | CrdtOp::ReadConstraints { .. }
            | CrdtOp::SetPolicy { .. }
            | CrdtOp::GetPolicy { .. }
            | CrdtOp::ReadAtVersion { .. }
            | CrdtOp::GetVersionVector { .. }
            | CrdtOp::ExportDelta { .. }
            | CrdtOp::RestoreToVersion { .. }
            | CrdtOp::CompactAtVersion { .. }
            | CrdtOp::ListInsert { .. }
            | CrdtOp::ListDelete { .. }
            | CrdtOp::ListMove { .. }
            | CrdtOp::PreviewApply { .. }
            | CrdtOp::BuildMergeDelta { .. },
        ) => None,

        PhysicalPlan::Text(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => None,
    }
}

/// Classify a `KvOp` into the [`StagedWriteShape`] it stages as, or `None` if it
/// is a read or autocommit-only. Predicate `UPDATE`/`DELETE` stage like their
/// Document `BulkUpdate`/`BulkDelete` siblings. Exhaustive over every `KvOp`
/// variant.
fn kv_write_shape(op: &KvOp) -> Option<StagedWriteShape> {
    match op {
        // The SQL `UPSERT` statement, tagged like its `DocumentOp::Upsert`
        // sibling and like the autocommit `describe_plan` arm.
        KvOp::Put { .. }
        | KvOp::BatchPut {
            intent: KvBatchIntent::Upsert
                | KvBatchIntent::UpsertPreserve { .. }
                | KvBatchIntent::CarryAbsoluteExpiry,
            ..
        } => Some(StagedWriteShape::Upsert),
        KvOp::Insert { .. }
        | KvOp::InsertIfAbsent { .. }
        | KvOp::BatchPut {
            intent: KvBatchIntent::Put | KvBatchIntent::Insert | KvBatchIntent::InsertIfAbsent,
            ..
        } => Some(StagedWriteShape::Insert),
        KvOp::InsertOnConflictUpdate { .. }
        | KvOp::BatchPut {
            intent: KvBatchIntent::Merge { .. },
            ..
        } => Some(StagedWriteShape::ConflictUpsert),
        KvOp::BatchPut {
            intent: KvBatchIntent::UpdateIfPresent,
            ..
        } => Some(StagedWriteShape::Update),
        KvOp::Delete { .. } => Some(StagedWriteShape::Delete),
        // Predicate DML: the row set resolves against BASE ∪ OVERLAY at
        // SQL `UPDATE` on a keyed KV row (`if_present: true`) reports an
        // affected row count (`UPDATE 0` / `UPDATE 1`), like `PredicateUpdate`.
        KvOp::FieldSet {
            if_present: true, ..
        }
        | KvOp::PredicateUpdate { .. } => Some(StagedWriteShape::Update),
        KvOp::PredicateDelete { .. } => Some(StagedWriteShape::Delete),
        // These return a computed value, not a row count — forward the payload verbatim.
        KvOp::Incr { .. }
        | KvOp::IncrFloat { .. }
        | KvOp::Cas { .. }
        | KvOp::GetSet { .. }
        | KvOp::FieldSet {
            if_present: false, ..
        }
        | KvOp::Transfer { .. }
        | KvOp::TransferItem { .. } => Some(StagedWriteShape::RawPayload),
        // Mutates TTL metadata in place, not Insert/Delete of the row itself.
        KvOp::Expire { .. } | KvOp::Persist { .. } => Some(StagedWriteShape::Update),
        KvOp::Truncate { .. } => Some(StagedWriteShape::Truncate),
        KvOp::Get { .. }
        | KvOp::Scan { .. }
        | KvOp::BatchGet { .. }
        | KvOp::RegisterIndex { .. }
        | KvOp::DropIndex { .. }
        | KvOp::FieldGet { .. }
        | KvOp::GetTtl { .. }
        | KvOp::RegisterSortedIndex { .. }
        | KvOp::DropSortedIndex { .. }
        | KvOp::SortedIndexRank { .. }
        | KvOp::SortedIndexTopK { .. }
        | KvOp::SortedIndexRange { .. }
        | KvOp::SortedIndexCount { .. }
        | KvOp::SortedIndexScore { .. }
        | KvOp::SortedIndexTxnRead { .. }
        | KvOp::MaterializeScan { .. }
        // Autocommit-only: transaction resolve rejects both.
        | KvOp::ResolveWrite(_)
        | KvOp::ResolvedWrite { .. } => None,
    }
}

/// Allow-list of plans staged via `MetaOp::StageWrite`: [`is_point_write`] plus
/// stageable KV/Columnar/Timeseries/Spatial/Graph/Array writes and the
/// vector-primary direct writes. See [`stageable_write_shape`] for the per-plan
/// classification this is derived from.
pub fn is_stageable_write(plan: &PhysicalPlan) -> bool {
    stageable_write_shape(plan).is_some()
}

/// Whether an in-transaction stageable write lacks per-key conflict tracking on
/// the Data Plane and must record `ReadKey::Predicate` in the SSI read-set
/// before staging so `SERIALIZABLE` detects lost updates and phantom races.
pub fn records_predicate_read_before_stage(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Columnar(
            ColumnarOp::Insert {
                intent: ColumnarInsertIntent::Insert
                    | ColumnarInsertIntent::InsertIfAbsent
                    | ColumnarInsertIntent::Put
                    | ColumnarInsertIntent::InsertUnique,
                ..
            } | ColumnarOp::Update { .. }
                | ColumnarOp::Delete { .. }
                | ColumnarOp::ResolvedUpdate { .. }
                | ColumnarOp::ResolvedDelete { .. }
                | ColumnarOp::Truncate { .. },
        ) | PhysicalPlan::Kv(KvOp::PredicateUpdate { .. } | KvOp::PredicateDelete { .. })
            | PhysicalPlan::Spatial(SpatialOp::Delete { .. })
    )
}

/// Whether `plan` is a stageable write that answers its `RETURNING` clause
/// from the rows it stages: a Document point write, `UPSERT`, or predicate
/// `UPDATE` / `DELETE` carrying a spec. Its stage handler replies with the
/// affected count and the projected rows together.
pub fn stages_returning(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Document(
            DocumentOp::PointInsert {
                returning: Some(_),
                ..
            } | DocumentOp::PointPut {
                returning: Some(_),
                ..
            } | DocumentOp::PointUpdate {
                returning: Some(_),
                ..
            } | DocumentOp::PointDelete {
                returning: Some(_),
                ..
            } | DocumentOp::Upsert {
                returning: Some(_),
                ..
            } | DocumentOp::BulkUpdate {
                returning: Some(_),
                ..
            } | DocumentOp::BulkDelete {
                returning: Some(_),
                ..
            }
        ) | PhysicalPlan::Columnar(
            ColumnarOp::Update {
                returning: Some(_),
                ..
            } | ColumnarOp::Delete {
                returning: Some(_),
                ..
            } | ColumnarOp::ResolvedUpdate {
                returning: Some(_),
                ..
            } | ColumnarOp::ResolvedDelete {
                returning: Some(_),
                ..
            }
        )
    )
}

/// Extract affected row count from a JSON or MessagePack payload. Looks for
/// `"affected"`, `"truncated"`, `"inserted"`, `"accepted"`, or `"deleted"` — every
/// name a write emits must appear here. `None` is never a licence to default.
pub fn extract_affected_count(payload: &[u8]) -> Option<u64> {
    if payload.is_empty() {
        return None;
    }
    let v: serde_json::Value = nodedb_types::json_from_msgpack(payload)
        .ok()
        .or_else(|| sonic_rs::from_slice(payload).ok())?;
    v.get("affected")
        .or_else(|| v.get("truncated"))
        .or_else(|| v.get("inserted"))
        .or_else(|| v.get("accepted"))
        .or_else(|| v.get("deleted"))
        .and_then(|n| n.as_u64())
}

/// The `"rejected"` line count a timeseries ingest response carries. `0` for
/// a payload that carries none.
pub fn extract_rejected_count(payload: &[u8]) -> u64 {
    if payload.is_empty() {
        return 0;
    }
    nodedb_types::json_from_msgpack(payload)
        .ok()
        .or_else(|| sonic_rs::from_slice::<serde_json::Value>(payload).ok())
        .and_then(|v| v.get("rejected").and_then(|n| n.as_u64()))
        .unwrap_or(0)
}

/// The collection and `"rejected"` line count of a timeseries ingest answer
/// whose resolve rejected a line. `None` for every other payload.
pub fn extract_ingest_rejections(payload: &[u8]) -> Option<(String, u64)> {
    if payload.is_empty() {
        return None;
    }
    let v: serde_json::Value = nodedb_types::json_from_msgpack(payload)
        .ok()
        .or_else(|| sonic_rs::from_slice(payload).ok())?;
    let rejected = v.get("rejected").and_then(|n| n.as_u64())?;
    let collection = v.get("collection").and_then(|c| c.as_str())?;
    (rejected > 0).then(|| (collection.to_owned(), rejected))
}

/// The client notice for `rejected` lines of timeseries collection
/// `collection` that a statement did not store.
pub fn rejected_lines_notice(collection: &str, rejected: u64) -> String {
    format!("{rejected} line(s) of timeseries collection '{collection}' were rejected")
}

/// The affected-row count a DML response must carry, or a typed error. A
/// count-bearing plan whose response has no count is a broken handler
/// invariant — surfacing it loudly beats defaulting to `1`.
pub fn require_affected_count(payload: &[u8]) -> crate::Result<u64> {
    extract_affected_count(payload).ok_or_else(|| crate::Error::Internal {
        detail: "write response carried no affected-row count; the handler for this plan must \
                 report one (see CoreLoop::response_affected)"
            .to_owned(),
    })
}

/// Extract the `"op"` field a staged `KvOp::InsertOnConflictUpdate` or
/// conflict-patching `VectorOp::DirectUpsert` response carries (`"insert"`
/// or `"update"`). `None` for any other payload shape.
pub fn extract_kv_conflict_op(payload: &[u8]) -> Option<String> {
    if payload.is_empty() {
        return None;
    }
    let v: serde_json::Value = nodedb_types::json_from_msgpack(payload)
        .ok()
        .or_else(|| sonic_rs::from_slice(payload).ok())?;
    v.get("op").and_then(|n| n.as_str()).map(str::to_string)
}

/// Neutral classification of the command a staged write resolved to, used to
/// render a protocol-specific "command complete" tag. `KvUpsert` carries whether
/// it resolved to an update or insert — the one outcome the plan shape can't decide.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedTagKind {
    Insert,
    Update,
    Delete,
    /// An `ON CONFLICT DO UPDATE` write whose verb the stage handler decided
    /// from the row's existence: KV `InsertOnConflictUpdate` and the
    /// vector-primary `DirectUpsert` with a conflict patch. Mirrors the
    /// autocommit `DmlResultByOp` shape.
    KvUpsert {
        updated: bool,
    },
    /// The SQL `UPSERT` statement (`DocumentOp::Upsert`, `KvOp::Put`): the
    /// literal `UPSERT n` tag whatever the insert-vs-update outcome.
    Upsert,
    /// In-transaction `MERGE`, staged as concrete point ops; `affected` is the
    /// total across arms. pgwire renders `MERGE <n>`.
    Merge,
    /// In-transaction `UPDATE ... FROM <source>`, staged as `PointPut` ops;
    /// pgwire renders `UPDATE <n>`.
    UpdateFromJoin,
    /// The staged handler computed a value, not a row count (`Incr`/`IncrFloat`/
    /// `Cas`/`GetSet`) — caller forwards the payload verbatim.
    RawPayload,
    /// Bare `TRUNCATE`, no row count, matching the autocommit tag.
    Truncate,
}

impl StagedWriteShape {
    /// The tag a staged write of this shape renders, given the stage handler's
    /// response payload.
    pub fn tag_kind(self, payload: &[u8]) -> StagedTagKind {
        match self {
            StagedWriteShape::Insert => StagedTagKind::Insert,
            StagedWriteShape::Update => StagedTagKind::Update,
            StagedWriteShape::Delete => StagedTagKind::Delete,
            StagedWriteShape::Upsert => StagedTagKind::Upsert,
            // KV `InsertOnConflictUpdate` and the vector-primary `DirectUpsert` with a
            // conflict patch both decide insert-vs-update from the stage handler's response.
            StagedWriteShape::ConflictUpsert => StagedTagKind::KvUpsert {
                updated: extract_kv_conflict_op(payload).as_deref() == Some("update"),
            },
            StagedWriteShape::RawPayload => StagedTagKind::RawPayload,
            StagedWriteShape::Truncate => StagedTagKind::Truncate,
        }
    }
}

#[cfg(test)]
#[path = "staging_predicates_tests.rs"]
mod tests;
