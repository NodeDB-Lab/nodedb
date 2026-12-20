// SPDX-License-Identifier: BUSL-1.1

//! Plan classification for transaction resolve: which KV, document and
//! columnar collections a transaction wrote. Those engines serialize from
//! the overlay, so the plan walk only collects collections and rejects the
//! ops that leave no staged post-image.

use std::collections::{BTreeMap, BTreeSet};

use nodedb_physical::physical_plan::{
    ColumnarOp, DocumentOp, KvOp, PhysicalPlan, written_collections,
};

use super::vector_primary::{VectorPrimaryCollections, VectorPrimarySpec, VectorPrimaryWrites};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId, TxnId};

/// The columnar collections a transaction wrote, each with the catalog schema
/// its INSERT plans carried (empty when none carried one).
pub(super) type ColumnarCollections = BTreeMap<String, Vec<u8>>;

/// Classify a KV op for transaction resolve: collect the collection of a
/// row-level write into `collections`, skip read-only ops, and reject the ops
/// that have no row-level redo representation.
///
/// The op's declared columns are never read here, so a pending set is
/// accepted. The redo serializes the staged value, which staging fitted.
pub(super) fn classify_kv_op(op: &KvOp, collections: &mut BTreeSet<String>) -> crate::Result<()> {
    match op {
        // Row-level writes: the resolved post-image (value or tombstone) is in
        // the overlay, keyed by collection.
        KvOp::Put { collection, .. }
        | KvOp::Insert { collection, .. }
        | KvOp::InsertIfAbsent { collection, .. }
        | KvOp::InsertOnConflictUpdate { collection, .. }
        | KvOp::Delete { collection, .. }
        | KvOp::BatchPut { collection, .. }
        | KvOp::Incr { collection, .. }
        | KvOp::IncrFloat { collection, .. }
        | KvOp::Cas { collection, .. }
        | KvOp::GetSet { collection, .. }
        | KvOp::FieldSet { collection, .. }
        | KvOp::Transfer { collection, .. }
        // Predicate DML stages each matched row's post-image or tombstone
        // at statement time, so the overlay carries it like a keyed write.
        | KvOp::PredicateUpdate { collection, .. }
        | KvOp::PredicateDelete { collection, .. } => {
            collections.insert(collection.to_string());
            Ok(())
        }
        // `TransferItem` moves a row across collections: the source holds a
        // staged tombstone and the destination a staged value.
        KvOp::TransferItem {
            source_collection,
            dest_collection,
            ..
        } => {
            collections.insert(source_collection.to_string());
            collections.insert(dest_collection.to_string());
            Ok(())
        }

        // Read-only: nothing staged, nothing to persist.
        KvOp::Get { .. }
        | KvOp::BatchGet { .. }
        | KvOp::Scan { .. }
        | KvOp::FieldGet { .. }
        | KvOp::GetTtl { .. }
        | KvOp::MaterializeScan { .. }
        | KvOp::SortedIndexRank { .. }
        | KvOp::SortedIndexTopK { .. }
        | KvOp::SortedIndexRange { .. }
        | KvOp::SortedIndexCount { .. }
        | KvOp::SortedIndexScore { .. }
        | KvOp::SortedIndexTxnRead { .. }
        // Read-only: reports what a governed write would apply, stages
        // nothing.
        | KvOp::ResolveWrite(_) => Ok(()),

        // Resolve-before-propose is an autocommit path: never staged into an
        // overlay, so no row-level redo shape carries it.
        KvOp::ResolvedWrite { .. } => Err(crate::Error::PlanError {
            detail: "kv resolved write is not supported in transaction resolve".to_string(),
        }),

        // A TTL delta resolves to a put of the row's base value carrying the
        // staged expiry, so it contributes its collection like a value write.
        KvOp::Expire { collection, .. } | KvOp::Persist { collection, .. } => {
            collections.insert(collection.to_string());
            Ok(())
        }

        // Truncate: staged as an overlay marker; the serializer emits the
        // `kv_truncate` redo ahead of the collection's row entries.
        KvOp::Truncate { collection, .. } => {
            collections.insert(collection.to_string());
            Ok(())
        }

        // Index / DDL: never stageable into the overlay, so no row-level
        // redo shape carries them.
        KvOp::RegisterIndex { .. }
        | KvOp::DropIndex { .. }
        | KvOp::RegisterSortedIndex { .. }
        | KvOp::DropSortedIndex { .. } => Err(crate::Error::PlanError {
            detail: "kv index/DDL op is not supported in transaction resolve".to_string(),
        }),
    }
}

/// Classify a Document op for transaction resolve: collect the collection of a
/// staged point/bulk write into `collections`, skip read-only ops, and reject
/// the writes that leave no overlay post-image.
pub(super) fn classify_document_op(
    op: &DocumentOp,
    collections: &mut BTreeSet<String>,
) -> crate::Result<()> {
    match op {
        // Staged writes: the resolved post-image is in the overlay, keyed by the
        // user primary key. RETURNING doesn't affect staging, so these serialize
        // from the overlay like any other point/bulk write.
        DocumentOp::PointPut { collection, .. }
        | DocumentOp::PointInsert { collection, .. }
        | DocumentOp::Upsert { collection, .. }
        | DocumentOp::PointDelete { collection, .. }
        | DocumentOp::PointUpdate { collection, .. }
        | DocumentOp::BulkUpdate { collection, .. }
        | DocumentOp::BulkDelete { collection, .. }
        // A balance write stages like any other point write: one target row,
        // one absolute post-image, keyed by the row's own surrogate.
        | DocumentOp::ApplyBalanceDelta { collection, .. }
        // A Calvin batch insert or upsert stages each row as a point write.
        | DocumentOp::BatchInsert { collection, .. }
        | DocumentOp::BatchUpsert { collection, .. } => {
            collections.insert(collection.to_string());
            Ok(())
        }
        // `INSERT ... SELECT` stages the copied rows into the target collection.
        DocumentOp::InsertSelect {
            target_collection, ..
        } => {
            collections.insert(target_collection.to_string());
            Ok(())
        }

        // Read-only families: scans, lookups, point-gets, and estimates carry
        // no persisted post-image.
        DocumentOp::ResolveWrite(_)
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. } => Ok(()),

        // Resolve-before-propose is an autocommit path: never staged into an
        // overlay, so no row-level redo shape carries it.
        DocumentOp::ResolvedWrite { .. } => Err(crate::Error::PlanError {
            detail: "document resolved write is not supported in transaction resolve".to_string(),
        }),

        // Join/merge have no per-surrogate post-image. Neither is staged, so
        // rejecting avoids a lossy redo.
        DocumentOp::UpdateFromJoin { .. } | DocumentOp::Merge { .. } => {
            Err(crate::Error::PlanError {
                detail: "document join/merge DML has no staged post-image and is not \
                         supported in transaction resolve"
                    .to_string(),
            })
        }

        // Truncate: staged as an overlay marker; the serializer emits a
        // `Delete` per removed base row ahead of the collection's overlay
        // entries.
        DocumentOp::Truncate { collection, .. } => {
            collections.insert(collection.to_string());
            Ok(())
        }

        // Index / DDL: never stageable into the overlay, so no row-level
        // redo shape carries them.
        DocumentOp::Register { .. } | DocumentOp::RegisterBatch(_)
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. } => Err(crate::Error::PlanError {
            detail: "document index/DDL op is not supported in transaction resolve".to_string(),
        }),
    }
}

/// Collect the collection of every columnar write in `op`. Reads contribute
/// nothing. A sync-provenance INSERT, DELETE or TRUNCATE is refused: the sync
/// path applies it outside any transaction, and a transaction's image record
/// carries no sync high-water mark.
pub(super) fn classify_columnar_op(
    op: &ColumnarOp,
    collections: &mut ColumnarCollections,
) -> crate::Result<()> {
    match op {
        ColumnarOp::Insert {
            collection,
            schema_bytes,
            provenance,
            ..
        } => {
            if provenance.is_some() {
                return Err(crate::Error::PlanError {
                    detail: format!(
                        "columnar insert into '{collection}' carries sync provenance, which \
                         the sync ingest path applies outside any transaction"
                    ),
                });
            }
            let entry = collections.entry(collection.to_string()).or_default();
            if entry.is_empty() {
                entry.clone_from(schema_bytes);
            }
            Ok(())
        }
        // A sync delete or truncate, as a sync insert above.
        ColumnarOp::ResolvedDelete {
            collection,
            provenance: Some(_),
            ..
        }
        | ColumnarOp::Truncate {
            collection,
            provenance: Some(_),
            ..
        } => Err(crate::Error::PlanError {
            detail: format!(
                "columnar delete on '{collection}' carries sync provenance, which the sync \
                 delete path applies outside any transaction"
            ),
        }),
        ColumnarOp::Update { collection, .. }
        | ColumnarOp::Delete { collection, .. }
        | ColumnarOp::ResolvedUpdate { collection, .. }
        | ColumnarOp::ResolvedDelete {
            collection,
            provenance: None,
            ..
        }
        | ColumnarOp::Truncate {
            collection,
            provenance: None,
            ..
        } => {
            collections.entry(collection.to_string()).or_default();
            Ok(())
        }
        ColumnarOp::Scan { .. }
        | ColumnarOp::MaterializeScan { .. }
        | ColumnarOp::ResolveDml { .. } => Ok(()),
    }
}

/// Destination collection sets populated by overlay-only classification.
pub(super) struct OverlayResolveTargets<'a> {
    pub kv: &'a mut BTreeSet<String>,
    pub doc: &'a mut BTreeSet<String>,
    pub columnar: &'a mut ColumnarCollections,
    pub vector_primary: &'a mut VectorPrimaryCollections,
}

impl CoreLoop {
    /// Discover collections present in `txn_overlays[txn_id]` without an
    /// explicit CP write plan and route each to its overlay-driven resolver.
    pub(super) fn classify_overlay_only_collections(
        &self,
        database_id: DatabaseId,
        tid: u64,
        txn_id: TxnId,
        plans: &[PhysicalPlan],
        targets: &mut OverlayResolveTargets<'_>,
    ) {
        let planned: BTreeSet<String> = written_collections(plans).into_iter().collect();
        self.classify_overlay_only_collections_with_planned(
            database_id,
            tid,
            txn_id,
            &planned,
            targets,
        );
    }

    /// Discover overlay-only collections given the pre-collected `planned`
    /// collection set from all streamed/in-memory plans.
    pub(super) fn classify_overlay_only_collections_with_planned(
        &self,
        database_id: DatabaseId,
        tid: u64,
        txn_id: TxnId,
        planned: &BTreeSet<String>,
        targets: &mut OverlayResolveTargets<'_>,
    ) {
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return;
        };
        let tenant_id = TenantId::new(tid);
        for collection in overlay.staged_collections_in_scope(database_id, tenant_id) {
            if planned.contains(&collection)
                || targets.kv.contains(&collection)
                || targets.doc.contains(&collection)
                || targets.columnar.contains_key(&collection)
                || targets.vector_primary.contains_key(&collection)
            {
                continue;
            }
            let coll_key = (database_id, tenant_id, collection.clone());
            let is_txn_created_columnar = self
                .txn_created_columnar_engines
                .get(&txn_id)
                .is_some_and(|set| set.contains(&coll_key));
            if self.columnar_engines.contains_key(&coll_key)
                || is_txn_created_columnar
                || overlay.has_base_pks(&coll_key)
            {
                targets.columnar.entry(collection).or_default();
                continue;
            }
            let doc_cfg = self.doc_config(database_id.as_u64(), tid, &collection);
            if let Some(vp) = doc_cfg.and_then(|cfg| cfg.vector_primary.as_ref()) {
                targets.vector_primary.insert(
                    collection,
                    VectorPrimaryWrites {
                        field: vp.vector_field.clone(),
                        spec: Some(VectorPrimarySpec {
                            quantization: vp.quantization,
                            storage_dtype: vp.storage_dtype,
                            payload_indexes: vp.payload_indexes.clone(),
                        }),
                        pk_by_surrogate: BTreeMap::new(),
                    },
                );
                continue;
            }
            if self
                .kv_engine
                .has_collection(database_id.as_u64(), tid, &collection)
                || overlay.has_ttl_deltas(&coll_key)
            {
                targets.kv.insert(collection);
                continue;
            }
            // CRDT and Timeseries are plan-driven only; skip non-row overlay metadata.
            if doc_cfg.is_some_and(|cfg| cfg.crdt_enabled || cfg.timeseries.is_some()) {
                continue;
            }
            targets.doc.insert(collection);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A resolve part's KV op with pending columns classifies like any
    /// other: its collection is collected and no columns are read.
    #[test]
    fn a_pending_kv_op_classifies_by_its_collection() {
        let op = KvOp::Put {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "c",
            ),
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            ttl_ms: 0,
            surrogate: nodedb_types::Surrogate::new(1),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        };
        let mut collections = BTreeSet::new();
        classify_kv_op(&op, &mut collections).expect("a pending op classifies");
        assert_eq!(
            collections.into_iter().collect::<Vec<_>>(),
            vec!["c".to_string()]
        );
    }

    #[test]
    fn classify_overlay_only_collections_routes_by_engine_without_cp_plans() {
        use nodedb_types::{RowIdentity, VectorPrimaryConfig};

        use crate::data::executor::core_loop::tests::make_core_with_dir;
        use crate::data::executor::handlers::transaction::overlay::StagedTtl;
        use crate::engine::document::store::CollectionConfig;

        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req_tx, _resp_rx) = make_core_with_dir(dir.path());
        let db = DatabaseId::DEFAULT;
        let tid = 1u64;
        let tenant = TenantId::new(tid);
        let txn = TxnId::new(91);

        let key = |name: &str| (db, tenant, name.to_string());
        core.txn_overlay_mut(txn)
            .insert_put(key("docs"), 1, &RowIdentity::from_user_key("d1"), vec![1])
            .expect("stage doc");
        core.txn_overlay_mut(txn)
            .note_base_pk(&key("col_tbl"), 2, vec![2])
            .expect("stage columnar base pk");
        core.txn_overlay_mut(txn)
            .insert_put(key("vecs"), 3, &RowIdentity::from_user_key("v1"), vec![3])
            .expect("stage vector primary");
        core.txn_overlay_mut(txn)
            .set_ttl(
                key("kv_tbl"),
                4,
                &RowIdentity::from_user_key("6b"),
                StagedTtl::ExpireAt(5000),
            )
            .expect("stage kv ttl");
        core.txn_overlay_mut(txn)
            .insert_put(
                key("crdt_tbl"),
                5,
                &RowIdentity::from_user_key("c1"),
                vec![5],
            )
            .expect("stage crdt");

        let mut vp_cfg = CollectionConfig::new("vecs");
        vp_cfg.vector_primary = Some(Box::new(VectorPrimaryConfig {
            vector_field: "emb".to_owned(),
            ..Default::default()
        }));
        core.doc_configs.insert(key("vecs"), vp_cfg);
        core.doc_configs.insert(
            key("crdt_tbl"),
            CollectionConfig::new("crdt_tbl").with_crdt(),
        );

        let (mut kv, mut doc) = (BTreeSet::new(), BTreeSet::new());
        let (mut columnar, mut vector_primary) = (BTreeMap::new(), BTreeMap::new());
        core.classify_overlay_only_collections(
            db,
            tid,
            txn,
            &[],
            &mut OverlayResolveTargets {
                kv: &mut kv,
                doc: &mut doc,
                columnar: &mut columnar,
                vector_primary: &mut vector_primary,
            },
        );
        assert_eq!(doc.into_iter().collect::<Vec<_>>(), vec!["docs"]);
        assert_eq!(kv.into_iter().collect::<Vec<_>>(), vec!["kv_tbl"]);
        assert!(columnar.contains_key("col_tbl"));
        assert_eq!(
            vector_primary.get("vecs").map(|w| w.field.as_str()),
            Some("emb")
        );
        assert!(!vector_primary.contains_key("crdt_tbl"));
    }
}
