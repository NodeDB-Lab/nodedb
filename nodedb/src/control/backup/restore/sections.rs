// SPDX-License-Identifier: BUSL-1.1

//! Catalog-section and data-section helpers for RESTORE TENANT.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nodedb_types::backup_envelope::{
    DatabaseDataSection, Envelope, SECTION_ORIGIN_ARRAY_CATALOG, SECTION_ORIGIN_CATALOG_ROWS,
    SECTION_ORIGIN_DATABASES, SECTION_ORIGIN_INDEX_RECORDS, SECTION_ORIGIN_SOURCE_TOMBSTONES,
    SECTION_ORIGIN_SURROGATE_PK, SECTION_ORIGIN_VERIFICATION, Section, SourceTombstoneEntry,
    StoredCollectionBlob, SurrogateBindBlob,
};

use crate::Error;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::security::catalog::StoredCollection;
use crate::control::state::SharedState;
use crate::types::{SurrogateBindEntry, TenantDataSnapshot};

use super::databases::DatabaseMap;
use super::index_records::{TextBuild, apply_index_records};
use super::unchanged::leaves_row_unchanged;

/// What [`apply_metadata_sections`] wrote to the destination catalog.
pub(super) struct RestoredMetadata {
    /// Every collection written to the catalog, in section order.
    pub collections: Vec<StoredCollection>,
    /// The full-text records put `Building`. Their text indexes rebuild once
    /// every row re-issued.
    pub text_builds: Vec<TextBuild>,
}

/// Decode a `SECTION_ORIGIN_CATALOG_ROWS` payload.
pub(super) fn decode_collection_section(body: &[u8]) -> Result<Vec<StoredCollectionBlob>, Error> {
    zerompk::from_msgpack::<Vec<StoredCollectionBlob>>(body).map_err(|_| Error::Internal {
        detail: "invalid backup format: catalog-rows section is not decodable".into(),
    })
}

/// Decode one catalog-row blob and check that its name and tenant match the
/// restore target.
pub(super) fn decode_collection_blob(
    blob: &StoredCollectionBlob,
    tenant_id: u64,
) -> Result<StoredCollection, Error> {
    let coll =
        zerompk::from_msgpack::<StoredCollection>(&blob.bytes).map_err(|_| Error::Internal {
            detail: format!(
                "invalid backup format: catalog row of '{}' is not decodable",
                blob.name
            ),
        })?;
    if coll.name != blob.name || coll.tenant_id != tenant_id {
        return Err(Error::Internal {
            detail: format!(
                "invalid backup format: catalog row '{}' names collection '{}' of tenant {}, \
                 not tenant {tenant_id}",
                blob.name, coll.name, coll.tenant_id
            ),
        });
    }
    Ok(coll)
}

/// Decode a `SECTION_ORIGIN_SOURCE_TOMBSTONES` payload.
pub(super) fn decode_tombstone_section(body: &[u8]) -> Result<Vec<SourceTombstoneEntry>, Error> {
    zerompk::from_msgpack::<Vec<SourceTombstoneEntry>>(body).map_err(|_| Error::Internal {
        detail: "invalid backup format: source-tombstones section is not decodable".into(),
    })
}

/// Decode a `SECTION_ORIGIN_SURROGATE_PK` payload.
pub(super) fn decode_surrogate_pk_section(body: &[u8]) -> Result<Vec<SurrogateBindBlob>, Error> {
    zerompk::from_msgpack::<Vec<SurrogateBindBlob>>(body).map_err(|_| Error::Internal {
        detail: "invalid backup format: surrogate-pk section payload is not decodable".into(),
    })
}

/// Merge every data section and the surrogate-pk section into one
/// `TenantDataSnapshot` per source database, keyed by source database id.
pub(super) fn merge_sections(
    sections: &[Section],
) -> Result<BTreeMap<u64, TenantDataSnapshot>, Error> {
    let mut merged: BTreeMap<u64, TenantDataSnapshot> = BTreeMap::new();
    for section in sections {
        // The surrogate-pk metadata section carries the PK→surrogate identity
        // map (not a tenant snapshot). Each bind goes to its database's
        // snapshot, so the restore rebinds it in that database.
        if section.origin_node_id == SECTION_ORIGIN_SURROGATE_PK {
            let binds = decode_surrogate_pk_section(&section.body)?;
            for b in binds {
                merged
                    .entry(b.database_id)
                    .or_default()
                    .surrogate_pk
                    .push(SurrogateBindEntry {
                        database_id: b.database_id,
                        tenant_id: b.tenant_id,
                        collection: b.collection,
                        pk: b.pk,
                        surrogate: b.surrogate,
                    });
            }
            continue;
        }
        if is_metadata_section(section) {
            continue;
        }
        let data: DatabaseDataSection =
            zerompk::from_msgpack(&section.body).map_err(|_| Error::Internal {
                detail: "invalid backup format: section payload is not a database data section"
                    .into(),
            })?;
        let snap: TenantDataSnapshot =
            zerompk::from_msgpack(&data.snapshot).map_err(|_| Error::Internal {
                detail: "invalid backup format: section payload is not a tenant snapshot".into(),
            })?;
        append_snapshot(merged.entry(data.database_id).or_default(), snap);
    }
    Ok(merged)
}

/// Concatenate every section of `snap` onto `into`. Each source node holds
/// disjoint vShards, so the sections never overlap.
pub(in crate::control::backup) fn append_snapshot(
    into: &mut TenantDataSnapshot,
    snap: TenantDataSnapshot,
) {
    // Destructure exhaustively so a new field fails to compile here rather
    // than being dropped from the restore.
    let TenantDataSnapshot {
        edges,
        vectors,
        kv_tables,
        crdt_state,
        crdt_constraints,
        timeseries,
        flushed_ts_segments,
        // The restore installs the catalogs before it re-issues any row, so
        // every re-issued row keeps the `_ts_series` id it had.
        ts_series_catalogs,
        // The restore re-issues the rows as new writes in the row's mode.
        storage_conversions: _,
        // The destination builds every index its restored catalog declares,
        // and the re-issued rows maintain them.
        maintained_indexes: _,
        columnar_engines,
        vector_params,
        index_configs,
        surrogate_pk,
        tenant_edges,
        node_labels,
        node_label_versions,
        group_write_marks,
        group_proposal_keys,
        group_proposal_keys_complete_from,
        documents_versioned,
        synced_text,
        indexes_versioned,
        vector_multi_documents,
        // The restore installs every vector node at its span.
        vector_versions,
        // The restore re-issues the rows as new writes, which rebuild these
        // indexes. The source's index images serve Raft installs only.
        sparse_vectors: _,
        spatial_indexes: _,
        arrays,
        metadata_floor,
        // A backup carries no cut: it serves Raft installs only.
        group_cut_index: _,
        // A backup carries no lane state: the destination fires and
        // delivers its own writes.
        group_event_lane: _,
        // A backup carries no Calvin cut: the restore re-applies its rows
        // as new writes on the destination.
        group_calvin: _,
        // A backup carries no redo stream: its rows restore as new writes.
        group_redo_streams: _,
        // A backup carries visible edge versions only. The restore re-applies
        // them at its own ordinal, so the source's cuts, hidden versions and
        // applied ordinals never reach the destination.
        edge_hidden: _,
        edge_cuts: _,
        edge_applied: _,
        tenant_edge_cuts: _,
        tenant_edge_applied: _,
    } = snap;
    // Several nodes can list one index's members; the re-issue reads the
    // union.
    into.vector_multi_documents.extend(vector_multi_documents);
    into.documents_versioned.extend(documents_versioned);
    into.synced_text.extend(synced_text);
    into.indexes_versioned.extend(indexes_versioned);
    into.edges.extend(edges);
    into.vectors.extend(vectors);
    into.vector_versions.extend(vector_versions);
    into.vector_params.extend(vector_params);
    into.index_configs.extend(index_configs);
    into.kv_tables.extend(kv_tables);
    // CRDT state is per-collection and tenant-explicit. Loro import is a
    // monotonic merge so concatenating section contributions is safe.
    into.crdt_state.extend(crdt_state);
    into.crdt_constraints.extend(crdt_constraints);
    into.timeseries.extend(timeseries);
    into.flushed_ts_segments.extend(flushed_ts_segments);
    into.ts_series_catalogs.extend(ts_series_catalogs);
    into.columnar_engines.extend(columnar_engines);
    into.surrogate_pk.extend(surrogate_pk);
    into.arrays.extend(arrays);
    into.tenant_edges.extend(tenant_edges);
    // Each node's labels come from the source of its home vShard.
    into.node_labels.extend(node_labels);
    into.node_label_versions.extend(node_label_versions);
    // A backup carries no marks: the guard reads the destination's marks.
    into.group_write_marks.extend(group_write_marks);
    // A backup carries no proposal keys: they serve Raft installs only.
    into.group_proposal_keys.extend(group_proposal_keys);
    into.group_proposal_keys_complete_from = into
        .group_proposal_keys_complete_from
        .max(group_proposal_keys_complete_from);
    // A backup carries no floor: it serves Raft installs only.
    into.metadata_floor = into.metadata_floor.max(metadata_floor);
}

pub(super) fn is_metadata_section(section: &Section) -> bool {
    matches!(
        section.origin_node_id,
        SECTION_ORIGIN_CATALOG_ROWS
            | SECTION_ORIGIN_ARRAY_CATALOG
            | SECTION_ORIGIN_INDEX_RECORDS
            | SECTION_ORIGIN_SOURCE_TOMBSTONES
            | SECTION_ORIGIN_SURROGATE_PK
            | SECTION_ORIGIN_DATABASES
            | SECTION_ORIGIN_VERIFICATION
    )
}

/// Apply the catalog-row, source-tombstone and index-record sections to the
/// destination catalog.
/// Runs BEFORE the data-section restore, after `databases` maps every source
/// database to its destination.
///
/// Each catalog row moves to its destination database. Catalog rows are
/// proposed cluster-wide through the metadata Raft group (group 0) — exactly
/// like CREATE COLLECTION — so every node's catalog learns the restored
/// collection and can serve it. A catalog-propose failure on this path is
/// FATAL: returning the data restored but unqueryable on non-coordinator nodes
/// is the silent-partial-success anti-pattern this codebase forbids.
///
/// The index records land after every collection row, whatever the section
/// order. A full-text record then names an existing collection, and its
/// fields are declared when the caller registers that collection.
///
/// Returns every collection written to the catalog, in section order. The
/// caller registers each one with this node's Data Plane before any restored
/// row is installed or reissued: a catalog row alone leaves `doc_configs`
/// without the collection's declaration, and a reissued timeseries row
/// is then ingested into an inferred shape.
pub(super) async fn apply_metadata_sections(
    state: &Arc<SharedState>,
    tenant_id: u64,
    env: &Envelope,
    databases: &DatabaseMap,
) -> Result<RestoredMetadata, Error> {
    let mut restored: Vec<StoredCollection> = Vec::new();
    // Every collection the destination held no row of, by destination
    // database id and name.
    let mut fresh: BTreeSet<(u64, String)> = BTreeSet::new();

    for section in &env.sections {
        match section.origin_node_id {
            SECTION_ORIGIN_CATALOG_ROWS => {
                let blobs = decode_collection_section(&section.body)?;
                for blob in blobs {
                    let mut coll = decode_collection_blob(&blob, tenant_id)?;
                    coll.database_id = databases.target(blob.database_id)?.dest;
                    // The source cluster's incarnation names nothing here: an
                    // existing collection keeps its own, a new one gets one.
                    coll.incarnation = nodedb_types::Hlc::ZERO;
                    // Restored rows arrive as new writes in the row's mode. An
                    // existing collection keeps its conversion generation, so
                    // its replicas stay in step with it. A new one has none.
                    let existing = state.credentials.catalog().get_committed_collection(
                        coll.database_id,
                        tenant_id,
                        &coll.name,
                    )?;
                    if existing.is_none() {
                        fresh.insert((coll.database_id.as_u64(), coll.name.clone()));
                    }
                    coll.storage_conversion = existing
                        .as_ref()
                        .and_then(|existing| existing.storage_conversion.clone());
                    // A row the destination already holds as is needs no
                    // put. Skipping it skips the version bump and the drain
                    // that would stall concurrent writes on the collection.
                    if let Some(existing) = existing
                        && leaves_row_unchanged(&existing, &coll)?
                    {
                        restored.push(existing);
                        continue;
                    }
                    // Propose the collection so every node's applier
                    // (`catalog_entry::apply::collection::put`) writes the
                    // row — mirroring CREATE COLLECTION and DROP COLLECTION.
                    // The proposer returns once this node applied it.
                    let entry = CatalogEntry::PutCollection(Box::new(coll.clone()));
                    propose_catalog_entry_async(state, &entry).await?;
                    restored.push(coll);
                }
            }
            SECTION_ORIGIN_SOURCE_TOMBSTONES => {
                let tombs = decode_tombstone_section(&section.body)?;
                for t in tombs {
                    let database_id = databases.target(t.database_id)?.dest.as_u64();
                    // Replicate via the metadata Raft group so every node's boot WAL
                    // replay barrier matches — a coordinator-local tombstone lets purged
                    // writes resurrect on follower restart.
                    let entry = CatalogEntry::RecordWalTombstone {
                        database_id,
                        tenant_id,
                        collection: t.collection.clone(),
                        purge_lsn: t.purge_lsn,
                    };
                    propose_catalog_entry_async(state, &entry).await?;
                }
            }
            _ => {}
        }
    }
    let text_builds = apply_index_records(state, tenant_id, env, databases, &fresh).await?;
    Ok(RestoredMetadata {
        collections: restored,
        text_builds,
    })
}

#[cfg(test)]
mod tests {
    use nodedb_types::DatabaseId;
    use nodedb_types::backup_envelope::EnvelopeMeta;

    use super::*;

    fn blob_for(coll: &StoredCollection, blob_name: &str) -> StoredCollectionBlob {
        StoredCollectionBlob {
            database_id: DatabaseId::DEFAULT.as_u64(),
            name: blob_name.to_string(),
            bytes: zerompk::to_msgpack_vec(coll).expect("encode collection"),
        }
    }

    #[test]
    fn decode_collection_blob_rejects_foreign_tenant_and_name_mismatch() {
        let foreign = StoredCollection::new(2, "orders", "admin");
        let err = decode_collection_blob(&blob_for(&foreign, "orders"), 1)
            .expect_err("foreign tenant must fail");
        assert!(err.to_string().contains("not tenant 1"), "{err}");

        let own = StoredCollection::new(1, "orders", "admin");
        let err = decode_collection_blob(&blob_for(&own, "other"), 1)
            .expect_err("mismatched blob name must fail");
        assert!(err.to_string().contains("names collection"), "{err}");

        let ok = decode_collection_blob(&blob_for(&own, "orders"), 1).expect("matching tenant");
        assert_eq!(ok.tenant_id, 1);
        assert_eq!(ok.name, "orders");
    }

    #[tokio::test]
    async fn apply_metadata_sections_rejects_foreign_tenant_catalog_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            crate::wal::WalManager::open_for_testing(&dir.path().join("sections.wal"))
                .expect("wal"),
        );
        let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("shared state");

        let foreign = StoredCollection::new(2, "stolen", "admin");
        let env = Envelope {
            meta: EnvelopeMeta {
                tenant_id: 1,
                source_vshard_count: 1,
                hash_seed: 0,
                snapshot_watermark: 0,
            },
            sections: vec![Section {
                origin_node_id: SECTION_ORIGIN_CATALOG_ROWS,
                body: zerompk::to_msgpack_vec(&vec![blob_for(&foreign, "stolen")]).expect("encode"),
            }],
        };

        let err = match apply_metadata_sections(&state, 1, &env, &DatabaseMap::default()).await {
            Ok(_) => panic!("must refuse cross-tenant catalog row"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("not tenant 1"), "{err}");
        assert!(
            state
                .credentials
                .catalog()
                .get_committed_collection(DatabaseId::DEFAULT, 2, "stolen")
                .expect("catalog query")
                .is_none(),
            "foreign tenant catalog must remain untouched"
        );
    }
}
