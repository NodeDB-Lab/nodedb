// SPDX-License-Identifier: BUSL-1.1

//! The record filters a data-group snapshot build applies: which edges,
//! which node labels and which PK→surrogate binds have a home in the target
//! group.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use nodedb_types::id::DatabaseId;

use crate::Error;
use crate::control::backup::snapshot_keys::{StoredRecord, homes_of_stored};
use crate::control::security::catalog::SystemCatalog;
use crate::types::{
    HomedRecord, NodeLabelVersionEntry, NodeLabelsEntry, RecordHomes, SurrogateBindEntry,
    TenantDataSnapshot, TenantId,
};

/// The number of edge-key characters an unparseable-key error carries.
pub(crate) const EDGE_KEY_PREFIX_CHARS: usize = 32;

/// Capture the PK→surrogate binds with a home in the target group, for
/// every active collection of each tenant in `tenants`, in every database.
///
/// A bind homes on its collection's vShard and, in an edge-bearing
/// collection, on the key vShard of its key, where a live edge write binds
/// an endpoint. A group whose vShards hold an endpoint therefore ships
/// that endpoint's bind even when the collection homes elsewhere.
pub(crate) fn push_group_surrogates(
    catalog: &SystemCatalog,
    tenants: &BTreeMap<u64, BTreeSet<u64>>,
    group_vshards: &HashSet<u32>,
    merged: &mut TenantDataSnapshot,
) -> Result<(), Error> {
    let collections = catalog.load_all_collections_across_databases()?;
    for coll in collections
        .iter()
        .filter(|c| c.is_active && tenants.contains_key(&c.tenant_id))
    {
        let key = nodedb_types::CollectionKey::from_bare(coll.database_id, &coll.name);
        let holds_edges = coll.has_implicit_edges;
        // Without edges every bind homes on the collection's vShard.
        if !holds_edges && !group_vshards.contains(&key.vshard().as_u32()) {
            continue;
        }
        let bindings =
            catalog.scan_surrogates_for_collection(key, TenantId::new(coll.tenant_id))?;
        for (pk, surrogate) in bindings {
            if !bind_in_group(key, &pk, holds_edges, group_vshards) {
                continue;
            }
            merged.surrogate_pk.push(SurrogateBindEntry {
                database_id: coll.database_id.as_u64(),
                tenant_id: coll.tenant_id,
                collection: coll.name.clone(),
                pk,
                surrogate: surrogate.as_u32(),
            });
        }
    }
    Ok(())
}

/// Whether the bind of `pk` in `collection` has a home in `group_vshards`.
pub(crate) fn bind_in_group(
    collection: nodedb_types::CollectionKey<'_>,
    pk: &[u8],
    holds_edges: bool,
    group_vshards: &HashSet<u32>,
) -> bool {
    RecordHomes::of(HomedRecord::Bind {
        collection,
        key: pk,
        holds_edges,
    })
    .intersects(group_vshards)
}

/// Whether the row of the stored collection `collection` of `database_id` has
/// a home in `group_vshards`. A name not in the stored form of `database_id`
/// is not in the group: the first such error lands in `first_error`.
pub(crate) fn stored_row_in_group(
    database_id: DatabaseId,
    collection: &str,
    group_vshards: &HashSet<u32>,
    first_error: &std::cell::RefCell<Option<nodedb_types::CollectionKeyError>>,
) -> bool {
    match homes_of_stored(database_id, StoredRecord::Row { collection }) {
        Ok(homes) => homes.intersects(group_vshards),
        Err(e) => {
            first_error.borrow_mut().get_or_insert(e);
            false
        }
    }
}

/// Move the vector multi-document membership and the index history sections
/// of `snap` whose key passes `in_group` onto `merged`. Each entry is keyed
/// `"{db}:{tid}:{collection}[:suffix]"` like the index it describes.
pub(crate) fn push_group_index_sections(
    snap: &mut TenantDataSnapshot,
    in_group: &dyn Fn(&str) -> bool,
    merged: &mut TenantDataSnapshot,
) {
    fn keep<V>(
        from: &mut Vec<(String, V)>,
        in_group: &dyn Fn(&str) -> bool,
        into: &mut Vec<(String, V)>,
    ) {
        into.extend(
            std::mem::take(from)
                .into_iter()
                .filter(|(k, _)| in_group(k)),
        );
    }
    keep(
        &mut snap.vector_multi_documents,
        in_group,
        &mut merged.vector_multi_documents,
    );
    keep(
        &mut snap.vector_versions,
        in_group,
        &mut merged.vector_versions,
    );
    keep(
        &mut snap.sparse_vectors,
        in_group,
        &mut merged.sparse_vectors,
    );
    keep(
        &mut snap.spatial_indexes,
        in_group,
        &mut merged.spatial_indexes,
    );
}

/// Push the current labels and the label versions of every node whose
/// labels home on a vShard of `group_vshards` onto `merged`.
pub(crate) fn push_group_node_labels(
    labels: Vec<NodeLabelsEntry>,
    versions: Vec<NodeLabelVersionEntry>,
    group_vshards: &HashSet<u32>,
    merged: &mut TenantDataSnapshot,
) {
    let in_group =
        |node: &str| RecordHomes::of(HomedRecord::NodeLabels { node }).owned_by(group_vshards);
    merged.node_labels.extend(
        labels
            .into_iter()
            .filter(|(_, _, node, _)| in_group(node.as_str())),
    );
    merged.node_label_versions.extend(
        versions
            .into_iter()
            .filter(|(_, _, node, _, _)| in_group(node.as_str())),
    );
}

/// Push every entry of `edges`, keyed by an edge version's key, with an
/// endpoint home in `group_vshards` onto `out`, tagged with its database and
/// tenant.
///
/// The edge key carries neither the database nor the tenant, and the merged
/// snapshot applies once with no per-database dispatch, so edges travel in
/// `tenant_edges`, never in the plain `edges` field.
///
/// An unparseable edge key has no home. Leaving it out makes the replica
/// diverge, so the build fails with a storage error naming the key prefix.
pub(crate) fn push_group_edges<V>(
    edges: Vec<(String, V)>,
    database_id: DatabaseId,
    tenant_id: u64,
    group_vshards: &HashSet<u32>,
    out: &mut Vec<(u64, u64, String, V)>,
) -> Result<(), Error> {
    for (key, value) in edges {
        let Some(record) = StoredRecord::from_edge_key(&key) else {
            // The error carries a short prefix, never the full key.
            let key_prefix: String = key.chars().take(EDGE_KEY_PREFIX_CHARS).collect();
            return Err(Error::Storage {
                engine: "graph".into(),
                detail: format!(
                    "snapshot build: unparseable edge key in database {} of tenant {tenant_id}, \
                     key prefix {key_prefix:?}",
                    database_id.as_u64()
                ),
            });
        };
        if homes_of_stored(database_id, record)?.intersects(group_vshards) {
            out.push((database_id.as_u64(), tenant_id, key, value));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "snapshot_builder_filter_tests.rs"]
mod tests;
