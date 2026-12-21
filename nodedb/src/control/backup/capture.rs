// SPDX-License-Identifier: BUSL-1.1

//! Capture named collections of one tenant in one database from the whole
//! cluster.
//!
//! The capture takes the same consistent cut a backup takes. Each vShard is
//! read from exactly one source node: the leader of its group. Each record is
//! kept by the source of its owner home, so a graph edge comes from the leader
//! of its `from_key(src)` vShard. The result is one merged
//! `TenantDataSnapshot`, in the shape the restore re-issue reads.

use std::collections::{BTreeSet, HashSet};

use futures::future::join_all;
use nodedb_physical::physical_plan::MetaOp;
use nodedb_types::{CollectionKeyError, DatabaseId};

use crate::Error;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::state::SharedState;
use crate::types::{RecordHomes, TenantDataSnapshot};

use super::node_snapshot::{is_self, snapshot_remote, snapshot_self};
use super::orchestrator::source_assignment;
use super::restore::sections::append_snapshot;
use super::snapshot_keys::{
    StoredRecord, extract_db_tenant_scoped_collection, homes_of_stored,
    retain_tenant_data_for_vshards, stored_collection_key,
};

/// Capture `collections` (bare names) of `tenant_id` in `database_id` from
/// every node that is the source of a vShard. `arrays` captures the arrays
/// among the names too. Any node error fails the whole capture.
pub async fn capture_collections(
    state: &SharedState,
    tenant_id: u64,
    database_id: DatabaseId,
    collections: &BTreeSet<String>,
    arrays: bool,
) -> Result<TenantDataSnapshot, Error> {
    let assignment = source_assignment(state)?;
    let watermark = super::cut::consistent_cut(state).await?;

    let per_node = join_all(
        assignment
            .into_iter()
            .map(|(node_id, source_vshards)| async move {
                let body = if is_self(state, node_id) {
                    snapshot_self(state, tenant_id, database_id, arrays).await?
                } else {
                    // The remote node takes the cut at the same watermark
                    // before it snapshots.
                    let plan = PhysicalPlan::Meta(MetaOp::CreateTenantSnapshot {
                        tenant_id,
                        cut_watermark: Some(watermark),
                        cut_capture: None,
                        arrays,
                    });
                    snapshot_remote(state, node_id, tenant_id, database_id, &plan).await?
                };
                decode_owned(
                    &body,
                    node_id,
                    tenant_id,
                    database_id,
                    &source_vshards,
                    collections,
                )
            }),
    )
    .await;

    let mut merged = TenantDataSnapshot::default();
    for snap in per_node {
        append_snapshot(&mut merged, snap?);
    }
    // The Data Plane snapshot carries no surrogate binds. They live in the
    // catalog of each node that holds their homes.
    let names: Vec<String> = collections.iter().cloned().collect();
    merged
        .surrogate_pk
        .extend(super::bind_capture::capture_binds(state, tenant_id, database_id, &names).await?);
    Ok(merged)
}

/// Decode one node's snapshot and keep only the records of the captured
/// collections whose owner home that node is the source for.
fn decode_owned(
    body: &[u8],
    node_id: u64,
    tenant_id: u64,
    database_id: DatabaseId,
    source_vshards: &HashSet<u32>,
    collections: &BTreeSet<String>,
) -> Result<TenantDataSnapshot, Error> {
    let mut snap: TenantDataSnapshot =
        zerompk::from_msgpack(body).map_err(|e| Error::Serialization {
            format: "msgpack".into(),
            detail: format!(
                "capture: decode the tenant snapshot of node {node_id}, database {}: {e}",
                database_id.as_u64()
            ),
        })?;
    let homes_of = |record: StoredRecord<'_>| homes_if_captured(database_id, collections, record);
    retain_tenant_data_for_vshards(&mut snap, tenant_id, source_vshards, homes_of)?;
    // The vector build parameters are keyed like `vectors`. The shared filter
    // leaves them alone, and a re-issue configures a collection the
    // capture does not name.
    let owned = |key: &str| -> Result<bool, Error> {
        match extract_db_tenant_scoped_collection(key, tenant_id) {
            Some(collection) => Ok(homes_of(StoredRecord::Row { collection })?
                .is_some_and(|homes| homes.owned_by(source_vshards))),
            None => Ok(false),
        }
    };
    retain_owned(&mut snap.vector_params, &owned)?;
    retain_owned(&mut snap.index_configs, &owned)?;
    Ok(snap)
}

/// Keep the entries of `entries` whose key `owned` accepts.
fn retain_owned<V>(
    entries: &mut Vec<(String, V)>,
    owned: &impl Fn(&str) -> Result<bool, Error>,
) -> Result<(), Error> {
    let mut error = None;
    entries.retain(|(key, _)| match owned(key) {
        Ok(keep) => keep,
        Err(e) => {
            error.get_or_insert(e);
            false
        }
    });
    error.map_or(Ok(()), Err)
}

/// The homes of `record`, or `None` when its collection is not one of
/// `collections`. A row whose collection is not in the stored form of
/// `database_id` is an error.
fn homes_if_captured(
    database_id: DatabaseId,
    collections: &BTreeSet<String>,
    record: StoredRecord<'_>,
) -> Result<Option<RecordHomes>, CollectionKeyError> {
    // An array is named by its bare name; every other record by its stored name.
    let captured = match record {
        StoredRecord::ArrayCells { array, .. } => collections.contains(array),
        StoredRecord::Row { .. } | StoredRecord::Edge { .. } => {
            let key = stored_collection_key(database_id, record.collection())?;
            collections.contains(key.name())
        }
    };
    if !captured {
        return Ok(None);
    }
    homes_of_stored(database_id, record).map(Some)
}

#[cfg(test)]
#[path = "capture_tests.rs"]
mod tests;
