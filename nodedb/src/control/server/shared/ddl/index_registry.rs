// SPDX-License-Identifier: BUSL-1.1

//! Proposer helpers for the index identity registry.
//!
//! Every `CREATE [<kind>] INDEX` registers its index here and every drop
//! removes it, through the metadata raft group so all nodes list and resolve
//! the same set.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_batch_async;
use crate::control::security::catalog::{IndexKind, IndexRecordState, StoredIndexRecord};
use crate::control::server::shared::session::create_guard::ParentCollection;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::owner::owner_delete_entry;
use super::result::DdlError;

/// The identity of one index, as its creating statement declared it.
pub struct IndexRegistration<'a> {
    pub database_id: DatabaseId,
    pub tenant_id: TenantId,
    pub name: &'a str,
    pub kind: IndexKind,
    pub collection: &'a str,
    pub fields: Vec<String>,
    /// `Building` for a full-text index whose rebuild has not run yet.
    pub state: IndexRecordState,
    /// The collection as the statement read it.
    pub parent: ParentCollection,
}

/// Build a [`CatalogEntry::PutIndexRecord`] for `registration` without
/// proposing it, so callers can combine it with other entries in a batch.
pub fn index_record_entry(registration: &IndexRegistration<'_>) -> CatalogEntry {
    CatalogEntry::PutIndexRecord(Box::new(record_of(registration)))
}

/// Build the [`CatalogEntry::PutIndexRecord`] of a full-text index with the
/// analyzer and fuzzy default its statement names, without proposing it.
pub fn text_index_record_entry(
    registration: &IndexRegistration<'_>,
    analyzer: Option<String>,
    fuzzy_default: Option<bool>,
) -> CatalogEntry {
    let mut record = record_of(registration);
    record.analyzer = analyzer;
    record.fuzzy_default = fuzzy_default;
    CatalogEntry::PutIndexRecord(Box::new(record))
}

/// The record `registration` declares, with no analyzer and no fuzzy
/// default.
fn record_of(registration: &IndexRegistration<'_>) -> StoredIndexRecord {
    StoredIndexRecord {
        database_id: registration.database_id.as_u64(),
        tenant_id: registration.tenant_id.as_u64(),
        name: registration.name.to_string(),
        kind: registration.kind,
        collection: registration.collection.to_string(),
        fields: registration.fields.clone(),
        is_active: true,
        state: registration.state,
        analyzer: None,
        fuzzy_default: None,
    }
}

/// Flip a `Building` index record to `Ready` on a fresh read.
///
/// A record the catalog no longer holds, or holds under another kind, is
/// left alone: a later statement dropped or replaced it.
pub async fn propose_index_ready(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    name: &str,
    kind: IndexKind,
) -> Result<(), DdlError> {
    // The state is flipped on the record read under the preparation lock, so a
    // DROP that committed in between is not undone.
    propose_catalog_batch_async(state, |catalog| {
        let current = catalog.get_index_record(database_id.as_u64(), tenant_id.as_u64(), name)?;
        Ok(current
            .filter(|record| record.kind == kind && record.state == IndexRecordState::Building)
            .map(|mut record| {
                record.state = IndexRecordState::Ready;
                CatalogEntry::PutIndexRecord(Box::new(record))
            })
            .into_iter()
            .collect())
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    Ok(())
}

/// The live index record that holds `name`, for a CREATE of a new index of
/// any kind. `None` when the name is free.
///
/// A record a `DROP INDEX` earlier in this transaction marked `Dropping`
/// frees the name. The CREATE replaces it, and the drop's deferred effect
/// finishes the old index at COMMIT. A committed `Dropping` record holds
/// the name until a `DROP INDEX` finishes its drop: the CREATE fails with
/// 55000. `command` names the statement in every error.
pub fn index_name_holder(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    name: &str,
    command: &str,
) -> Result<Option<StoredIndexRecord>, DdlError> {
    let read_registry = |e: crate::Error| {
        DdlError::from_error_in_context(&format!("{command}: read index registry"), &e)
    };
    let catalog = state.credentials.catalog();
    let Some(holder) = catalog
        .get_index_record(database_id.as_u64(), tenant_id.as_u64(), name)
        .map_err(read_registry)?
    else {
        return Ok(None);
    };
    if holder.state != IndexRecordState::Dropping {
        return Ok(Some(holder));
    }
    let committed = catalog
        .get_committed_index_record(database_id.as_u64(), tenant_id.as_u64(), name)
        .map_err(read_registry)?;
    if committed.is_some_and(|c| c.state == IndexRecordState::Dropping) {
        return Err(DdlError::new(
            "55000",
            format!(
                "{command}: index '{name}' on '{}' is still being dropped; run DROP INDEX \
                 {name} to finish the drop, then create it again",
                holder.collection
            ),
        ));
    }
    Ok(None)
}

/// Mark `record` `Dropping`, so it declares no field while its drop runs.
///
/// Inside an explicit transaction the entry is buffered and lands at
/// COMMIT with the rest of the transaction.
pub async fn propose_index_dropping(
    state: &SharedState,
    record: &StoredIndexRecord,
) -> Result<(), DdlError> {
    // The mark goes onto the record read under the preparation lock. A name
    // another statement dropped or gave to a new index is refused.
    let mut replaced = false;
    propose_catalog_batch_async(state, |catalog| {
        let current =
            catalog.get_index_record(record.database_id, record.tenant_id, &record.name)?;
        let Some(mut current) =
            current.filter(|c| c.kind == record.kind && c.collection == record.collection)
        else {
            replaced = true;
            return Ok(Vec::new());
        };
        current.state = IndexRecordState::Dropping;
        Ok(vec![CatalogEntry::PutIndexRecord(Box::new(current))])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    if replaced {
        return Err(DdlError::new(
            "42704",
            format!("index '{}' does not exist", record.name),
        ));
    }
    Ok(())
}

/// Build a [`CatalogEntry::DeleteIndexRecord`] without proposing it, so
/// callers can combine it with other entries in a batch.
pub fn index_record_delete_entry(
    database_id: DatabaseId,
    tenant_id: TenantId,
    name: &str,
    collection: &str,
    kind: IndexKind,
) -> CatalogEntry {
    CatalogEntry::DeleteIndexRecord {
        database_id: database_id.as_u64(),
        tenant_id: tenant_id.as_u64(),
        name: name.to_string(),
        collection: collection.to_string(),
        kind,
    }
}

/// Remove index `name`'s identity record and its owner row as one batch, so
/// neither outlives the other.
///
/// The record is read under the DDL preparation lock, and `ours` says whether
/// it is still the index the caller means. A record that is gone, or that
/// `ours` refuses, is left alone and the call answers `false`.
pub async fn propose_index_removal(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    name: &str,
    ours: impl FnOnce(&StoredIndexRecord) -> bool,
) -> Result<bool, DdlError> {
    let mut removed = false;
    propose_catalog_batch_async(state, |catalog| {
        let current = catalog.get_index_record(database_id.as_u64(), tenant_id.as_u64(), name)?;
        let Some(record) = current.filter(ours) else {
            return Ok(Vec::new());
        };
        removed = true;
        Ok(vec![
            index_record_delete_entry(
                database_id,
                tenant_id,
                name,
                &record.collection,
                record.kind,
            ),
            owner_delete_entry(
                record.kind.owner_object_type(),
                database_id.as_u64(),
                tenant_id,
                name,
            ),
        ])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    Ok(removed)
}
