// SPDX-License-Identifier: BUSL-1.1

//! Finish the drop of a full-text index.
//!
//! `DROP INDEX` of a full-text index first marks its record `Dropping`. A
//! `Dropping` record declares no text field and names no analyzer, so once
//! the mark applies every node's writes stop indexing its fields and tokenize
//! with the analysis the other records name. [`finish_text_index_drop`] then
//! runs, in this order:
//!
//! 1. Every node rebuilds the collection's text from the fields and the
//!    analysis the other records declare. The dropped fields leave every
//!    node's index.
//! 2. The kind's teardown runs. A full-text index holds no other state.
//! 3. The record and its owner row leave the catalog.
//!
//! An error at any step leaves the record `Dropping`. A retried `DROP
//! INDEX` and the boot reconcile both run this function again. Every step
//! is idempotent: the rebuild replaces the collection's whole text index,
//! and a core answers a repeat rebuild over the same fields at once.
//!
//! Inside an explicit transaction the mark is buffered and lands at COMMIT.
//! This function runs after it, as a deferred effect. A ROLLBACK leaves the
//! record as it was.

use crate::control::security::catalog::{IndexKind, IndexRecordState, StoredIndexRecord};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::super::super::super::index_registry::propose_delete_index_record;
use super::super::super::super::result::DdlError;
use super::text_build::{RebuildScope, rebuild_text_index};

/// Rebuild `collection`'s text without the fields of the `Dropping`
/// full-text record `index_name`, tear it down, then remove its record and
/// owner row.
///
/// A record the catalog no longer holds gets only the rebuild: another run
/// of this function finished the drop. A full-text record of `collection`
/// in another state keeps its place after the teardown. The same
/// transaction re-created the index after the drop, and the new record owns
/// the name. The rebuild then indexes the new record's fields with the new
/// record's analysis.
///
/// A record of another kind, or on another collection, also owns the name:
/// the same transaction created that index after the drop. The dropped
/// full-text index still gets its teardown. Its owner row leaves the
/// catalog when the new kind files its owner under another object type.
pub(crate) async fn finish_text_index_drop(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &str,
    index_name: &str,
) -> Result<(), DdlError> {
    rebuild_text_index(
        state,
        tenant_id,
        database_id,
        collection,
        RebuildScope::EveryNode,
    )
    .await?;

    let current = state
        .credentials
        .catalog()
        .get_index_record(database_id.as_u64(), tenant_id.as_u64(), index_name)
        .map_err(|e| DdlError::from_error_in_context("read index registry", &e))?;
    let Some(record) = current else {
        return Ok(());
    };
    if record.kind != IndexKind::FullText || record.collection != collection {
        return finish_replaced_drop(state, &record, tenant_id, database_id, collection).await;
    }

    super::teardown::teardown(state, &record, database_id, tenant_id).await?;
    if record.state != IndexRecordState::Dropping {
        return Ok(());
    }
    propose_delete_index_record(
        state,
        database_id,
        tenant_id,
        index_name,
        collection,
        IndexKind::FullText,
    )
    .await?;
    crate::control::server::shared::ddl::owner::propose_delete_owner(
        state,
        IndexKind::FullText.owner_object_type(),
        database_id.as_u64(),
        tenant_id,
        index_name,
    )
    .await
}

/// Tear down the dropped full-text index `replacement.name` of `collection`,
/// whose record `replacement` replaced: an index of another kind, or one on
/// another collection. The replacement's record stays.
async fn finish_replaced_drop(
    state: &SharedState,
    replacement: &StoredIndexRecord,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &str,
) -> Result<(), DdlError> {
    let dropped = StoredIndexRecord {
        database_id: database_id.as_u64(),
        tenant_id: tenant_id.as_u64(),
        name: replacement.name.clone(),
        kind: IndexKind::FullText,
        collection: collection.to_string(),
        fields: Vec::new(),
        is_active: true,
        state: IndexRecordState::Dropping,
        analyzer: None,
        fuzzy_default: None,
    };
    super::teardown::teardown(state, &dropped, database_id, tenant_id).await?;
    if replacement.kind.owner_object_type() == IndexKind::FullText.owner_object_type() {
        return Ok(());
    }
    crate::control::server::shared::ddl::owner::propose_delete_owner(
        state,
        IndexKind::FullText.owner_object_type(),
        database_id.as_u64(),
        tenant_id,
        &replacement.name,
    )
    .await
}

#[cfg(test)]
#[path = "text_drop_tests.rs"]
pub(crate) mod tests;
