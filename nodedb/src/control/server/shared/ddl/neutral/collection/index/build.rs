// SPDX-License-Identifier: BUSL-1.1

//! Build a secondary index committed in the `Building` state: backfill it on
//! every replica through the collection's data group, then mark it `Ready`.
//!
//! An autocommit `CREATE INDEX` runs this at once. Inside an explicit
//! transaction the statement buffers the `Building` entry and defers this to
//! COMMIT, so a ROLLBACK leaves no index entry behind.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_batch_async;
use crate::control::security::catalog::IndexBuildState;
use crate::control::server::shared::session::ddl_effect::SecondaryIndexBuild;
use crate::control::state::SharedState;

use super::super::super::super::result::DdlError;

/// Backfill `build` on every replica and flip it to `Ready`.
///
/// Used by deferred transactional DDL at COMMIT; autocommit `CREATE INDEX`
/// calls [`backfill_secondary_index`] and [`mark_ready`] directly.
pub(crate) async fn build_secondary_index(
    state: &SharedState,
    build: &SecondaryIndexBuild,
) -> Result<(), DdlError> {
    if !backfill_secondary_index(state, build).await? {
        return Ok(());
    }
    mark_ready(state, build).await
}

/// Backfill `build` on every replica without flipping the catalog descriptor
/// to `Ready`. Returns `Ok(true)` if the backfill ran, or `Ok(false)` when the
/// collection or index no longer exists.
///
/// UNIQUE violations surface as SQLSTATE 23505 and leave the index `Building`,
/// so a later `DROP INDEX` removes it after the data is fixed.
pub(crate) async fn backfill_secondary_index(
    state: &SharedState,
    build: &SecondaryIndexBuild,
) -> Result<bool, DdlError> {
    let SecondaryIndexBuild {
        tenant_id,
        database_id,
        collection,
        index_name,
        extraction_path,
        is_array,
        unique,
        case_insensitive,
        predicate,
    } = build;
    let (tenant_id, database_id) = (*tenant_id, *database_id);
    let catalog = state.credentials.catalog();
    let Some(coll) = catalog
        .get_collection(database_id, tenant_id.as_u64(), collection)
        .map_err(|e| DdlError::from_error(&e))?
        .filter(|coll| coll.indexes.iter().any(|i| &i.name == index_name))
    else {
        return Ok(false);
    };

    // A key-value collection's rows live in the KV engine, which keeps its
    // own secondary indexes: the index is built there, with a backfill.
    if coll.collection_type.is_kv() {
        let field = super::kv_index::kv_field(
            collection,
            &build_path(extraction_path, *is_array),
            &super::kv_index::KvIndexOptions {
                unique: *unique,
                case_insensitive: *case_insensitive,
                predicate: predicate.as_deref(),
            },
        )?;
        super::kv_index::register_kv_index(state, tenant_id, database_id, &coll, &field).await?;
        return Ok(true);
    }

    // The build proposal carries this node's metadata floor, so each replica
    // applies it only after the Building catalog entry. Every replica of the
    // collection's vShard builds from the rows it holds at the build's log
    // position, and adds the index to the paths it maintains in the same
    // transaction. Every write after the build maintains it. A UNIQUE
    // duplicate refuses the build on every replica with `23505`, and no
    // replica maintains the index.
    let backfill_plan = crate::bridge::envelope::PhysicalPlan::Document(
        nodedb_physical::physical_plan::DocumentOp::BackfillIndex {
            collection: nodedb_types::QualifiedCollection::new(database_id, collection),
            path: extraction_path.clone(),
            is_array: *is_array,
            unique: *unique,
            case_insensitive: *case_insensitive,
            predicate: predicate.clone(),
            owner: nodedb_physical::physical_plan::DocIndexOwner::Named(index_name.clone()),
            // The `Building` descriptor the build derives from. A retire of
            // the same name committed before it carries a lower fence.
            fence: crate::control::doc_index_install::doc_index_fence(&coll),
        },
    );
    super::engine_step::propose_index_step(
        state,
        tenant_id,
        database_id,
        collection,
        backfill_plan,
        "index backfill",
    )
    .await?;

    Ok(true)
}

/// The path as the statement named it: an array path keeps its `[]` suffix.
fn build_path(extraction_path: &str, is_array: bool) -> String {
    if is_array {
        format!("{extraction_path}[]")
    } else {
        extraction_path.to_string()
    }
}

/// Flip the built index to `Ready` on a fresh read under the DDL preparation
/// lock, so a concurrent mutation of the collection is folded in before the
/// index vector is rewritten. A collection or index dropped meanwhile leaves
/// nothing to flip.
pub(super) async fn mark_ready(
    state: &SharedState,
    build: &SecondaryIndexBuild,
) -> Result<(), DdlError> {
    propose_catalog_batch_async(state, |catalog| {
        let Some(mut ready_coll) = catalog
            .get_collection(
                build.database_id,
                build.tenant_id.as_u64(),
                &build.collection,
            )?
            .filter(|c| c.indexes.iter().any(|i| i.name == build.index_name))
        else {
            return Ok(Vec::new());
        };
        for idx in ready_coll.indexes.iter_mut() {
            if idx.name == build.index_name {
                idx.state = IndexBuildState::Ready;
            }
        }
        Ok(vec![CatalogEntry::PutCollection(Box::new(ready_coll))])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    Ok(())
}
