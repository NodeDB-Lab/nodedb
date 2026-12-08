// SPDX-License-Identifier: BUSL-1.1

//! The commit of a materialized-sum binding, over a source that holds no rows.
//!
//! Existing source rows have no backfill. The target and the source commit in
//! one batch, so both descriptors drain first: no statement holds or takes a
//! lease on the source from the emptiness check to the apply. An open
//! transaction that wrote the source holds its lease until it ends.

use nodedb_types::{CollectionType, DatabaseId};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_batch_checked_async;
use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::support::err;

/// Commit `target`, which carries the new binding, over `source_collection`.
pub(super) async fn commit_binding(
    state: &SharedState,
    target: StoredCollection,
    source_collection: &str,
) -> Result<(), DdlError> {
    let tenant_id = target.tenant_id;
    let database_id = target.database_id;
    let mut refusal = None;
    let check = async {
        match ensure_source_is_empty(state, tenant_id, database_id, source_collection).await {
            Ok(()) => Ok(()),
            Err(error) => {
                let detail = error.message.clone();
                refusal = Some(error);
                Err(crate::Error::Internal { detail })
            }
        }
    };
    let proposed = propose_catalog_batch_checked_async(
        state,
        |catalog| {
            let source = catalog
                .get_collection(database_id, tenant_id, source_collection)?
                .filter(|source| source.is_active && source.name != target.name);
            let mut entries = vec![CatalogEntry::PutCollection(Box::new(target.clone()))];
            entries.extend(source.map(|source| CatalogEntry::PutCollection(Box::new(source))));
            Ok(entries)
        },
        check,
    )
    .await;
    if let Some(error) = refusal {
        return Err(error);
    }
    proposed
        .map(|_| ())
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))
}

/// Refuse binding a materialized sum to a document source that already holds
/// committed rows: existing rows have no backfill, so a later `DELETE` or
/// `UPDATE` of an uncounted row subtracts from zero and drifts the balance.
async fn ensure_source_is_empty(
    state: &SharedState,
    tenant_id: u64,
    database_id: DatabaseId,
    source_collection: &str,
) -> Result<(), DdlError> {
    let Some(source) = state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id, source_collection)
        .map_err(|e| DdlError::from_error(&e))?
        .filter(|c| c.is_active)
    else {
        return Ok(());
    };
    if !matches!(source.collection_type, CollectionType::Document(_)) {
        return Ok(());
    }
    // A clone's rows stay in its origin until it materializes, so a scan of
    // the clone does not show whether it holds rows.
    if source.cloned_from.is_some() {
        let database = state
            .credentials
            .catalog()
            .get_database(database_id)
            .map_err(|e| DdlError::from_error(&e))?
            .map(|d| d.name)
            .unwrap_or_else(|| database_id.to_string());
        return Err(DdlError::from_error(
            &crate::Error::CloneWriteRequiresMaterialize {
                collection: source.name.clone(),
                engine: source.collection_type.as_str().to_string(),
                database,
                reason: "cannot feed a MATERIALIZED_SUM while its rows stay in the clone origin",
            },
        ));
    }

    let source_vshard =
        nodedb_types::CollectionKey::from_bare(database_id, source_collection).vshard();
    let scan = crate::bridge::envelope::PhysicalPlan::Document(
        nodedb_physical::physical_plan::DocumentOp::Scan {
            collection: nodedb_types::QualifiedCollection::new(database_id, source_collection),
            limit: 1,
            offset: 0,
            sort_keys: Vec::new(),
            filters: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
            // The emptiness check reads every row. A policy filter could hide one.
            rls_filters: Vec::new(),
        },
    );
    let resp = crate::control::server::dispatch_utils::dispatch_to_data_plane(
        state,
        crate::types::TenantId::new(tenant_id),
        database_id,
        source_vshard,
        scan,
        crate::types::TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error_in_context("source scan failed", &e))?;

    if resp.status == crate::bridge::envelope::Status::Error {
        return Err(match resp.error_code.as_deref() {
            Some(code) => DdlError::from_error_in_context(
                "source scan failed",
                &crate::Error::DataPlane(code.clone()),
            ),
            None => DdlError::internal(format!(
                "source scan failed: {}",
                String::from_utf8_lossy(&resp.payload)
            )),
        });
    }

    let rows = crate::control::server::shared::ddl::neutral::query_functions::helpers::scan_rows(
        &resp.payload,
    )?;
    if !rows.is_empty() {
        return Err(err(
            "0A000",
            format!(
                "cannot add MATERIALIZED_SUM over non-empty source collection \
                 '{source_collection}'; bind before inserting source rows"
            ),
        ));
    }
    Ok(())
}
