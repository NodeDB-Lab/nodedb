// SPDX-License-Identifier: BUSL-1.1

//! The commit of a materialized-sum binding over a source that holds no rows.
//!
//! Existing source rows have no backfill, so the binding needs an empty
//! source. The target and the source commit in one batch, so both descriptors
//! drain first. An open transaction that wrote the source holds its lease
//! until it ends, and no new statement leases the source until the batch
//! applies. The emptiness scan between the two sees every committed row.

use std::sync::OnceLock;

use nodedb_types::{DatabaseId, TenantId};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_batch_checked_async;
use crate::control::security::catalog::types::MaterializedSumDef;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::materialized_sum::bound_collections;
use super::support::{err, load_active_collection};

/// Commit the binding `def` and its target column of type
/// `target_column_type`. `target_join_column` is the column `ON` names on the
/// target.
pub(super) async fn commit_binding(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    def: &MaterializedSumDef,
    target_column_type: &str,
    target_join_column: &str,
) -> Result<(), DdlError> {
    // The proposer carries `crate::Error`. A refusal keeps its own SQLSTATE
    // here and is returned in place of the proposer's error.
    let refusal: OnceLock<DdlError> = OnceLock::new();
    let refuse = |error: DdlError| {
        let detail = error.message.clone();
        refusal.get_or_init(|| error);
        crate::Error::BadRequest { detail }
    };
    let plan = |_: &_| {
        let rows = bound_collections(
            state,
            tenant_id.as_u64(),
            database_id,
            def,
            target_column_type,
            target_join_column,
        )
        .map_err(refuse)?;
        Ok(rows
            .into_iter()
            .map(|row| CatalogEntry::PutCollection(Box::new(row)))
            .collect())
    };
    let check = async {
        ensure_source_empty(state, tenant_id, database_id, &def.source_collection)
            .await
            .map_err(refuse)
    };
    let proposed = propose_catalog_batch_checked_async(state, plan, check).await;
    if let Some(error) = refusal.get() {
        return Err(error.clone());
    }
    proposed
        .map(|_| ())
        .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))
}

/// Refuse `ADD MATERIALIZED_SUM` when `source_collection` already has live rows,
/// because initial backfill of existing source rows is not supported.
async fn ensure_source_empty(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    source_collection: &str,
) -> Result<(), DdlError> {
    // A clone's rows stay in its origin until it materializes, so a scan of
    // the clone does not show whether it holds rows.
    let source = load_active_collection(state, database_id, tenant_id.as_u64(), source_collection)?;
    if source.cloned_from.is_some() {
        return Err(DdlError::from_error(
            &crate::Error::CloneWriteRequiresMaterialize {
                collection: source.name.clone(),
                engine: source.collection_type.as_str().to_string(),
                database: database_id.to_string(),
                reason: "cannot feed a MATERIALIZED_SUM while its rows stay in the clone origin",
            },
        ));
    }
    let scan_plan = crate::bridge::envelope::PhysicalPlan::Document(
        nodedb_physical::physical_plan::DocumentOp::Scan {
            collection: nodedb_types::QualifiedCollection::new(database_id, source_collection),
            limit: 1,
            offset: 0,
            sort_keys: Vec::new(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
        },
    );
    let payloads: Vec<Vec<u8>> = if let Ok(gateway) = state.installed_gateway() {
        let gw_ctx = crate::control::gateway::core::QueryContext {
            tenant_id,
            trace_id: crate::types::TraceId::ZERO,
            database_id,
            txn_id: None,
            linearizable: true,
        };
        gateway
            .execute_internal_outcome(&gw_ctx, scan_plan)
            .await
            .map_err(|e| DdlError::from_error_in_context("source emptiness scan failed", &e))?
            .payloads
    } else {
        let source_vshard =
            nodedb_types::CollectionKey::from_bare(database_id, source_collection).vshard();
        let resp = crate::control::server::dispatch_utils::dispatch_to_data_plane(
            state,
            tenant_id,
            database_id,
            source_vshard,
            scan_plan,
            crate::types::TraceId::ZERO,
        )
        .await
        .map_err(|e| DdlError::from_error_in_context("source emptiness scan failed", &e))?;
        let payload =
            crate::control::server::shared::response_payload::payload_or_typed_error(resp)
                .map_err(|e| DdlError::from_error_in_context("source emptiness scan failed", &e))?;
        vec![payload]
    };
    for payload in &payloads {
        let rows =
            crate::control::server::shared::ddl::neutral::query_functions::helpers::scan_rows(
                payload,
            )?;
        if !rows.is_empty() {
            return Err(err(
                "0A000",
                format!(
                    "cannot create MATERIALIZED_SUM on non-empty source collection \
                     '{source_collection}': initial backfill is not supported"
                ),
            ));
        }
    }
    Ok(())
}
