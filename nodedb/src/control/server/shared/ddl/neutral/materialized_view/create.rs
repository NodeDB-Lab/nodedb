// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE MATERIALIZED VIEW` handler — replicates through the
//! metadata raft group via `CatalogEntry::PutMaterializedView`.
//!
//! The catalog path (`propose_and_apply` for the view definition, then
//! `propose_and_apply` for the target collection, then
//! `register_proposed_collection`), the duplicate / source-existence checks,
//! and the target-collection descriptor run here. The result is the
//! protocol-neutral [`DdlResult`] / [`DdlError`].

use nodedb_types::DatabaseId;

use crate::control::security::catalog::{StoredCollection, StoredMaterializedView};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::create_guard::{CreateGuard, ParentCollection};
use crate::control::server::shared::session::ddl_buffer;
use crate::control::state::SharedState;

use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::propose_outcome::ProposeOutcome;

use super::super::super::result::{DdlError, DdlResult};
use super::create_streaming::create_streaming_mv;

/// The refusal for a view name that a view or a collection already holds, or
/// `None` when the name is free. A catalog-read fault is an error: a create
/// must not go on when an existence check failed.
fn name_taken(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) -> Result<Option<DdlError>, DdlError> {
    let catalog = state.credentials.catalog();
    if view_exists(state, database_id, tenant_id, name)? {
        return Ok(Some(err(
            "42P07",
            format!("materialized view '{name}' already exists"),
        )));
    }
    if catalog
        .get_collection(database_id, tenant_id, name)
        .map_err(|error| DdlError::from_error(&error))?
        .is_some()
    {
        return Ok(Some(err(
            "42P07",
            format!("collection '{name}' already exists"),
        )));
    }
    Ok(None)
}

/// Whether a materialized view of this name exists, which `IF NOT EXISTS`
/// skips. A collection of the name is never skipped.
fn view_exists(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) -> Result<bool, DdlError> {
    Ok(state
        .credentials
        .catalog()
        .get_materialized_view(database_id.as_u64(), tenant_id, name)
        .map_err(|error| DdlError::from_error(&error))?
        .is_some())
}

pub(super) fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// `CREATE MATERIALIZED VIEW <name> ON <source> AS SELECT ... [WITH (...)]`
#[allow(clippy::too_many_arguments)]
pub async fn create_materialized_view(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    source: &str,
    query_sql: &str,
    refresh_mode: &str,
    if_not_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    let name = name.to_string();
    let source = source.to_string();
    let query_sql = query_sql.to_string();
    let refresh_mode = refresh_mode.to_string();

    let tenant_id = identity.tenant_id;

    // Streaming MVs are Event-Plane objects: they source from a change stream
    // (named in the query's FROM clause) and maintain per-group partial
    // aggregates in `mv_registry`. They deliberately skip the periodic path
    // below — no `PutMaterializedView` proposal, no target collection, and no
    // `ON` source-collection existence check (those are periodic-only).
    if refresh_mode.eq_ignore_ascii_case("STREAMING") {
        return create_streaming_mv(
            state,
            identity,
            database_id,
            &name,
            &query_sql,
            if_not_exists,
        )
        .await;
    }

    // Creating a periodic view follows the node's DDL authorization mode.
    // The streaming path above checks tenant admin.
    crate::control::server::shared::ddl::neutral::object_permission::require_create_permission(
        state,
        identity,
        database_id,
        "materialized views",
    )?;
    crate::control::relation_name::check_relation_name("materialized view", &name)?;

    let parent = ParentCollection::read(state, database_id, tenant_id.as_u64(), &source)?;
    // Validate source collection exists.
    {
        let catalog = state.credentials.catalog();
        match catalog.get_collection(database_id, tenant_id.as_u64(), &source) {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Err(err(
                    "42P01",
                    format!("source collection '{source}' does not exist"),
                ));
            }
            Err(error) => return Err(DdlError::from_error(&error)),
        }

        // A catalog-read fault must abort the CREATE: proceeding can adopt a
        // same-name target over an object whose existence check transiently
        // failed.
        if let Some(taken) = name_taken(state, database_id, tenant_id.as_u64(), &name)? {
            if if_not_exists && view_exists(state, database_id, tenant_id.as_u64(), &name)? {
                return Ok(vec![DdlResult::Status {
                    command: "CREATE MATERIALIZED VIEW".to_string(),
                    rows_affected: None,
                }]);
            }
            return Err(taken);
        }
        // The view's target is a collection, which shares no name with an array.
        if catalog
            .get_array_in_database(tenant_id, database_id, &name)
            .map_err(|error| DdlError::from_error(&error))?
            .is_some()
        {
            return Err(err(
                "42P07",
                format!("relation '{name}' already exists as an array"),
            ));
        }
    }

    crate::control::planner::redaction_refusal::refuse_redacted_view_sources(
        &state.redaction,
        tenant_id.as_u64(),
        database_id,
        &source,
        &query_sql,
    )
    .map_err(|error| DdlError::from_error(&error))?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let view = StoredMaterializedView {
        database_id: database_id.as_u64(),
        tenant_id: tenant_id.as_u64(),
        name: name.clone(),
        source: source.clone(),
        query_sql,
        refresh_mode,
        owner: identity.username.clone(),
        created_at: now,
        // Stamped by the metadata applier at commit time.
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };

    // The target collection is implementation-owned: REFRESH inserts into it
    // and clients SELECT from it. The name check rejects every same-name
    // collection, so DROP can purge this target without ever deleting a
    // user-owned collection.
    let target = StoredCollection {
        tenant_id: tenant_id.as_u64(),
        name: name.clone(),
        owner: identity.username.clone(),
        created_at: now,
        deactivated_at_ns: 0,
        storage_conversion: None,
        added_columns: Vec::new(),
        descriptor_version: 0,
        constraint_version: 0,
        crdt_signing_required: false,
        modification_hlc: nodedb_types::Hlc::ZERO,
        incarnation: nodedb_types::Hlc::ZERO,
        fields: Vec::new(),
        field_defs: Vec::new(),
        event_defs: Vec::new(),
        collection_type: nodedb_types::CollectionType::document(),
        timeseries_config: None,
        conflict_policy: None,
        is_active: true,
        append_only: false,
        hash_chain: false,
        balanced: None,
        last_chain_hash: None,
        period_lock: None,
        retention_period: None,
        legal_holds: Vec::new(),
        state_constraints: Vec::new(),
        transition_checks: Vec::new(),
        type_guards: Vec::new(),
        check_constraints: Vec::new(),
        materialized_sums: Vec::new(),
        lvc_enabled: false,
        bitemporal: false,
        crdt: false,
        permission_tree_def: None,
        indexes: Vec::new(),
        size_bytes_estimate: 0,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        database_id,
        cloned_from: None,
        clone_status: nodedb_types::CloneStatus::default(),
        has_implicit_edges: false,
        declared_primary_key: Vec::new(),
    };
    // The view and its target commit as one batch. Every node's applier
    // writes the definition to local `SystemCatalog` redb so the view is
    // visible cluster-wide, and the refresh loop picks it up on its next
    // tick. The plan checks the name again under the DDL preparation lock, so
    // a concurrent create of the same name cannot be overwritten, and no
    // view commits without its target.
    let entries = vec![
        crate::control::catalog_entry::CatalogEntry::PutMaterializedView(Box::new(view)),
        crate::control::catalog_entry::CatalogEntry::PutCollection(Box::new(target.clone())),
    ];
    let guard = CreateGuard::new("materialized view", name.clone(), {
        let name = name.clone();
        move |state| Ok(name_taken(state, database_id, tenant_id.as_u64(), &name)?.is_some())
    })
    .on_collection(parent);
    let mut refused: Option<DdlError> = None;
    let mut observed: Option<CreateGuard> = None;
    let batch = propose_catalog_batch_async(state, |_catalog| {
        if ddl_buffer::is_active() {
            match guard.clone().observe_committed(state) {
                Ok(guard) => observed = Some(guard),
                Err(err) => {
                    refused = Some(err);
                    return Ok(Vec::new());
                }
            }
        }
        let checked = match name_taken(state, database_id, tenant_id.as_u64(), &name) {
            Ok(None) => guard.check_parent(state),
            Ok(Some(err)) | Err(err) => Err(err),
        };
        match checked {
            Ok(()) => Ok(entries),
            Err(err) => {
                refused = Some(err);
                Ok(Vec::new())
            }
        }
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    if let Some(err) = refused {
        if if_not_exists && view_exists(state, database_id, tenant_id.as_u64(), &name)? {
            return Ok(vec![DdlResult::Status {
                command: "CREATE MATERIALIZED VIEW".to_string(),
                rows_affected: None,
            }]);
        }
        return Err(err);
    }
    let outcome = match batch.outcome {
        BatchOutcome::Replicated { log_index } => ProposeOutcome::Replicated { log_index },
        BatchOutcome::Buffered => {
            if let Some(observed) = observed {
                ddl_buffer::attach_create_guard(batch.entries.len(), observed);
            }
            ProposeOutcome::Buffered
        }
        BatchOutcome::Empty => {
            return Err(DdlError::internal(
                "the materialized view create planned no catalog entry without a refusal",
            ));
        }
    };
    super::super::collection::register_proposed_collection(state, outcome, &target)
        .await
        .map_err(|e| DdlError::from_error(&e))?;

    tracing::info!(
        view = name,
        source,
        tenant = tenant_id.as_u64(),
        "materialized view created"
    );

    Ok(vec![DdlResult::Status {
        command: "CREATE MATERIALIZED VIEW".to_string(),
        rows_affected: None,
    }])
}
