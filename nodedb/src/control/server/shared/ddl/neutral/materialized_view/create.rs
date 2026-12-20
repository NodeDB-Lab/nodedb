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
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::state::SharedState;

use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::propose_outcome::ProposeOutcome;

use super::super::super::result::{DdlError, DdlResult};
use super::super::create_propose::{Created, propose_if_free};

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

fn err(sqlstate: &str, message: String) -> DdlError {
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
    });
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
        match name_taken(state, database_id, tenant_id.as_u64(), &name) {
            Ok(None) => Ok(entries),
            Ok(Some(err)) | Err(err) => {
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

/// `CREATE MATERIALIZED VIEW <name> [ON <coll>] STREAMING AS SELECT ... FROM <stream> ...`
///
/// The handler runs the tenant-admin gate, source-stream existence check,
/// duplicate guard, catalog persist, in-memory registration, and buffer
/// backfill. The result / error types are the protocol-neutral [`DdlResult`] /
/// [`DdlError`]. The source is the change stream named in the query's FROM
/// clause, not the `ON` lineage collection.
async fn create_streaming_mv(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    query_sql: &str,
    if_not_exists: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    super::super::auth_support::require_tenant_admin(
        identity,
        "create streaming materialized views",
    )?;
    crate::control::relation_name::check_relation_name("materialized view", name)?;

    let tenant_id = identity.tenant_id.as_u64();
    if if_not_exists
        && state
            .mv_registry
            .get_def(database_id, tenant_id, name)
            .is_some()
    {
        return Ok(vec![DdlResult::Status {
            command: "CREATE MATERIALIZED VIEW".to_string(),
            rows_affected: None,
        }]);
    }
    let catalog = state.credentials.catalog();
    if catalog
        .get_materialized_view(database_id.as_u64(), tenant_id, name)
        .map_err(|e| err("XX000", e.to_string()))?
        .is_some()
        || catalog
            .get_continuous_aggregate(database_id.as_u64(), tenant_id, name)
            .map_err(|e| err("XX000", e.to_string()))?
            .is_some()
        || crate::control::server::pgwire::catalog::schema::catalog_collection_info(name).is_some()
    {
        return Err(err("42P07", format!("relation '{name}' already exists")));
    }

    let parsed = super::streaming_parse::parse_streaming_mv(query_sql, identity.tenant_id)?;

    // Verify the source change stream exists.
    let Some(source_def) = state
        .stream_registry
        .get(database_id, tenant_id, &parsed.source_stream)
    else {
        return Err(err(
            "42704",
            format!("change stream '{}' does not exist", parsed.source_stream),
        ));
    };

    // The view's group key and aggregate state are written to storage from the
    // stored columns of each event, where no result-path mask reaches them. A
    // definition over a column some policy protects is refused here, before the
    // definition is proposed, so nothing is ever maintained from it. A wildcard
    // stream names no single source collection, so its columns are matched
    // across the tenant instead of passing unchecked.
    let qualified_source = (!source_def.is_wildcard())
        .then(|| nodedb_types::QualifiedCollection::new(database_id, &source_def.collection));
    let source_collection = qualified_source.as_ref().map(|q| q.as_str());
    let has_rls_read_policy = match source_collection {
        Some(qualified) => state
            .rls
            .read_policies(tenant_id, qualified)
            .iter()
            .any(|p| p.compiled_predicate.is_some()),
        None => state
            .rls
            .all_policies_for_tenant(tenant_id)
            .iter()
            .any(|p| {
                p.enabled
                    && p.compiled_predicate.is_some()
                    && matches!(
                        p.policy_type,
                        crate::control::security::rls::PolicyType::Read
                            | crate::control::security::rls::PolicyType::All
                    )
            }),
    };
    if has_rls_read_policy {
        let target = source_collection.unwrap_or("*");
        return Err(err(
            "0A000",
            format!(
                "RLS policies on '{target}' are not supported with streaming materialized views: \
                 the view maintains aggregates directly from change events without per-reader row \
                 filtering"
            ),
        ));
    }
    crate::control::planner::redaction_refusal::refuse_redacted_streaming_mv(
        &state.redaction,
        tenant_id,
        source_collection,
        &parsed.group_by_columns,
        &parsed.aggregates,
    )
    .map_err(|error| err("42501", error.to_string()))?;
    crate::control::planner::redaction_refusal::refuse_redacted_streaming_mv_filters(
        &state.redaction,
        tenant_id,
        source_collection,
        &parsed.filter_columns,
    )
    .map_err(|error| err("42501", error.to_string()))?;

    // Reject a duplicate streaming MV. The check runs again under the DDL
    // preparation lock, so two concurrent creates cannot both commit.
    let duplicate = || err("42710", format!("streaming MV '{name}' already exists"));
    let guard = CreateGuard::new("streaming MV", name, {
        let name = name.to_string();
        move |state| {
            Ok(state
                .mv_registry
                .get_def(database_id, tenant_id, &name)
                .is_some())
        }
    });
    if guard.taken(state)? {
        if if_not_exists {
            return Ok(vec![DdlResult::Status {
                command: "CREATE MATERIALIZED VIEW".to_string(),
                rows_affected: None,
            }]);
        }
        return Err(duplicate());
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let source_stream = parsed.source_stream.clone();
    let def = crate::event::streaming_mv::types::StreamingMvDef {
        database_id,
        tenant_id,
        name: name.to_string(),
        source_stream: parsed.source_stream,
        group_by_columns: parsed.group_by_columns,
        aggregates: parsed.aggregates,
        filter_expr: parsed.filter_expr,
        owner: identity.username.clone(),
        created_at: now,
    };

    let entry =
        crate::control::catalog_entry::CatalogEntry::PutStreamingMaterializedView(Box::new(def));
    if propose_if_free(state, entry, guard).await? == Created::Taken {
        if if_not_exists {
            return Ok(vec![DdlResult::Status {
                command: "CREATE MATERIALIZED VIEW".to_string(),
                rows_affected: None,
            }]);
        }
        return Err(duplicate());
    }

    // Backfill: replay events already in the source stream's buffer so the MV
    // bootstraps with historical data instead of only future events.
    if let Some(mv_state) = state.mv_registry.get_state(database_id, tenant_id, name)
        && let Some(buffer) = state
            .cdc_router
            .get_buffer(database_id, tenant_id, &source_stream)
    {
        crate::event::streaming_mv::processor::backfill_from_buffer(&mv_state, &buffer);
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("CREATE MATERIALIZED VIEW {name} STREAMING"),
    );

    tracing::info!(
        view = name,
        stream = source_stream,
        tenant = tenant_id,
        "streaming materialized view created"
    );

    Ok(vec![DdlResult::Status {
        command: "CREATE MATERIALIZED VIEW".to_string(),
        rows_affected: None,
    }])
}
