// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE MATERIALIZED VIEW ... STREAMING` handler —
//! replicates through the metadata raft group via
//! `CatalogEntry::PutStreamingMaterializedView`.

use nodedb_types::DatabaseId;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::create_propose::{Created, propose_if_free};
use super::super::relation_taken::{RelationKind, held_by_another_kind};
use super::create::err;

/// `CREATE MATERIALIZED VIEW <name> [ON <coll>] STREAMING AS SELECT ... FROM <stream> ...`
///
/// The handler runs the tenant-admin gate, source-stream existence check,
/// duplicate guard, catalog persist, in-memory registration, and buffer
/// backfill. The result / error types are the protocol-neutral [`DdlResult`] /
/// [`DdlError`]. The source is the change stream named in the query's FROM
/// clause, not the `ON` lineage collection.
pub(super) async fn create_streaming_mv(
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
    let own = RelationKind::StreamingView;
    if let Some(taken) = held_by_another_kind(catalog, database_id, tenant_id, name, own)? {
        return Err(taken);
    }
    if crate::control::server::pgwire::catalog::schema::catalog_collection_info(name).is_some() {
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
                .is_some()
                || held_by_another_kind(
                    state.credentials.catalog(),
                    database_id,
                    tenant_id,
                    &name,
                    RelationKind::StreamingView,
                )?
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
