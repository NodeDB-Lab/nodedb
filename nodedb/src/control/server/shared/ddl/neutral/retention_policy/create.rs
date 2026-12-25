// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE RETENTION POLICY` DDL handler.
//!
//! The collection, duplicate-name, and per-collection checks run on the
//! leader, before the row is proposed as a replicated catalog entry. A failed
//! continuous-aggregate auto-wire rolls the policy back through the same
//! replicated path, so no node keeps a half-wired policy.
//!
//! Syntax:
//! ```sql
//! CREATE RETENTION POLICY <name> ON <collection> (
//!     RAW RETAIN '<duration>',
//!     DOWNSAMPLE TO '<interval>'
//!         AGGREGATE (func(col) [AS alias], ...)
//!         RETAIN '<duration>',
//!     ...
//!     [ARCHIVE TO '<s3_url>']
//! ) [WITH (EVAL_INTERVAL = '<duration>')]
//! ```

use nodedb_types::{DatabaseId, quote_ident, quote_literal};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::create_guard::{CreateGuard, ParentCollection};
use crate::control::server::shared::session::ddl_buffer;
use crate::control::server::shared::session::ddl_effect::DeferredDdlEffect;
use crate::control::state::SharedState;
use crate::engine::timeseries::retention_policy::RetentionPolicyDef;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::require_tenant_admin;
use super::super::create_propose::{Created, propose_if_free};
use super::parse::parse_create_retention_policy;
use super::replicate::{apply_created_effects, propose_delete};

/// The refusal for a policy whose name, or whose collection, another policy
/// already holds, or `None` when both are free. Buffered uncommitted DDL
/// counts as held.
fn policy_conflict(
    state: &SharedState,
    database_id: u64,
    tenant_id: u64,
    name: &str,
    collection: &str,
) -> Option<DdlError> {
    let committed_named = state
        .retention_policy_registry
        .get(database_id, tenant_id, name);
    if crate::control::catalog_overlay::resolve_retention_policy(
        database_id,
        tenant_id,
        name,
        committed_named,
    )
    .is_some()
    {
        return Some(err(
            "42710",
            format!("retention policy '{name}' already exists"),
        ));
    }
    if crate::control::catalog_overlay::resolve_retention_policy_for_collection(
        database_id,
        tenant_id,
        collection,
        &state.retention_policy_registry,
    )
    .is_some()
    {
        return Some(err(
            "42710",
            format!("collection '{collection}' already has a retention policy"),
        ));
    }
    None
}

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Refuse `def` when the continuous aggregate name of a downsample tier is
/// over the collection name limit.
fn check_tier_names(def: &RetentionPolicyDef) -> crate::Result<()> {
    def.downsample_tiers().iter().try_for_each(|tier| {
        crate::control::catalog_entry::collection_limits::check_collection_name(
            &def.aggregate_name(tier.tier_index),
        )
    })
}

fn assemble_retention_parser_input(
    name: &str,
    collection: &str,
    body_raw: &str,
    eval_interval_raw: Option<&str>,
) -> String {
    let prefix = format!(
        "CREATE RETENTION POLICY {} ON {} ({body_raw})",
        quote_ident(name),
        quote_ident(collection)
    );
    match eval_interval_raw {
        Some(eval) => format!("{prefix} WITH (EVAL_INTERVAL = {})", quote_literal(eval)),
        None => prefix,
    }
}

/// Handle `CREATE RETENTION POLICY` from typed AST fields extracted by nodedb-sql parser.
///
/// `body_raw` is the raw text between the outer parentheses.
/// `eval_interval_raw` is the optional EVAL_INTERVAL string from the WITH clause.
pub async fn create_retention_policy(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    collection: &str,
    body_raw: &str,
    eval_interval_raw: Option<&str>,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "create retention policies")?;

    // Reconstruct minimal SQL for the existing complex parser. The body is
    // already structured retention-policy grammar; only externally named SQL
    // tokens are re-emitted here.
    let reconstructed =
        assemble_retention_parser_input(name, collection, body_raw, eval_interval_raw);
    // reconstructed-sql: parser-only reparses strict retention grammar into typed policy fields
    let parsed = parse_create_retention_policy(&reconstructed)?;
    let tenant_id = identity.tenant_id.as_u64();

    let parent = ParentCollection::read(state, database_id, tenant_id, &parsed.collection)?;
    // Validate collection exists and is timeseries.
    {
        let catalog = state.credentials.catalog();
        match catalog.get_collection(database_id, tenant_id, &parsed.collection) {
            Ok(Some(coll)) if coll.is_active && coll.collection_type.is_timeseries() => {}
            Ok(Some(coll)) if coll.is_active => {
                return Err(err(
                    "42809",
                    format!("'{}' is not a timeseries collection", parsed.collection),
                ));
            }
            _ => {
                return Err(err(
                    "42P01",
                    format!("collection '{}' does not exist", parsed.collection),
                ));
            }
        }
    }

    if let Some(conflict) = policy_conflict(
        state,
        database_id.as_u64(),
        tenant_id,
        &parsed.name,
        &parsed.collection,
    ) {
        return Err(conflict);
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| DdlError::internal("system clock error"))?
        .as_secs();

    let def = RetentionPolicyDef {
        database_id: database_id.as_u64(),
        tenant_id,
        name: parsed.name.clone(),
        collection: parsed.collection.clone(),
        tiers: parsed.tiers,
        auto_tier: false,
        enabled: true,
        eval_interval_ms: parsed.eval_interval_ms,
        owner: identity.username.clone(),
        created_at: now,
    };

    // Every tier's continuous aggregate name fits the collection name limit
    // before anything is proposed.
    check_tier_names(&def)?;

    // Inside an explicit transaction, the entry buffers and the sync notice +
    // tier auto-wiring run at COMMIT so ROLLBACK leaves nothing registered.
    // The conflict checks run again under the DDL preparation lock, so two
    // concurrent creates cannot both commit a policy of one name or on one
    // collection.
    let entry =
        crate::control::catalog_entry::CatalogEntry::PutRetentionPolicy(Box::new(def.clone()));
    let guard = CreateGuard::new("retention policy", def.name.clone(), {
        let (name, collection) = (def.name.clone(), def.collection.clone());
        move |state| {
            Ok(
                policy_conflict(state, database_id.as_u64(), tenant_id, &name, &collection)
                    .is_some(),
            )
        }
    })
    .on_collection(parent);
    let created = propose_if_free(state, entry, guard).await?;
    if created == Created::Taken {
        let conflict = policy_conflict(
            state,
            database_id.as_u64(),
            tenant_id,
            &def.name,
            &def.collection,
        );
        return Err(conflict.unwrap_or_else(|| {
            err(
                "42710",
                format!("retention policy '{}' already exists", def.name),
            )
        }));
    }

    if !ddl_buffer::defer_effect(DeferredDdlEffect::RetentionPolicyCreated(def.clone()))
        && let Err(e) = apply_created_effects(state, &def).await
    {
        // Roll back through the same replicated path that created it, so the
        // policy disappears on every node, not only on this one.
        if let Err(rollback) = propose_delete(state, &def).await {
            return Err(rollback.in_context(&format!(
                "rollback left the policy in place after failure to auto-wire aggregates: {}",
                e.message
            )));
        }
        return Err(e);
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!(
            "CREATE RETENTION POLICY {} ON {}",
            parsed.name, parsed.collection
        ),
    );

    tracing::info!(
        name = parsed.name,
        collection = parsed.collection,
        tiers = parsed.tier_count,
        "retention policy created"
    );

    Ok(vec![DdlResult::Status {
        command: "CREATE RETENTION POLICY".to_string(),
        rows_affected: None,
    }])
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
