// SPDX-License-Identifier: BUSL-1.1

//! RESTORE collection SET VERSION = 'checkpoint' WHERE id = 'doc-id'

#[cfg(test)]
use crate::bridge::envelope::PhysicalPlan;
use crate::control::crdt_post_image_policy::ExternalCrdtPostImagePolicy;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::server::shared::session::StatementDeadline;
use crate::control::state::SharedState;
use crate::types::DatabaseId;
#[cfg(test)]
use crate::types::TenantId;
#[cfg(test)]
use nodedb_physical::physical_plan::CrdtOp;
use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;
#[cfg(test)]
use nodedb_types::Surrogate;

use super::super::super::result::{DdlError, DdlResult};

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// RESTORE collection SET VERSION = 'checkpoint' WHERE id = 'doc-id'
///
/// Restores a document to a historical version by creating a forward delta.
/// History is preserved — this is a new mutation, not a rollback.
pub async fn restore_version(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (collection, checkpoint_name, doc_id) = parse_restore(sql)?;
    let tenant_id = identity.tenant_id;
    let audit = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        &collection,
        Permission::Write,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|error| err("42501", format!("permission denied: {}", error.resource())))?;

    let vv_json = super::at_version::resolve_checkpoint_vv(
        state,
        crate::control::security::catalog::types::CheckpointDoc::new(
            database_id.as_u64(),
            tenant_id.as_u64(),
            &collection,
            &doc_id,
        ),
        &checkpoint_name,
    )?;

    let surrogate = crate::control::server::surrogate_exchange::assign_surrogate_routed(
        state,
        nodedb_types::CollectionKey::from_bare(database_id, &collection),
        tenant_id,
        doc_id.as_bytes(),
        crate::types::TraceId::ZERO,
    )
    .await
    .map_err(|e| DdlError::from_error_in_context("surrogate assign", &e))?;

    let deadline = StatementDeadline::of_statement(state);
    // RLS write policies are stored keyed by `db_qualified(database_id,
    // collection)`, so the policy is handed that same key or it silently
    // misses a policy on a non-default database. The admission workflow
    // addresses the Data Plane by the same qualified name.
    let qualified_collection =
        crate::control::planner::sql_plan_convert::convert::db_qualified(database_id, &collection);
    let crs_set = crate::control::crs_context::crs_set_for(state);
    let policy = ExternalCrdtPostImagePolicy::from_identity(
        tenant_id,
        database_id,
        &qualified_collection,
        identity,
        "sql".into(),
        crate::control::crdt_post_image_policy::PolicyServices {
            rls: &state.rls,
            audit: &audit,
            crs_set: &crs_set,
        },
    )
    .with_type_guards_from(state, database_id);
    super::super::audit_intent::record_action_intent(
        state,
        identity,
        Some(tenant_id),
        &format!("RESTORE {collection}/{doc_id} to version '{checkpoint_name}'"),
    )?;
    crate::control::crdt_admission::dispatch_crdt_restore_admitted(
        state,
        crate::control::crdt_admission::CrdtRestoreAdmissionRequest {
            tenant_id,
            database_id,
            collection: &qualified_collection,
            document_id: &doc_id,
            target_version_json: &vv_json,
            surrogate,
            peer_id: identity.user_id,
            deadline,
            event_source: crate::event::EventSource::User,
            policy: &policy,
        },
    )
    .await
    .map_err(|e| DdlError::from_error_in_context("restore dispatch", &e))?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("RESTORE {collection}/{doc_id} to version '{checkpoint_name}'"),
    );

    Ok(vec![DdlResult::Status {
        command: "RESTORE".to_string(),
        rows_affected: None,
    }])
}

/// Parameters for the legacy apply-only test seam.
#[cfg(test)]
struct RestoreDeltaParams<'a> {
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &'a str,
    document_id: &'a str,
    surrogate: Surrogate,
    /// Attribution tag only (mirrors the local `crdt_apply` SQL path's
    /// `peer_id: identity.user_id` — see `neutral/crdt_ops.rs`). Never
    /// validated against the Loro-internal actor id embedded in `delta`.
    peer_id: u64,
    delta: Vec<u8>,
}

/// Route RESTORE's generated forward delta through the same serialized,
/// fenced CRDT admission boundary as every ordinary `CrdtOp::Apply`.
/// Loro imports are idempotent, so replaying the produced delta on the
/// local replica is safe while ensuring every replica observes the fence.
#[cfg(test)]
async fn persist_restore_delta(
    state: &SharedState,
    params: RestoreDeltaParams<'_>,
) -> crate::Result<Vec<u8>> {
    let RestoreDeltaParams {
        tenant_id,
        database_id,
        collection,
        document_id,
        surrogate,
        peer_id,
        delta,
    } = params;
    let qualified = nodedb_types::QualifiedCollection::new(database_id, collection);
    let plan = PhysicalPlan::Crdt(CrdtOp::Apply {
        collection: qualified.clone(),
        document_id: document_id.to_string(),
        delta,
        peer_id,
        mutation_id: 0,
        surrogate,
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        // A restore forward-mutates the row and keeps its stored interval.
        valid_time: nodedb_physical::physical_plan::ValidTimeChange::default(),
    });

    let outcome = crate::control::crdt_admission::apply::dispatch_crdt_apply_admitted_outcome(
        state,
        crate::control::crdt_admission::CrdtApplyAdmissionRequest {
            tenant_id,
            database_id,
            collection: qualified.as_str(),
            plan,
            deadline: StatementDeadline::of_statement(state),
            event_source: crate::event::EventSource::User,
            policy: &crate::control::crdt_admission::TrustedInternalCrdtPolicy,
        },
    )
    .await?;
    Ok(outcome.payload)
}

/// Parse: RESTORE collection SET VERSION = 'checkpoint' WHERE id = 'doc-id'
fn parse_restore(sql: &str) -> Result<(String, String, String), DdlError> {
    let rest = sql["RESTORE ".len()..].trim();

    // Collection: before "SET VERSION"
    let set_pos = find_ascii_case_insensitive(rest, "SET VERSION")
        .ok_or_else(|| err("42601", "expected SET VERSION".to_string()))?;
    let collection = parse_ident_token(rest[..set_pos].trim())?;

    // Checkpoint: between "=" and "WHERE"
    let after_set = rest[set_pos + 11..].trim(); // After "SET VERSION"
    let eq_pos = after_set
        .find('=')
        .ok_or_else(|| err("42601", "expected '=' after SET VERSION".to_string()))?;
    let after_eq = after_set[eq_pos + 1..].trim();

    let where_pos = find_ascii_case_insensitive(after_eq, "WHERE")
        .ok_or_else(|| err("42601", "expected WHERE id = '<doc_id>'".to_string()))?;
    let checkpoint = after_eq[..where_pos]
        .trim()
        .trim_matches('\'')
        .trim_matches('"')
        .to_owned();

    // Doc ID from WHERE clause.
    let where_clause = after_eq[where_pos + 5..].trim();
    let id_eq = where_clause
        .find('=')
        .ok_or_else(|| err("42601", "expected 'id = <value>'".to_string()))?;
    let value_part = where_clause[id_eq + 1..]
        .trim()
        .trim_end_matches(';')
        .trim();
    let doc_id = value_part.trim_matches('\'').trim_matches('"').to_owned();

    Ok((collection, checkpoint, doc_id))
}

#[cfg(test)]
#[path = "restore_tests.rs"]
mod tests;
