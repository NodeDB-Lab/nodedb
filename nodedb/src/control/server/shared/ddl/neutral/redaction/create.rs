// SPDX-License-Identifier: BUSL-1.1

//! `CREATE REDACTION POLICY` — the DDL that installs a column-redaction rule
//! set for one `(tenant, collection, for_role)` triple.
//!
//! Shaped after the sibling `neutral::rls` create handler: authorize, validate,
//! pre-check the duplicate, and propose `CatalogEntry::PutRedactionPolicy`.

use nodedb_sql::ddl_ast::statement::RedactionRuleSpec;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_entry::incarnation::RowKey;
use crate::control::catalog_overlay::exists_in_block;
use crate::control::planner::sql_plan_convert::convert::db_qualified;
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredRedactionPolicy;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::redaction::{
    MAX_REDACTION_MASK_BYTES, RedactionMode, RedactionPolicy, RedactionRule,
};
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::create_propose::{Created, propose_if_free};
use super::scope::{authorize_redaction_scope, reject_array_collection, status};

/// Parsed `CREATE REDACTION POLICY` request. Fields mirror the typed
/// `PolicyStmt::CreateRedactionPolicy` AST variant.
#[derive(Clone, Copy)]
pub struct CreateRedactionPolicyRequest<'a> {
    pub name: &'a str,
    pub collection: &'a str,
    pub for_role: &'a str,
    pub rules: &'a [RedactionRuleSpec],
    pub if_not_exists: bool,
    pub tenant_id_override: Option<u64>,
    /// Database the statement ran against. Column redaction is enforced
    /// against `db_qualified(database_id, collection)` (the same key
    /// physical plan ops carry), so the policy must be stored there too.
    pub database_id: DatabaseId,
}

/// Translate the AST rule specs into runtime [`RedactionRule`]s.
fn compile_rules(specs: &[RedactionRuleSpec]) -> Result<Vec<RedactionRule>, DdlError> {
    if specs.is_empty() {
        return Err(DdlError::new(
            "42601",
            "CREATE REDACTION POLICY requires at least one field rule",
        ));
    }
    specs
        .iter()
        .map(|spec| {
            let mode = match spec.mode_raw.as_str() {
                "HASH" => RedactionMode::Hash,
                "NULL" => RedactionMode::Null,
                "MASK" => {
                    let literal = spec.mask.clone().ok_or(DdlError::new(
                        "42601",
                        "MASK requires a replacement literal",
                    ))?;
                    if literal.len() > MAX_REDACTION_MASK_BYTES {
                        return Err(DdlError::new(
                            "54000",
                            format!(
                                "MASK literal for field '{}' is {} bytes, over the limit of \
                                 {MAX_REDACTION_MASK_BYTES} bytes; use a shorter mask",
                                spec.field,
                                literal.len()
                            ),
                        ));
                    }
                    RedactionMode::Mask(literal)
                }
                other => {
                    return Err(DdlError::new(
                        "42601",
                        format!("invalid redaction mode '{other}'. Expected MASK, HASH, or NULL"),
                    ));
                }
            };
            Ok(RedactionRule {
                field: spec.field.clone(),
                mode,
            })
        })
        .collect()
}

/// `CREATE REDACTION POLICY [IF NOT EXISTS] <name> ON <collection>
///     FOR ROLE <role> (<field> <MODE> [, ...]) [TENANT <id>]`
///
/// All fields are pre-parsed by the `nodedb-sql` AST layer; this handler only
/// validates the modes, refuses array targets, and mutates the catalog.
pub async fn create_redaction_policy(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    req: &CreateRedactionPolicyRequest<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let CreateRedactionPolicyRequest {
        name,
        collection,
        for_role,
        rules,
        if_not_exists,
        tenant_id_override,
        database_id,
    } = *req;
    let tenant_id = authorize_redaction_scope(identity, tenant_id_override)?;
    reject_array_collection(state, tenant_id, collection)?;

    // Store and key under the same qualified name enforcement looks up
    // (`db_qualified`, applied to every op's `collection` field). Keep the
    // bare, user-typed name only for display (`SHOW REDACTION POLICIES`).
    let qualified_collection = db_qualified(database_id, collection);

    let rules = compile_rules(rules)?;
    let rule_count = rules.len();

    // The same check runs again under the DDL preparation lock, so two
    // concurrent creates of one policy cannot both commit.
    let duplicate = || {
        if if_not_exists {
            return Ok(status("CREATE REDACTION POLICY"));
        }
        Err(DdlError::new(
            "42710",
            format!("a redaction policy already exists on '{collection}' for role '{for_role}'"),
        ))
    };
    let guard = CreateGuard::new("redaction policy", name, {
        let (collection, for_role) = (qualified_collection.clone(), for_role.to_string());
        move |state| {
            Ok(exists_in_block(
                &RowKey::RedactionPolicy(tenant_id, &collection, &for_role),
                state
                    .redaction
                    .policy_exists(tenant_id, &collection, &for_role),
            ))
        }
    });
    if guard.taken(state)? {
        return duplicate();
    }

    let policy = RedactionPolicy {
        name: name.to_string(),
        tenant_id,
        collection: qualified_collection.clone(),
        display_collection: collection.to_string(),
        for_role: for_role.to_string(),
        rules,
    };

    let stored = StoredRedactionPolicy::from_runtime(&policy)
        .map_err(|e| DdlError::from_error_in_context("redaction serialize", &e))?;

    let entry = CatalogEntry::PutRedactionPolicy(Box::new(stored.clone()));
    if propose_if_free(state, entry, guard).await? == Created::Taken {
        return duplicate();
    }

    state.audit_record(
        AuditEvent::AdminAction,
        Some(crate::types::TenantId::new(tenant_id)),
        &identity.username,
        &format!(
            "redaction policy '{name}' created on '{collection}' for role '{for_role}' \
             ({rule_count} field rule(s))"
        ),
    );

    Ok(status("CREATE REDACTION POLICY"))
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
