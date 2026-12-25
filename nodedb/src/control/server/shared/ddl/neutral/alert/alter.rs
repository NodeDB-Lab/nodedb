// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `ALTER ALERT` DDL handler.
//!
//! ENABLE and DISABLE both re-put the full record through a `PutAlertRule`
//! entry, so every node writes the row and updates its registry.
//!
//! Syntax:
//! ```sql
//! ALTER ALERT <name> ENABLE
//! ALTER ALERT <name> DISABLE
//! ```

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::visible_in_block;
use crate::control::server::shared::ddl::neutral::rewrite_propose::propose_rewrite;
use nodedb_types::DatabaseId;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::{require_tenant_admin, status};

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

pub async fn alter_alert(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    name: &str,
    action: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "alter alerts")?;

    let tenant_id = identity.tenant_id.as_u64();

    let enabled = match action {
        "ENABLE" => true,
        "DISABLE" => false,
        _ => return Err(err("42601", "expected ENABLE or DISABLE".to_string())),
    };

    // The rule is rebuilt from the row read under the lock.
    let database = database_id.as_u64();
    propose_rewrite(
        state,
        |catalog| {
            let committed = catalog
                .load_alert_rules_in_database(database)?
                .into_iter()
                .find(|def| def.tenant_id == tenant_id && def.name == name);
            Ok(visible_in_block(committed, |entry| match entry {
                CatalogEntry::PutAlertRule(def)
                    if def.database_id == database
                        && def.tenant_id == tenant_id
                        && def.name == name =>
                {
                    Some(Some((**def).clone()))
                }
                CatalogEntry::DeleteAlertRule {
                    database_id: deleted_database,
                    tenant_id: tenant,
                    name: dropped,
                } if *deleted_database == database && *tenant == tenant_id && dropped == name => {
                    Some(None)
                }
                _ => None,
            }))
        },
        err("42704", format!("alert '{name}' does not exist")),
        |def| {
            def.enabled = enabled;
            Ok(Vec::new())
        },
        |def| CatalogEntry::PutAlertRule(Box::new(def)),
    )
    .await?;

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        &identity.username,
        &format!("ALTER ALERT {name}"),
    );

    Ok(status("ALTER ALERT"))
}
