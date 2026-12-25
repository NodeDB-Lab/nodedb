// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `ALTER SCHEDULE` DDL handler.
//!
//! The registry lookup, the `propose_and_apply` catalog write, and the
//! in-memory registry update run here. The result is the protocol-neutral
//! [`DdlResult`] / [`DdlError`].
//!
//! Supports: ENABLE, DISABLE, SET CRON 'expr'.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::visible_in_block;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::rewrite_propose::propose_rewrite;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::state::SharedState;
use crate::event::scheduler::cron::CronExpr;

use super::super::super::result::{DdlError, DdlResult};
use super::super::auth_support::status;

/// Handle `ALTER SCHEDULE <name> ENABLE | DISABLE | SET CRON '<expr>'`.
///
/// `name`, `action`, and `cron_expr` come from the typed
/// `AutomationStmt::AlterSchedule` variant.
pub async fn alter_schedule(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: crate::types::DatabaseId,
    name: &str,
    action: &str,
    cron_expr: Option<&str>,
) -> Result<Vec<DdlResult>, DdlError> {
    crate::control::server::shared::ddl::neutral::object_permission::require_tenant_wide(
        state,
        identity,
        database_id,
        "alter schedules",
    )?;
    let tenant_id = identity.tenant_id.as_u64();

    // The definition is rebuilt from the catalog row read under the lock and
    // proposed through the metadata raft group, which also writes its OWNERS
    // row.
    let (_, def) = propose_rewrite(
        state,
        |catalog| {
            let committed = catalog.get_schedule_in_database(database_id, tenant_id, name)?;
            Ok(visible_in_block(committed, |entry| match entry {
                CatalogEntry::PutSchedule(def)
                    if def.database_id == database_id
                        && def.tenant_id == tenant_id
                        && def.name == name =>
                {
                    Some(Some((**def).clone()))
                }
                CatalogEntry::DeleteSchedule {
                    database_id: database,
                    tenant_id: tenant,
                    name: dropped,
                } if database.as_u64() == database_id
                    && *tenant == tenant_id
                    && dropped == name =>
                {
                    Some(None)
                }
                _ => None,
            }))
        },
        DdlError::new("42704", format!("schedule \"{name}\" does not exist")),
        |def| {
            match action {
                "ENABLE" => {
                    def.enabled = true;
                }
                "DISABLE" => {
                    def.enabled = false;
                }
                "SET" => {
                    let new_cron = cron_expr.ok_or_else(|| {
                        DdlError::new(
                            "42601",
                            "ALTER SCHEDULE SET CRON requires a quoted cron expression",
                        )
                    })?;

                    CronExpr::parse(new_cron).map_err(|e| {
                        DdlError::new("22023", format!("invalid cron expression: {e}"))
                    })?;

                    def.cron_expr = new_cron.to_string();
                }
                _ => {
                    return Err(DdlError::new(
                        "42601",
                        "ALTER SCHEDULE supports: ENABLE, DISABLE, SET CRON 'expr'",
                    ));
                }
            }
            Ok(Vec::new())
        },
        |def| CatalogEntry::PutSchedule(Box::new(def)),
    )
    .await?;

    // COMMIT updates the registry for a change made inside a transaction.
    if !ddl_buffer::is_active() {
        state.schedule_registry.update(def);
    }

    Ok(status("ALTER SCHEDULE"))
}
